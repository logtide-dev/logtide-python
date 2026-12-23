"""Sends a queue from a background thread, so capturing never waits (spec 002 §5, §8).

The thread and a ``flush()`` of the application take turns: one request at a time.
"""

from __future__ import annotations

import os
import sys
import threading
import time
import weakref
from collections.abc import Callable
from typing import Any

from logtide_sdk._deadline import Deadline
from logtide_sdk._queue import Queue
from logtide_sdk._retry import failure_of
from logtide_sdk.enums import CircuitState

# request: the entries of one batch and the longest the request may take;
# returns how many of them the server rejected, raises when it did not accept it
Send = Callable[[list[Any], float], "int | None"]


class Sender:
    def __init__(
        self,
        make_queue: Callable[[], Queue],
        send: Send,
        *,
        interval: float,
        request_timeout: float,
        debug: bool = False,
    ) -> None:
        self._make_queue = make_queue
        self._send = send
        self.interval = interval
        self.request_timeout = request_timeout
        self.debug = debug
        self.on_fork: Callable[[], None] | None = None
        self._reset()
        _senders.add(self)

    def _reset(self) -> None:
        self.queue = self._make_queue()
        self.deadline = Deadline()
        self._wake = threading.Condition(threading.Lock())
        self._sending = threading.Lock()
        self._thread: threading.Thread | None = None
        self._stopping = False
        self._drain_to = 0  # send everything up to this entry, full batch or not
        self._flushing = 0
        self.idle = False  # the thread sleeps until something is logged
        self.pid = os.getpid()

    def after_fork(self) -> None:
        """In a child: the parent keeps and sends what it had buffered."""
        metrics, closed = self.queue.metrics, self._stopping
        self._reset()
        self.queue.metrics = metrics
        self.queue.closed = self._stopping = closed
        if self.on_fork is not None:
            self.deadline.on_abandon = self.on_fork
            self.on_fork()
        self.start()

    def check_pid(self) -> None:
        """For forks that did not run the ``os.register_at_fork`` hook."""
        if self.pid != os.getpid():
            self.after_fork()

    # ------------------------------------------------------------- capture

    def put(self, item: Any, data: bytes) -> None:
        self.check_pid()
        self.queue.add(item, data)
        if self._thread is None:
            self.start()
        # after a failure the backlog goes on without a full batch
        if self.queue.waiting:
            self._drain_to = self.queue.last_seq
        if self.idle or self.queue.fresh_count >= self.queue.limits.batch_size:
            with self._wake:
                self._wake.notify_all()

    def start(self) -> None:
        if self._thread is not None or self._stopping:
            return
        if self.interval <= 0 and not len(self.queue):
            return  # nothing to wait for
        with self._wake:
            if self._thread is not None:
                return
            thread = threading.Thread(target=self._run, name="logtide-sender", daemon=True)
            try:
                thread.start()
            except RuntimeError:
                return  # the interpreter is shutting down: close() sends
            self._thread = thread
            self.deadline.start()
        _close_with_multiprocessing(self)
        _flush_on_celery_shutdown()

    # ------------------------------------------------------------- the thread

    def _wanted(self) -> bool:
        queue = self.queue
        head = queue.head()
        return not self._flushing and (
            queue.waiting
            or queue.fresh_count >= queue.limits.batch_size
            or (head is not None and head <= self._drain_to)
        )

    def _run(self) -> None:
        wake = self._wake
        tick = time.monotonic() + self.interval
        while not self._stopping and wake is self._wake:
            if self.interval > 0 and time.monotonic() >= tick:
                self._drain_to = self.queue.last_seq
                tick = time.monotonic() + self.interval
            with wake:
                wanted = self._wanted()
                delay = self.queue.delay() if wanted else None
                if not wanted or delay:
                    # no timer while nothing waits. The flag first, then the
                    # look: a put() in between sees one of the two
                    self.idle = True
                    if not len(self.queue):
                        wake.wait()
                        self.idle = False
                        tick = time.monotonic() + self.interval
                        continue
                    self.idle = False
                    waits = [w for w in (delay or None,) if w is not None]
                    if self.interval > 0:
                        waits.append(max(0.0, tick - time.monotonic()))
                    wake.wait(min(waits) if waits else None)
                    continue
            self._send_one(False, self.request_timeout)

    def _send_one(self, forced: bool, timeout: float) -> bool:
        if not self._sending.acquire(timeout=max(0.0, timeout)):
            return False
        try:
            if self._stopping and not forced and not self._flushing:
                return False
            queue = self.queue
            batch = queue.take(forced)
            if batch is None:
                return False
            started = time.monotonic()
            try:
                items = batch.items
                rejected = self.deadline.call(lambda: self._send(items, timeout), timeout)
            except Exception as error:  # noqa: BLE001
                kind, retry_after = failure_of(error)
                if self.debug:
                    print(f"[LogTide] Send failed ({kind}): {type(error).__name__}: {error}")  # noqa: T201
                queue.failure(batch, kind, retry_after)
                if kind == "retry":
                    # what piled up meanwhile goes too, without waiting for a full batch
                    self._drain_to = queue.last_seq
            except BaseException:
                queue.failure(batch, "retry")
                raise
            else:
                latency = (time.monotonic() - started) * 1000
                queue.success(batch, rejected if isinstance(rejected, int) else 0, latency)
            return True
        finally:
            self._sending.release()

    # ------------------------------------------------------------- flush, close

    def flush(self, timeout: float) -> bool:
        """Send what is buffered now, trying at least once. True when none was lost."""
        self.check_pid()
        queue = self.queue
        target, dropped = queue.last_seq, queue.metrics.logs_dropped
        deadline = time.monotonic() + timeout
        self._flushing += 1
        try:
            forced = True
            while (head := queue.head()) is not None and head <= target:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                if not forced:
                    if queue.breaker.state == CircuitState.OPEN:
                        return False
                    pause = queue.delay()
                    if pause >= remaining:
                        return False
                    time.sleep(pause)
                    remaining -= pause
                if self._send_one(forced, min(self.request_timeout, remaining)):
                    forced = False
                else:
                    time.sleep(0.001)  # the thread's request is under way
            return queue.metrics.logs_dropped == dropped
        finally:
            self._flushing -= 1
            with self._wake:
                self._wake.notify_all()

    def close(self, timeout: float) -> None:
        """Flush, stop, and count what is left. Safe to call twice."""
        self.check_pid()
        if self._stopping:
            return
        self._stopping = True
        try:
            self.flush(timeout)
        finally:
            with self.queue.lock:
                self.queue.closed = True
                self.queue.clear()
            self.deadline.stop()
            with self._wake:
                self._wake.notify_all()


_senders: weakref.WeakSet[Sender] = weakref.WeakSet()


def _after_fork() -> None:
    for sender in list(_senders):
        try:
            # no thread yet: a multiprocessing child clears its finalizers after this
            sender.interval, interval = 0.0, sender.interval
            try:
                sender.after_fork()
            finally:
                sender.interval = interval
        except Exception:  # noqa: BLE001, S110  # never break a fork
            pass


if hasattr(os, "register_at_fork"):  # POSIX only; Windows has no fork()
    os.register_at_fork(after_in_child=_after_fork)  # type: ignore[attr-defined,unused-ignore]


_celery_connected = False


def _flush_on_celery_shutdown() -> None:
    """Celery's prefork workers leave through ``os._exit`` without running any
    finalizer: what they do run is this signal."""
    global _celery_connected
    signals = sys.modules.get("celery.signals")
    if signals is None or _celery_connected:
        return
    try:
        signals.worker_process_shutdown.connect(_flush_all, weak=False)
        _celery_connected = True
    except Exception:  # noqa: BLE001, S110
        pass


def _flush_all(**kwargs: Any) -> None:
    for sender in list(_senders):
        try:
            if len(sender.queue):
                sender.flush(10)
        except Exception:  # noqa: BLE001, S110
            pass


def _close_with_multiprocessing(sender: Sender) -> None:
    """Processes started with ``multiprocessing`` or ``billiard`` leave through
    ``os._exit``, which skips ``atexit``: register with their own exit hooks."""
    for library in ("multiprocessing", "billiard"):
        module = sys.modules.get(library)
        util = sys.modules.get(f"{library}.util")
        if module is None or util is None:
            continue
        try:
            if module.current_process().name == "MainProcess":
                continue
            reference = weakref.ref(sender)

            def close(reference: weakref.ref[Sender] = reference) -> None:
                found = reference()
                if found is not None:
                    found.close(10)

            util.Finalize(None, close, exitpriority=10)
        except Exception:  # noqa: BLE001, S110
            pass
