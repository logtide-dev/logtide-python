"""Async LogTide SDK client using aiohttp."""

import asyncio
import atexit
import dataclasses
import functools
import json
import os
import random
import time
import weakref
from collections.abc import Callable
from typing import Any

import requests

try:
    import aiohttp
except ImportError:
    raise ImportError(
        "aiohttp is required for AsyncLogTideClient. "
        "Install it with: pip install logtide-sdk[async]"
    )

from logtide_sdk._base_client import BaseClient, ingest_url, request_body, serialise
from logtide_sdk._deadline import Deadline
from logtide_sdk._queue import Queue
from logtide_sdk._retry import failure_of
from logtide_sdk._version import SDK_NAME, VERSION
from logtide_sdk.enums import CircuitState, LogLevel
from logtide_sdk.models import (
    AggregatedStatsOptions,
    AggregatedStatsResponse,
    ClientMetrics,
    ClientOptions,
    LogEntry,
    LogsResponse,
    QueryOptions,
)


class AsyncLogTideClient(BaseClient):
    """
    Async LogTide SDK Client.

    Async equivalent of LogTideClient using aiohttp. Designed for use in
    asyncio-based applications. Best used as an async context manager.

    Example:
        async with AsyncLogTideClient(ClientOptions(...)) as client:
            await client.info('my-service', 'Hello from async!')

    Or with manual lifecycle management:
        client = AsyncLogTideClient(options)
        await client.start()   # begin background flush loop
        try:
            await client.info('my-service', 'message')
        finally:
            await client.close()
    """

    def __init__(self, options: ClientOptions) -> None:
        """
        Initialize async LogTide client.

        Args:
            options: Client configuration options (same as LogTideClient)
        """
        super().__init__(options=options)

        self._closed = False
        self._session: aiohttp.ClientSession | None = None
        self._queue: Queue = self._make_queue()
        # the longest the request under way may take (flush() shortens it)
        self._timeout = options.request_timeout_ms / 1000
        self._loop: asyncio.AbstractEventLoop | None = None
        self._flush_task: asyncio.Task[None] | None = None
        self._wake: asyncio.Event | None = None
        self._sending: asyncio.Lock | None = None
        self._drain_to = 0
        self._flushing = 0
        self._idle = False  # the task sleeps until something is logged
        _unclosed.add(self)

        if self.options.debug:
            print(f"[LogTide] Async client initialized: {options.api_url}")

    @property
    def _buffer(self) -> list[LogEntry]:
        """The entries waiting to be sent (read only, for tests and debugging)."""
        return self._queue.items()

    # -----------------------------------------------------------------------
    # Lifecycle
    # -----------------------------------------------------------------------

    async def start(self) -> None:
        """
        Start the background flush loop. Called automatically by __aenter__.
        Only needed when not using the async context manager.
        """
        # Eagerly create the session so concurrent callers don't race on first use.
        self._get_session()
        self._ensure_task()

    async def __aenter__(self) -> "AsyncLogTideClient":
        await self.start()
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.close()

    async def close(self) -> None:
        """Flush (within ``flush_timeout_ms``), stop sending and close the session.

        What could not be delivered is counted as dropped. Safe to call twice.
        """
        if self._closed:
            return

        # Set _closed immediately so new log() calls are rejected from this point.
        self._closed = True
        self._ensure_loop()
        try:
            await self._drain(self.options.flush_timeout_ms / 1000)
        finally:
            task, self._flush_task = self._flush_task, None
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            self._queue.closed = True
            self._queue.clear()
            _unclosed.discard(self)

            if self._session is not None and not self._session.closed:
                await self._session.close()

        if self.options.debug:
            print("[LogTide] Async client closed")

    # -----------------------------------------------------------------------
    # Logging methods
    # -----------------------------------------------------------------------

    async def log(self, entry: LogEntry) -> None:
        """
        Buffer a log entry. Never waits for the network and never raises: when
        the buffer is full the oldest entry is dropped and counted.

        Args:
            entry: Pre-built log entry
        """
        if self._is_logging_disabled():
            if self._closed:
                self._queue.drop()
            return

        try:
            prepared = self._prepare(entry)
            if prepared is None:
                return
            data = serialise(prepared)
            prepared._json = data  # type: ignore[attr-defined]
            self._queue.add(prepared, data.encode("utf-8"))
        except Exception as error:
            self._queue.drop()
            if self.options.debug:
                print(f"[LogTide] Entry dropped: {type(error).__name__}")
            return

        self._ensure_task()
        full = self._queue.fresh_count >= self._queue.limits.batch_size
        if self._wake is not None and (self._idle or full):
            self._wake.set()

    def _prepare(self, entry: LogEntry) -> LogEntry | None:
        """The entry as it is sent, or None when a hook or sampling drops it."""
        self._pin_trace_id_to_entry(entry)

        if self.options.global_metadata:
            entry.metadata = {**self.options.global_metadata, **entry.metadata}

        self._stamp_hostname(entry)

        # Stamp SDK identity (spec 003 §3); caller-provided value wins
        if "sdk" not in entry.metadata:
            entry.metadata["sdk"] = {"name": SDK_NAME, "version": VERSION}

        # before_send hook: may mutate or drop the entry. A buggy hook must
        # never lose the entry or raise to the caller.
        if self.options.before_send is not None:
            try:
                result = self.options.before_send(entry)
            except Exception as hook_error:
                if self.options.debug:
                    print(f"[LogTide] before_send raised, keeping entry: {hook_error}")
            else:
                if result is None:
                    return None
                entry = result

        # Sampling (applied after before_send, spec 005 §5)
        if self.options.sample_rate < 1.0 and random.random() > self.options.sample_rate:
            return None

        self._apply_payload_limits(entry)
        return entry

    def _resolve_call(
        self,
        service_or_message: str,
        message_or_payload: Any,
        payload: Any,
    ) -> tuple[str, str, Any]:
        """Support both call forms (spec 004 §3); see LogTideClient._resolve_call."""
        if isinstance(message_or_payload, str):
            return service_or_message, message_or_payload, payload
        if self.options.service is None:
            raise ValueError(
                "No service configured: set ClientOptions.service to call "
                "log methods with just a message, or pass (service, message)"
            )
        resolved_payload = message_or_payload if message_or_payload is not None else payload
        return self.options.service, service_or_message, resolved_payload

    async def debug(
        self,
        service_or_message: str,
        message: str | dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
        *,
        trace_id: str | None = None,
        span_id: str | None = None,
    ) -> None:
        """Log a DEBUG-level message."""
        service, resolved_message, resolved_metadata = self._resolve_call(
            service_or_message, message, metadata
        )
        await self.log(
            LogEntry(
                service=service,
                level=LogLevel.DEBUG,
                message=resolved_message,
                metadata=resolved_metadata or {},
                trace_id=trace_id,
                span_id=span_id,
            )
        )

    async def info(
        self,
        service_or_message: str,
        message: str | dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
        *,
        trace_id: str | None = None,
        span_id: str | None = None,
    ) -> None:
        """Log an INFO-level message."""
        service, resolved_message, resolved_metadata = self._resolve_call(
            service_or_message, message, metadata
        )
        await self.log(
            LogEntry(
                service=service,
                level=LogLevel.INFO,
                message=resolved_message,
                metadata=resolved_metadata or {},
                trace_id=trace_id,
                span_id=span_id,
            )
        )

    async def warn(
        self,
        service_or_message: str,
        message: str | dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
        *,
        trace_id: str | None = None,
        span_id: str | None = None,
    ) -> None:
        """Log a WARN-level message."""
        service, resolved_message, resolved_metadata = self._resolve_call(
            service_or_message, message, metadata
        )
        await self.log(
            LogEntry(
                service=service,
                level=LogLevel.WARN,
                message=resolved_message,
                metadata=resolved_metadata or {},
                trace_id=trace_id,
                span_id=span_id,
            )
        )

    async def error(
        self,
        service_or_message: str,
        message: str | dict[str, Any] | Exception | None = None,
        metadata_or_error: dict[str, Any] | Exception | None = None,
        *,
        trace_id: str | None = None,
        span_id: str | None = None,
    ) -> None:
        """Log an ERROR-level message. Accepts an Exception for automatic serialization."""
        service, resolved_message, payload = self._resolve_call(
            service_or_message, message, metadata_or_error
        )
        metadata = self._process_metadata_or_error(payload)
        await self.log(
            LogEntry(
                service=service,
                level=LogLevel.ERROR,
                message=resolved_message,
                metadata=metadata,
                trace_id=trace_id,
                span_id=span_id,
            )
        )

    async def critical(
        self,
        service_or_message: str,
        message: str | dict[str, Any] | Exception | None = None,
        metadata_or_error: dict[str, Any] | Exception | None = None,
        *,
        trace_id: str | None = None,
        span_id: str | None = None,
    ) -> None:
        """Log a CRITICAL-level message. Accepts an Exception for automatic serialization."""
        service, resolved_message, payload = self._resolve_call(
            service_or_message, message, metadata_or_error
        )
        metadata = self._process_metadata_or_error(payload)
        await self.log(
            LogEntry(
                service=service,
                level=LogLevel.CRITICAL,
                message=resolved_message,
                metadata=metadata,
                trace_id=trace_id,
                span_id=span_id,
            )
        )

    # -----------------------------------------------------------------------
    # Flush & send
    # -----------------------------------------------------------------------

    async def flush(self, timeout: float | None = None) -> bool:
        """Send what is buffered now, trying at least once. No-op after close().

        Returns within ``timeout`` seconds (``flush_timeout_ms`` by default), True
        when everything buffered at the call was accepted by the server.
        """
        if self._closed:
            return False
        if timeout is None:
            timeout = self.options.flush_timeout_ms / 1000
        self._ensure_loop()
        return await self._drain(timeout)

    def _after_fork(self) -> None:
        self._queue = self._make_queue()
        self._session = self._loop = self._flush_task = None

    # -- sending ------------------------------------------------------------

    def _ensure_loop(self) -> None:
        """Tasks, locks and sessions belong to one event loop: renew them on another."""
        loop = asyncio.get_running_loop()
        if loop is self._loop:
            return
        if self._loop is not None:
            self._session = None
        self._loop, self._flush_task = loop, None
        self._wake, self._sending = asyncio.Event(), asyncio.Lock()

    def _ensure_task(self) -> None:
        self._ensure_loop()
        if self._closed or (self._flush_task is not None and not self._flush_task.done()):
            return
        self._flush_task = asyncio.get_running_loop().create_task(self._flush_loop())

    def _wanted(self) -> bool:
        queue = self._queue
        head = queue.head()
        return not self._flushing and (
            queue.waiting
            or queue.fresh_count >= queue.limits.batch_size
            or (head is not None and head <= self._drain_to)
        )

    async def _flush_loop(self) -> None:
        """Send full batches as they come, the rest every ``flush_interval``."""
        interval = self.options.flush_interval / 1000
        tick = time.monotonic() + interval
        wake = self._wake
        assert wake is not None
        while True:
            if interval > 0 and time.monotonic() >= tick:
                self._drain_to = self._queue.last_seq
                tick = time.monotonic() + interval
            wanted = self._wanted()
            delay = self._queue.delay() if wanted else 0.0
            if wanted and not delay:
                await self._send_one(False, self.options.request_timeout_ms / 1000)
                continue
            if not wanted and not len(self._queue):  # no timer while nothing waits
                self._idle = True
                wake.clear()
                waiter = asyncio.ensure_future(wake.wait())
                try:
                    await asyncio.wait({waiter})
                finally:
                    waiter.cancel()
                    self._idle = False
                tick = time.monotonic() + interval
                continue
            waits = [delay] if wanted else []
            if interval > 0:
                waits.append(max(0.0, tick - time.monotonic()))
            wake.clear()
            if self._wanted() and not self._queue.delay():
                continue
            # not asyncio.wait_for: before 3.12 it can swallow a cancellation
            waiter = asyncio.ensure_future(wake.wait())
            try:
                await asyncio.wait({waiter}, timeout=min(waits) if waits else None)
            finally:
                waiter.cancel()

    async def _send_one(self, forced: bool, timeout: float) -> bool:
        assert self._sending is not None
        if self._sending.locked():
            return False  # one request at a time: the caller comes back
        await self._sending.acquire()
        try:
            batch = self._queue.take(forced)
            if batch is None:
                return False
            self._timeout = timeout
            started = time.monotonic()
            try:
                rejected = await self._send_logs(batch.items)  # aiohttp times out
            except Exception as error:
                kind, retry_after = failure_of(error)
                if self.options.debug:
                    print(f"[LogTide] Send failed ({kind}): {type(error).__name__}: {error}")
                self._queue.failure(batch, kind, retry_after)
                if kind == "retry":
                    self._drain_to = self._queue.last_seq
            except BaseException:
                self._queue.failure(batch, "retry")
                raise
            else:
                latency = (time.monotonic() - started) * 1000
                count = rejected if isinstance(rejected, int) else 0
                self._queue.success(batch, count, latency)
            return True
        finally:
            self._sending.release()

    async def _drain(self, timeout: float) -> bool:
        """Send what is buffered, also during close()."""
        queue = self._queue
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
                    await asyncio.sleep(pause)
                    remaining -= pause
                limit = min(self.options.request_timeout_ms / 1000, remaining)
                if await self._send_one(forced, limit):
                    forced = False
                else:
                    await asyncio.sleep(0.005)  # the task's request is under way
            return queue.metrics.logs_dropped == dropped
        finally:
            self._flushing -= 1
            if self._wake is not None:
                self._wake.set()

    def _drain_at_exit(self) -> None:
        """Not closed, and the event loop is gone: send what is left without it."""
        queue = self._queue
        deadline = time.monotonic() + self.options.flush_timeout_ms / 1000
        session = requests.Session()
        guard = Deadline()
        forced = True
        while (remaining := deadline - time.monotonic()) > 0:
            batch = queue.take(forced)
            if batch is None:
                break
            forced = False
            body, extra = request_body(
                [getattr(e, "_json", None) or serialise(e) for e in batch.items]
            )
            post = functools.partial(
                session.post,
                ingest_url(self.options.api_url or ""),
                headers={**self._get_headers(), **extra},
                data=body,
                timeout=remaining,
            )
            try:
                guard.call(post, remaining).raise_for_status()
            except Exception as error:
                queue.failure(batch, *failure_of(error))
                pause = queue.delay()
                if pause >= deadline - time.monotonic():
                    break
                time.sleep(pause)
            else:
                queue.success(batch)
        queue.clear()
        guard.stop()
        session.close()

    # -----------------------------------------------------------------------
    # Query / read API
    # -----------------------------------------------------------------------

    async def query(self, options: QueryOptions) -> LogsResponse:
        """Query logs with optional filters."""
        params: dict[str, Any] = {"limit": options.limit, "offset": options.offset}
        if options.service:
            params["service"] = options.service
        if options.level:
            params["level"] = options.level.value
        if options.q:
            params["q"] = options.q
        if options.from_time:
            params["from"] = options.from_time.isoformat()
        if options.to_time:
            params["to"] = options.to_time.isoformat()

        async with self._get_session().get(
            f"{self.options.api_url}/api/v1/logs",
            headers=self._get_headers(),
            params=params,
        ) as response:
            response.raise_for_status()
            data = await response.json()
            return LogsResponse(logs=data.get("logs", []), total=data.get("total", 0))

    async def get_by_trace_id(self, trace_id: str) -> list[dict[str, Any]]:
        """Return all log entries for a given trace ID."""
        async with self._get_session().get(
            f"{self.options.api_url}/api/v1/logs/trace/{trace_id}",
            headers=self._get_headers(),
        ) as response:
            response.raise_for_status()
            return await response.json()

    async def get_aggregated_stats(
        self, options: AggregatedStatsOptions
    ) -> AggregatedStatsResponse:
        """Return aggregated statistics over a time range."""
        params: dict[str, Any] = {
            "from": options.from_time.isoformat(),
            "to": options.to_time.isoformat(),
            "interval": options.interval,
        }
        if options.service:
            params["service"] = options.service

        async with self._get_session().get(
            f"{self.options.api_url}/api/v1/logs/aggregated",
            headers=self._get_headers(),
            params=params,
        ) as response:
            response.raise_for_status()
            data = await response.json()
            return AggregatedStatsResponse(
                timeseries=data.get("timeseries", []),
                top_services=data.get("top_services", []),
                top_errors=data.get("top_errors", []),
            )

    async def stream(
        self,
        on_log: Callable[[dict[str, Any]], None],
        on_error: Callable[[Exception], None] | None = None,
        filters: dict[str, str] | None = None,
    ) -> None:
        """
        Stream logs in real-time via SSE. This coroutine runs until cancelled.

        Wrap with asyncio.create_task() to run concurrently.

        Example:
            task = asyncio.create_task(client.stream(on_log=handle_log))
            # ... later:
            task.cancel()
        """
        params: dict[str, str] = dict(filters or {})
        params["token"] = self.options.api_key

        async with self._get_session().get(
            f"{self.options.api_url}/api/v1/logs/stream",
            headers=self._get_headers(),
            params=params,
        ) as response:
            response.raise_for_status()
            async for line_bytes in response.content:
                line = line_bytes.decode("utf-8").strip()
                if line.startswith("data: "):
                    try:
                        on_log(json.loads(line[6:]))
                    except Exception as e:
                        if on_error:
                            on_error(e)

    # -----------------------------------------------------------------------
    # Metrics
    # -----------------------------------------------------------------------

    def get_metrics(self) -> ClientMetrics:
        """Return a snapshot of current SDK metrics."""
        with self._queue.lock:
            return dataclasses.replace(self._queue.metrics)

    def reset_metrics(self) -> None:
        """Reset all SDK metrics to zero."""
        with self._queue.lock:
            self._queue.metrics = ClientMetrics()

    def get_circuit_breaker_state(self) -> CircuitState:
        """Return the current circuit breaker state."""
        return self._queue.breaker.state

    # -----------------------------------------------------------------------
    # Private helpers
    # -----------------------------------------------------------------------

    def _get_session(self) -> aiohttp.ClientSession:
        """Return (or lazily create) the aiohttp session."""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    async def _send_logs(self, logs: list[LogEntry]) -> int:
        """POST one batch to /api/v1/ingest; returns how many the server rejected."""
        body, extra = request_body([getattr(e, "_json", None) or serialise(e) for e in logs])

        async with self._get_session().post(
            ingest_url(self.options.api_url or ""),
            headers={**self._get_headers(), **extra},
            data=body,
            timeout=aiohttp.ClientTimeout(total=self._timeout),
        ) as response:
            response.raise_for_status()
            try:
                rejected = (await response.json()).get("rejected")
            except Exception:
                return 0
        return len(rejected) if isinstance(rejected, list) else 0


# clients never closed: best effort at exit
_unclosed: "weakref.WeakSet[AsyncLogTideClient]" = weakref.WeakSet()


def _drain_unclosed() -> None:
    for client in list(_unclosed):
        try:
            client._drain_at_exit()
        except Exception:
            pass


def _forget_parent_entries() -> None:
    for client in list(_unclosed):
        client._after_fork()


atexit.register(_drain_unclosed)
if hasattr(os, "register_at_fork"):
    # a forked child must not send the parent's entries a second time
    os.register_at_fork(after_in_child=_forget_parent_entries)  # type: ignore[attr-defined,unused-ignore]
