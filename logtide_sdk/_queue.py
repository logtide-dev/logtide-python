"""What waits to be sent, and when it may be (spec 002 §5 to §7).

One ``Queue`` per buffer (logs, spans). It does no I/O: a sender takes a batch,
sends it and reports the outcome. Entries are kept as their serialised bytes,
oldest first, and a batch that fails goes back to the front.
"""

from __future__ import annotations

import logging
import random
import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from logtide_sdk.circuit_breaker import CircuitBreaker
from logtide_sdk.enums import CircuitState
from logtide_sdk.models import ClientMetrics

log = logging.getLogger(__name__)

MAX_REQUEST_ENTRIES = 1000
_MAX_PAUSE = 10.0
_MAX_RETRY_AFTER = 300.0
_MAX_SPLITS = 64
# batches this large refused in full, this many in a row, stop the splitting
_REFUSED_BATCH = 10
_REFUSED_IN_A_ROW = 2
_LATENCY_WINDOW = 100

# API keys already warned about: once for logs and spans together
_warned_keys: set[int] = set()


@dataclass
class Limits:
    batch_size: int = 100
    max_batch_bytes: int = 5 * 1024 * 1024
    max_buffer_size: int = 20_000
    max_buffer_bytes: int = 16 * 1024 * 1024
    max_retries: int = 30
    retry_delay: float = 1.0


class Record:
    __slots__ = ("data", "item", "seq")

    def __init__(self, item: Any, data: bytes, seq: int) -> None:
        self.item, self.data, self.seq = item, data, seq


class Origin:
    """One batch as first taken, shared by the pieces it is split into."""

    def __init__(self, size: int) -> None:
        self.size = size
        self.splits = 0
        self.pieces = 1  # not yet accepted or given up
        self.accepted = False


class Batch:
    def __init__(self, records: list[Record], origin: Origin | None = None) -> None:
        self.records = records
        self.origin = Origin(len(records)) if origin is None else origin
        self.attempts = 0
        self.free = False  # forced through an open breaker: not counted as an attempt

    @property
    def items(self) -> list[Any]:
        return [record.item for record in self.records]


class Queue:
    def __init__(
        self,
        limits: Limits,
        breaker: CircuitBreaker,
        clock: Callable[[], float] = time.monotonic,
        api_key: str = "",
    ) -> None:
        self._key = hash(api_key)  # not the key itself
        self.limits = limits
        self.breaker = breaker
        self.metrics = ClientMetrics()
        self.lock = threading.RLock()
        self.clock = clock
        self.bytes = 0  # of what waits, the batch being sent apart
        self.last_seq = 0
        self.closed = False
        self._fresh: deque[Record] = deque()
        self._waiting: deque[Batch] = deque()  # to be sent again, ahead of the rest
        self._waiting_count = 0
        self._in_flight: Batch | None = None
        self._failures = 0  # consecutive failed requests
        self._pause_until = 0.0
        self._latencies: deque[float] = deque(maxlen=_LATENCY_WINDOW)
        self._dropping = False
        self._refused_in_a_row = 0
        self._warned_refused = False

    # ------------------------------------------------------------- content

    def __len__(self) -> int:
        with self.lock:
            return self._waiting_count + len(self._fresh)

    @property
    def fresh_count(self) -> int:
        return len(self._fresh)

    @property
    def waiting(self) -> bool:
        return bool(self._waiting)

    def items(self) -> list[Any]:
        with self.lock:
            waiting = [r for batch in self._waiting for r in batch.records]
            return [record.item for record in (*waiting, *self._fresh)]

    def head(self) -> int | None:
        """The oldest entry not yet delivered or given up, being sent included."""
        with self.lock:
            if self._in_flight is not None:
                return self._in_flight.records[0].seq
            if self._waiting:
                return self._waiting[0].records[0].seq
            return self._fresh[0].seq if self._fresh else None

    def add(self, item: Any, data: bytes) -> None:
        with self.lock:
            if self.closed:
                self.metrics.logs_dropped += 1
                return
            self.last_seq += 1
            self._fresh.append(Record(item, data, self.last_seq))
            self.bytes += len(data)
            self._enforce_limits()

    def drop(self, count: int = 1) -> None:
        """Count entries that never got in."""
        with self.lock:
            self.metrics.logs_dropped += count

    def _oldest(self) -> Record:
        if self._waiting:
            batch = self._waiting[0]
            record = batch.records.pop(0)
            self._waiting_count -= 1
            if not batch.records:
                self._waiting.popleft()
            return record
        return self._fresh.popleft()

    def _enforce_limits(self) -> None:
        over = False
        while len(self) and (
            len(self) > self.limits.max_buffer_size or self.bytes > self.limits.max_buffer_bytes
        ):
            self.bytes -= len(self._oldest().data)
            self.metrics.logs_dropped += 1
            over = True
        if over and not self._dropping:
            log.debug("LogTide buffer full: dropping the oldest entries")
        self._dropping = over

    def clear(self) -> None:
        """Give up on everything, counted. What is being sent is given up too."""
        with self.lock:
            lost = len(self)
            if self._in_flight is not None:
                lost += len(self._in_flight.records)
                self._in_flight = None
            self.metrics.logs_dropped += lost
            self._fresh.clear()
            self._waiting.clear()
            self._waiting_count = self.bytes = 0

    # ------------------------------------------------------------- sending

    def delay(self) -> float:
        """Seconds until a request is allowed, 0 when it is now."""
        with self.lock:
            wait = self._pause_until - self.clock()
            if self.breaker.state == CircuitState.OPEN:
                wait = max(wait, self.breaker.remaining())
            return max(0.0, wait)

    def take(self, forced: bool = False) -> Batch | None:
        """The next request, or None: nothing to send, one under way, or too early.

        ``forced`` (flush and close) tries in spite of a pause or an open breaker.
        """
        with self.lock:
            if self._in_flight is not None or (not forced and self.delay() > 0):
                return None
            if self._waiting:
                batch = self._waiting.popleft()
                self._waiting_count -= len(batch.records)
            elif self._fresh:
                batch = Batch(self._next_records())
            else:
                return None
            self.bytes -= sum(len(record.data) for record in batch.records)
            batch.free = forced and self.breaker.state == CircuitState.OPEN
            self._in_flight = batch
            return batch

    def _next_records(self) -> list[Record]:
        most = max(1, min(self.limits.batch_size, MAX_REQUEST_ENTRIES))
        records = [self._fresh.popleft()]
        size = len(records[0].data) + 16  # the envelope and the commas
        while self._fresh and len(records) < most:
            size += len(self._fresh[0].data) + 1
            if size > self.limits.max_batch_bytes:
                break
            records.append(self._fresh.popleft())
        return records

    def _requeue(self, *batches: Batch) -> None:
        for batch in reversed(batches):
            self._waiting.appendleft(batch)
            self._waiting_count += len(batch.records)
            self.bytes += sum(len(record.data) for record in batch.records)
        self._enforce_limits()

    def success(self, batch: Batch, rejected: int = 0, latency_ms: float | None = None) -> None:
        with self.lock:
            if not self._finish(batch):
                return
            self.breaker.record_success()
            self._failures, self._pause_until = 0, 0.0
            batch.origin.accepted = True
            batch.origin.pieces -= 1
            self._refused_in_a_row, self._warned_refused = 0, False
            self.metrics.logs_sent += len(batch.records) - rejected
            self.metrics.logs_dropped += rejected
            if latency_ms is not None:
                self._latencies.append(latency_ms)
                self.metrics.avg_latency_ms = sum(self._latencies) / len(self._latencies)

    def failure(self, batch: Batch, kind: str, retry_after: float | None = None) -> None:
        """``kind``: ``retry``, ``split`` (400, 413), ``auth`` (401, 403) or ``drop``."""
        with self.lock:
            if not self._finish(batch):
                return
            self.metrics.errors += 1
            if kind == "retry":
                self._retry(batch, retry_after)
            elif kind == "split":
                self._split(batch)
            else:
                self.metrics.logs_dropped += len(batch.records)
                if kind == "auth" and self._key not in _warned_keys:
                    _warned_keys.add(self._key)
                    log.warning(
                        "LogTide refused the API key: entries are dropped until it is accepted"
                        " (check api_key, HTTP 401/403)"
                    )

    def _finish(self, batch: Batch) -> bool:
        if self._in_flight is not batch:
            return False  # given up meanwhile, and already counted
        self._in_flight = None
        return True

    def _retry(self, batch: Batch, retry_after: float | None) -> None:
        was_open = self.breaker.state == CircuitState.OPEN
        self.breaker.record_failure()
        if not was_open and self.breaker.state == CircuitState.OPEN:
            self.metrics.circuit_breaker_trips += 1
        self._failures += 1
        if retry_after is not None:
            pause = min(retry_after, _MAX_RETRY_AFTER)
        else:
            pause = min(self.limits.retry_delay * 2 ** min(self._failures - 1, 30), _MAX_PAUSE)
            pause *= random.uniform(0.8, 1.0)
        self._pause_until = self.clock() + pause
        if not batch.free:
            batch.attempts += 1
        if batch.attempts > self.limits.max_retries:
            self.metrics.logs_dropped += len(batch.records)
            return
        self.metrics.retries += 1
        self._requeue(batch)

    def _split(self, batch: Batch) -> None:
        # the server answered: not a failure of the connection
        self.breaker.record_success()
        self._failures, self._pause_until = 0, 0.0
        origin = batch.origin
        # everything is being refused: one request each, until one is accepted
        refusing = self._refused_in_a_row >= _REFUSED_IN_A_ROW and origin.splits == 0
        if refusing or len(batch.records) == 1 or origin.splits >= _MAX_SPLITS:
            self.metrics.logs_dropped += len(batch.records)
            origin.pieces -= 1
            if refusing and not self._warned_refused:
                self._warned_refused = True
                log.warning(
                    "LogTide refused whole batches (HTTP 400/413): they are dropped unsplit"
                    " until one is accepted"
                )
            elif not origin.pieces and not origin.accepted and origin.size >= _REFUSED_BATCH:
                self._refused_in_a_row += 1
            return
        origin.splits += 1
        origin.pieces += 1
        middle = len(batch.records) // 2
        self._requeue(Batch(batch.records[:middle], origin), Batch(batch.records[middle:], origin))
