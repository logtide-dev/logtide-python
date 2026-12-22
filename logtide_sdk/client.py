"""Main LogTide SDK client implementation."""

import atexit
import dataclasses
import json
import random
from collections.abc import Callable, Generator
from contextlib import contextmanager
from threading import Event, Thread
from typing import Any

import requests

from logtide_sdk._base_client import BaseClient, ingest_url, request_body, serialise
from logtide_sdk._sender import Sender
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
from logtide_sdk.tracecontext import generate_trace_id

# ---------------------------------------------------------------------------
# Module-level helpers (importable by async_client and middleware)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Main client
# ---------------------------------------------------------------------------


class LogTideClient(BaseClient):
    """
    LogTide SDK Client.

    Main client for sending structured logs to LogTide with automatic batching,
    retry logic, circuit breaker, connection reuse, and query capabilities.
    """

    def __init__(self, options: ClientOptions) -> None:
        """
        Initialize LogTide client.

        Args:
            options: Client configuration options
        """
        super().__init__(options=options)

        self._closed = False

        # Persistent HTTP session for connection reuse across requests
        self._session = requests.Session()
        # the longest the request under way may take (flush() shortens it)
        self._timeout = options.request_timeout_ms / 1000

        # Buffer, batching and retries live in the sender, which also resets
        # itself in forked children (prefork servers)
        self._sender = Sender(
            self._make_queue,
            self._send_batch,
            interval=options.flush_interval / 1000,
            request_timeout=self._timeout,
            debug=options.debug,
        )
        self._sender.on_fork = self._new_session
        self._sender.deadline.on_abandon = self._new_session

        # Register cleanup on interpreter exit
        atexit.register(self.close)

        if options.flush_interval > 0:
            self._sender.start()

        if self.options.debug:
            print(f"[LogTide] Client initialized: {options.api_url}")

    def _new_session(self) -> None:
        # not closed: that would send on sockets still shared with the parent
        self._session = requests.Session()

    @property
    def _buffer(self) -> list[LogEntry]:
        """The entries waiting to be sent (read only, for tests and debugging)."""
        return self._sender.queue.items()

    @_buffer.setter
    def _buffer(self, entries: list[LogEntry]) -> None:
        self._sender.queue.clear()
        for entry in entries:
            self._sender.queue.add(entry, serialise(entry).encode())

    @contextmanager
    def with_trace_id(self, trace_id: str) -> Generator[None]:
        """
        Context manager that sets a trace ID for the duration of the block,
        then restores the previous value.

        Args:
            trace_id: Trace ID to use within context

        Example:
            with client.with_trace_id('request-123'):
                client.info('api', 'Processing request')
        """
        old_trace_id = self._trace_id
        self._trace_id = trace_id
        try:
            yield
        finally:
            self._trace_id = old_trace_id

    @contextmanager
    def with_new_trace_id(self) -> Generator[None]:
        """
        Context manager with an auto-generated UUID trace ID.

        Example:
            with client.with_new_trace_id():
                client.info('worker', 'Background job')
        """
        with self.with_trace_id(generate_trace_id()):
            yield

    # -----------------------------------------------------------------------
    # Logging methods
    # -----------------------------------------------------------------------

    def _resolve_call(
        self,
        service_or_message: str,
        message_or_payload: Any,
        payload: Any,
    ) -> tuple[str, str, Any]:
        """Support both call forms (spec 004 §3).

        Legacy: (service, message, payload). New: (message, payload) with the
        service taken from ClientOptions.service. The second positional
        argument disambiguates: a string means legacy, anything else means
        the new form (it is the payload).
        """
        if isinstance(message_or_payload, str):
            return service_or_message, message_or_payload, payload
        if self.options.service is None:
            raise ValueError(
                "No service configured: set ClientOptions.service to call "
                "log methods with just a message, or pass (service, message)"
            )
        resolved_payload = message_or_payload if message_or_payload is not None else payload
        return self.options.service, service_or_message, resolved_payload

    def log(self, entry: LogEntry) -> None:
        """
        Log a pre-built entry. Applies trace ID, global metadata, and payload
        limits and buffers it. Never waits for the network and never raises:
        when the buffer is full the oldest entry is dropped and counted.

        Args:
            entry: Log entry to send
        """
        if self._is_logging_disabled():
            if self._closed:
                self._sender.queue.drop()
            return

        try:
            self._sender.check_pid()
            prepared = self._prepare(entry)
            if prepared is None:
                return
            data = serialise(prepared)
            prepared._json = data  # type: ignore[attr-defined]
            self._sender.put(prepared, data.encode("utf-8"))
        except Exception as error:
            self._sender.queue.drop()
            if self.options.debug:
                print(f"[LogTide] Entry dropped: {type(error).__name__}")

    def _prepare(self, entry: LogEntry) -> LogEntry | None:
        """The entry as it is sent, or None when a hook or sampling drops it."""
        self._pin_trace_id_to_entry(entry)

        # Merge global metadata (entry metadata wins on collision)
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

    def debug(
        self,
        service_or_message: str,
        message: str | dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
        *,
        trace_id: str | None = None,
        span_id: str | None = None,
    ) -> None:
        """Log a DEBUG-level message.

        Call as ``debug(message)`` / ``debug(message, metadata)`` with the
        service from ClientOptions, or legacy ``debug(service, message)``.
        """
        service, resolved_message, resolved_metadata = self._resolve_call(
            service_or_message, message, metadata
        )
        self.log(
            LogEntry(
                service=service,
                level=LogLevel.DEBUG,
                message=resolved_message,
                metadata=resolved_metadata or {},
                trace_id=trace_id,
                span_id=span_id,
            )
        )

    def info(
        self,
        service_or_message: str,
        message: str | dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
        *,
        trace_id: str | None = None,
        span_id: str | None = None,
    ) -> None:
        """Log an INFO-level message.

        Call as ``info(message)`` / ``info(message, metadata)`` with the
        service from ClientOptions, or legacy ``info(service, message)``.
        """
        service, resolved_message, resolved_metadata = self._resolve_call(
            service_or_message, message, metadata
        )
        self.log(
            LogEntry(
                service=service,
                level=LogLevel.INFO,
                message=resolved_message,
                metadata=resolved_metadata or {},
                trace_id=trace_id,
                span_id=span_id,
            )
        )

    def warn(
        self,
        service_or_message: str,
        message: str | dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
        *,
        trace_id: str | None = None,
        span_id: str | None = None,
    ) -> None:
        """Log a WARN-level message.

        Call as ``warn(message)`` / ``warn(message, metadata)`` with the
        service from ClientOptions, or legacy ``warn(service, message)``.
        """
        service, resolved_message, resolved_metadata = self._resolve_call(
            service_or_message, message, metadata
        )
        self.log(
            LogEntry(
                service=service,
                level=LogLevel.WARN,
                message=resolved_message,
                metadata=resolved_metadata or {},
                trace_id=trace_id,
                span_id=span_id,
            )
        )

    def error(
        self,
        service_or_message: str,
        message: str | dict[str, Any] | Exception | None = None,
        metadata_or_error: dict[str, Any] | Exception | None = None,
        *,
        trace_id: str | None = None,
        span_id: str | None = None,
    ) -> None:
        """
        Log an ERROR-level message.

        Args:
            service: Service name
            message: Log message
            metadata_or_error: Metadata dict or Exception (serialized automatically)
        """
        service, resolved_message, payload = self._resolve_call(
            service_or_message, message, metadata_or_error
        )
        metadata = self._process_metadata_or_error(payload)
        self.log(
            LogEntry(
                service=service,
                level=LogLevel.ERROR,
                message=resolved_message,
                metadata=metadata,
                trace_id=trace_id,
                span_id=span_id,
            )
        )

    def critical(
        self,
        service_or_message: str,
        message: str | dict[str, Any] | Exception | None = None,
        metadata_or_error: dict[str, Any] | Exception | None = None,
        *,
        trace_id: str | None = None,
        span_id: str | None = None,
    ) -> None:
        """
        Log a CRITICAL-level message.

        Args:
            service: Service name
            message: Log message
            metadata_or_error: Metadata dict or Exception (serialized automatically)
        """
        service, resolved_message, payload = self._resolve_call(
            service_or_message, message, metadata_or_error
        )
        metadata = self._process_metadata_or_error(payload)
        self.log(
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

    def flush(self, timeout: float | None = None) -> bool:
        """Send what is buffered now, trying at least once.

        Returns within ``timeout`` seconds (``flush_timeout_ms`` by default), True
        when everything buffered at the call was accepted by the server.
        """
        if timeout is None:
            timeout = self.options.flush_timeout_ms / 1000
        return self._sender.flush(timeout)

    # -----------------------------------------------------------------------
    # Query / read API
    # -----------------------------------------------------------------------

    def query(self, options: QueryOptions) -> LogsResponse:
        """
        Query logs with filters.

        Args:
            options: Query options (service, level, time range, full-text search)

        Returns:
            LogsResponse with matched logs and total count

        Raises:
            requests.RequestException: On API error
        """
        params: dict[str, Any] = {
            "limit": options.limit,
            "offset": options.offset,
        }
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

        response = self._session.get(
            f"{self.options.api_url}/api/v1/logs",
            headers=self._get_headers(),
            params=params,
            timeout=30,
        )
        response.raise_for_status()
        data = response.json()
        return LogsResponse(logs=data.get("logs", []), total=data.get("total", 0))

    def get_by_trace_id(self, trace_id: str) -> list[dict[str, Any]]:
        """
        Get all logs belonging to a trace ID.

        Args:
            trace_id: Trace ID to look up

        Returns:
            List of log entry dicts
        """
        response = self._session.get(
            f"{self.options.api_url}/api/v1/logs/trace/{trace_id}",
            headers=self._get_headers(),
            timeout=30,
        )
        response.raise_for_status()
        return response.json()

    def get_aggregated_stats(self, options: AggregatedStatsOptions) -> AggregatedStatsResponse:
        """
        Get aggregated log statistics over a time range.

        Args:
            options: Time range, interval, and optional service filter

        Returns:
            AggregatedStatsResponse with timeseries, top services, and top errors
        """
        params: dict[str, Any] = {
            "from": options.from_time.isoformat(),
            "to": options.to_time.isoformat(),
            "interval": options.interval,
        }
        if options.service:
            params["service"] = options.service

        response = self._session.get(
            f"{self.options.api_url}/api/v1/logs/aggregated",
            headers=self._get_headers(),
            params=params,
            timeout=30,
        )
        response.raise_for_status()
        data = response.json()
        return AggregatedStatsResponse(
            timeseries=data.get("timeseries", []),
            top_services=data.get("top_services", []),
            top_errors=data.get("top_errors", []),
        )

    def stream(
        self,
        on_log: Callable[[dict[str, Any]], None],
        on_error: Callable[[Exception], None] | None = None,
        filters: dict[str, str] | None = None,
    ) -> Callable[[], None]:
        """
        Stream logs in real-time via Server-Sent Events.

        Runs in a background daemon thread and returns immediately.

        Args:
            on_log: Callback invoked for each incoming log entry dict
            on_error: Optional callback for connection or parse errors
            filters: Optional SSE filters, e.g. {'service': 'api', 'level': 'error'}

        Returns:
            A stop callable — call it to terminate the stream.

        Example:
            stop = client.stream(on_log=handle_log, filters={'level': 'error'})
            # ... later:
            stop()
        """
        params: dict[str, str] = dict(filters or {})
        params["token"] = self.options.api_key
        url = f"{self.options.api_url}/api/v1/logs/stream"
        stop_event = Event()

        def _run() -> None:
            try:
                with self._session.get(
                    url,
                    params=params,
                    stream=True,
                    timeout=None,
                    headers=self._get_headers(),
                ) as response:
                    response.raise_for_status()
                    for line in response.iter_lines():
                        if stop_event.is_set():
                            break
                        if not line:
                            continue
                        line_str = line.decode("utf-8") if isinstance(line, bytes) else line
                        if line_str.startswith("data: "):
                            try:
                                log_data = json.loads(line_str[6:])
                                on_log(log_data)
                            except Exception as e:
                                if on_error:
                                    on_error(e)
            except Exception as e:
                if not stop_event.is_set() and on_error:
                    on_error(e)

        t = Thread(target=_run, daemon=True)
        t.start()

        def stop() -> None:
            stop_event.set()

        return stop

    # -----------------------------------------------------------------------
    # Metrics
    # -----------------------------------------------------------------------

    def get_metrics(self) -> ClientMetrics:
        """
        Return a snapshot of the current SDK metrics.

        Returns:
            ClientMetrics dataclass with counters and average latency
        """
        with self._sender.queue.lock:
            return dataclasses.replace(self._sender.queue.metrics)

    def reset_metrics(self) -> None:
        """Reset all SDK metrics to zero."""
        with self._sender.queue.lock:
            self._sender.queue.metrics = ClientMetrics()

    def get_circuit_breaker_state(self) -> CircuitState:
        """
        Return the current circuit breaker state.

        Returns:
            CircuitState enum value (CLOSED, OPEN, or HALF_OPEN)
        """
        return self._sender.queue.breaker.state

    # -----------------------------------------------------------------------
    # Lifecycle
    # -----------------------------------------------------------------------

    def close(self) -> None:
        """Flush (within ``flush_timeout_ms``), stop sending and close the session.

        What could not be delivered is counted as dropped. Safe to call twice.
        """
        if self._closed:
            return

        self._closed = True
        self._sender.close(self.options.flush_timeout_ms / 1000)
        self._session.close()

        if self.options.debug:
            print("[LogTide] Client closed")

    def __del__(self) -> None:
        """Destructor — ensures cleanup if close() was not called explicitly."""
        try:
            self.close()
        except Exception:
            pass

    # -----------------------------------------------------------------------
    # Private helpers
    # -----------------------------------------------------------------------

    def _send_batch(self, entries: list[LogEntry], timeout: float) -> int:
        self._timeout = timeout
        return self._send_logs(entries)

    def _send_logs(self, log_entries: list[LogEntry]) -> int:
        """POST one batch to /api/v1/ingest; returns how many the server rejected."""
        body, extra = request_body(
            [getattr(e, "_json", None) or serialise(e) for e in log_entries]
        )
        headers = {**self._get_headers(), **extra}
        timeout = self._timeout

        response = self._session.post(
            ingest_url(self.options.api_url or ""),
            headers=headers,
            data=body,
            timeout=int(timeout) if timeout == int(timeout) else timeout,
        )
        response.raise_for_status()
        try:
            rejected = response.json().get("rejected")
        except Exception:
            return 0
        return len(rejected) if isinstance(rejected, list) else 0
