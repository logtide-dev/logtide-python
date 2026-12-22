import gzip
import json
import re
import socket
from typing import Any

from logtide_sdk._queue import Limits, Queue
from logtide_sdk.circuit_breaker import CircuitBreaker
from logtide_sdk.json_encoder import logtide_json_dumps
from logtide_sdk.models import ClientOptions, LogEntry, PayloadLimitsOptions
from logtide_sdk.payload_limits import apply_payload_limits
from logtide_sdk.scope import get_current_scope
from logtide_sdk.serialization import outline_exception, serialize_exception
from logtide_sdk.tracecontext import active_trace_context, generate_trace_id

# integers beyond this lose precision in JSON readers
_MAX_SAFE_INTEGER = 2**53
_LONG_NUMBER = re.compile(r"\d{16}")


def _exact_int(digits: str) -> int | str:
    value = int(digits)
    return value if -_MAX_SAFE_INTEGER <= value <= _MAX_SAFE_INTEGER else digits


def host_name(configured: str | None) -> str:
    """The configured host name, else the system's. Empty means: send none."""
    if configured is None:
        try:
            configured = socket.gethostname()
        except OSError:
            configured = ""
    return configured[:255]


def serialise(entry: LogEntry) -> str:
    """One entry as JSON that can always be encoded."""
    text = logtide_json_dumps(entry.to_dict())
    if _LONG_NUMBER.search(text):  # rare: rewrite the big integers as strings
        data = json.loads(text, parse_int=_exact_int)
        text = json.dumps(data, separators=(",", ":"), ensure_ascii=False)
    return text.encode("utf-8", "replace").decode("utf-8")


def ingest_url(api_url: str) -> str:
    """The ingestion endpoint, also when the configured URL already ends with it."""
    return f"{api_url.rstrip('/').removesuffix('/api/v1/ingest')}/api/v1/ingest"


def request_body(entries: list[str]) -> tuple[str | bytes, dict[str, str]]:
    """The body of one ingestion request and the headers it needs."""
    body = '{"logs":[' + ",".join(entries) + "]}"
    if len(body) > _COMPRESS_OVER:
        return gzip.compress(body.encode("utf-8"), 6), {"Content-Encoding": "gzip"}
    return (body if body.isascii() else body.encode("utf-8")), {}


_COMPRESS_OVER = 1024 * 1024


class BaseClient:
    """
    Base LogTide SDK Client. (more like helper to be DRY for now)
    """

    def __init__(self, options: ClientOptions) -> None:
        self.options = options

        self._payload_limits = options.payload_limits or PayloadLimitsOptions()
        self._trace_id: str | None = None
        self._closed = False
        self._hostname = host_name(options.hostname)

    def _make_queue(self) -> Queue:
        options = self.options
        limits = Limits(
            batch_size=options.batch_size,
            max_batch_bytes=options.max_batch_bytes,
            max_buffer_size=options.max_buffer_size,
            max_buffer_bytes=options.max_buffer_bytes,
            max_retries=options.max_retries,
            retry_delay=options.retry_delay_ms / 1000,
        )
        breaker = CircuitBreaker(
            options.circuit_breaker_threshold, options.circuit_breaker_reset_ms
        )
        return Queue(limits, breaker, api_key=options.api_key or "")

    def set_trace_id(self, trace_id: str | None) -> None:
        """Set trace ID for subsequent logs."""
        self._trace_id = trace_id

    def get_trace_id(self) -> str | None:
        """Return the current trace ID."""
        return self._trace_id

    def _stamp_hostname(self, entry: LogEntry) -> None:
        """Top level ``hostname``, and in the metadata for servers before 1.10,
        which strip the former. One the caller put in the metadata wins."""
        if not self._hostname:
            return
        entry.metadata = {"hostname": self._hostname, **entry.metadata}
        name = entry.metadata["hostname"]
        entry.hostname = name[:255] if isinstance(name, str) and name else self._hostname

    def _get_headers(self) -> dict[str, str]:
        """Return HTTP headers for all API requests."""
        assert self.options.api_key, "Get headers somehow with unset API Key"

        return {
            "X-API-Key": self.options.api_key,
            "Content-Type": "application/json",
        }

    def _apply_payload_limits(self, entry: LogEntry) -> None:
        """Enforce payload limits on entry.metadata in-place."""
        if not entry.metadata:
            return

        lim = self._payload_limits
        entry.metadata = apply_payload_limits(entry.metadata, "root", lim)

        raw = logtide_json_dumps(entry)
        if len(raw.encode("utf-8", "replace")) > lim.max_log_size:
            if self.options.debug:
                # TODO: replace all prints with logging
                print(f"[LogTide] Log entry too large ({len(raw)} bytes), truncating metadata")

            self._truncate_entry(entry, len(raw.encode("utf-8", "replace")))

    def _truncate_entry(self, entry: LogEntry, original_size: int) -> None:
        """Keep of an oversized entry what still fits: the exception, losing its
        outermost frames first, since errors are grouped by the innermost."""
        marker: dict[str, Any] = {"_truncated": True, "_original_size": original_size}
        exception = entry.metadata.get("exception")
        if isinstance(exception, dict) and isinstance(exception.get("stacktrace"), list):
            for frames in (100, 75, 50, 35, 25, 15, 10, 5, 2, 1, 0):
                entry.metadata = {**marker, "exception": outline_exception(exception, frames)}
                size = len(logtide_json_dumps(entry).encode("utf-8", "replace"))
                if size <= self._payload_limits.max_log_size:
                    return
        entry.metadata = marker

    def _process_metadata_or_error(
        self, metadata_or_error: dict[str, Any] | Exception | None
    ) -> dict[str, Any]:
        """
        Normalise the metadata_or_error parameter used by error() and critical().
        Exceptions are serialized to a structured 'exception' key.
        """
        if metadata_or_error is None:
            return {}
        if isinstance(metadata_or_error, dict):
            return metadata_or_error
        return {"exception": serialize_exception(metadata_or_error)}

    def _is_logging_disabled(self) -> bool:
        if self._closed or self.options.local_mode is True:
            return True
        if self.options.local_mode == "if_unset_api_key" and not self.options.api_key:
            return True
        return False

    def _pin_trace_id_to_entry(self, entry: LogEntry):
        self._set_trace_and_span_id_from_context(entry)

        # Merge the current scope (tags, user, breadcrumbs, session, trace ctx).
        # Runs before trace-id injection so the scope's trace context wins
        # over auto-generation.
        get_current_scope().apply_to_entry(entry)

        # Inject trace ID (last resort: generation or client instance variable)
        if entry.trace_id is None:
            if self.options.auto_trace_id:
                entry.trace_id = generate_trace_id()
            elif self._trace_id is not None:
                entry.trace_id = self._trace_id

    def _set_trace_and_span_id_from_context(self, entry: LogEntry) -> None:
        # Active-span trace context (resolution order per spec 005 §4:
        # explicit -> active span -> scope -> client context/generation).
        if entry.trace_id is not None:
            return

        active_trace, active_span = active_trace_context()
        if active_trace is None:
            return

        entry.trace_id = active_trace
        if entry.span_id is None:
            entry.span_id = active_span
