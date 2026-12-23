"""W3C Trace Context utilities.

Implements the parts of https://www.w3.org/TR/trace-context/ the SDK needs:
parsing/formatting the ``traceparent`` header and generating W3C-format
trace/span identifiers. The legacy ``X-Trace-ID`` header is still accepted
as a fallback for backwards compatibility, but is deprecated.
"""

from __future__ import annotations

import logging
import re
import secrets
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

__all__ = [
    "LEGACY_TRACE_HEADER",
    "TRACEPARENT_HEADER",
    "TRACESTATE_HEADER",
    "TraceContext",
    "active_trace_context",
    "active_trace_details",
    "close_open_spans",
    "format_traceparent",
    "generate_span_id",
    "generate_trace_id",
    "inject_traceparent",
    "parse_traceparent",
    "register_active_context_provider",
    "register_open_span_closer",
    "register_server_span_starter",
    "register_tracer",
    "registered_tracer",
    "resolve_trace_id",
    "start_server_span",
]

log = logging.getLogger(__name__)

TRACEPARENT_HEADER = "traceparent"
LEGACY_TRACE_HEADER = "X-Trace-ID"
TRACESTATE_HEADER = "tracestate"

_TRACEPARENT_RE = re.compile(
    r"^(?P<version>[0-9a-f]{2})-"
    r"(?P<trace_id>[0-9a-f]{32})-"
    r"(?P<span_id>[0-9a-f]{16})-"
    r"(?P<flags>[0-9a-f]{2})$"
)


@dataclass(frozen=True)
class TraceContext:
    """Parsed ``traceparent`` header."""

    trace_id: str
    span_id: str
    sampled: bool


def generate_trace_id() -> str:
    """Return a new 32-char lowercase-hex W3C trace id (never all-zero)."""
    while True:
        trace_id = secrets.token_hex(16)
        if trace_id != "0" * 32:
            return trace_id


def generate_span_id() -> str:
    """Return a new 16-char lowercase-hex W3C span id (never all-zero)."""
    while True:
        span_id = secrets.token_hex(8)
        if span_id != "0" * 16:
            return span_id


def parse_traceparent(header: str | None) -> TraceContext | None:
    """Parse a ``traceparent`` header value.

    Returns None for missing or malformed values (wrong lengths, uppercase
    hex, all-zero ids, the forbidden ``ff`` version).
    """
    if not header:
        return None
    match = _TRACEPARENT_RE.match(header.strip())
    if match is None:
        return None
    if match["version"] == "ff":
        return None
    trace_id = match["trace_id"]
    span_id = match["span_id"]
    if trace_id == "0" * 32 or span_id == "0" * 16:
        return None
    sampled = (int(match["flags"], 16) & 0x01) == 0x01
    return TraceContext(trace_id=trace_id, span_id=span_id, sampled=sampled)


def format_traceparent(trace_id: str, span_id: str, sampled: bool = True) -> str:
    """Build a ``traceparent`` header value (version 00)."""
    return f"00-{trace_id}-{span_id}-{'01' if sampled else '00'}"


def resolve_trace_id(traceparent: str | None, legacy: str | None) -> str:
    """Resolve the inbound trace id per spec 005 §2.

    Order: valid ``traceparent`` → legacy ``X-Trace-ID`` value → newly
    generated W3C trace id.
    """
    ctx = parse_traceparent(traceparent)
    if ctx is not None:
        return ctx.trace_id
    if legacy:
        return legacy
    return generate_trace_id()


# --------------------------------------------------- active span lookup

# Optional provider returning the active span's (trace_id, span_id) and
# optionally (sampled, tracestate) as a 4-tuple, used in the trace-context
# resolution order (explicit -> active span -> scope). Registered by
# logtide_sdk.otel when OpenTelemetry tracing is configured.
_active_context_provider = None

# Optional factory creating the SERVER span of an inbound request. Registered
# by logtide_sdk.otel together with the provider above.
_server_span_starter = None

# The OpenTelemetry tracer of the preset, used by logtide_sdk.ai. None until
# configure_tracing runs, so AI helpers record nothing before that.
_tracer = None


def register_active_context_provider(provider) -> None:
    """Register (or clear, with None) the active-span context provider."""
    global _active_context_provider
    _active_context_provider = provider


def register_server_span_starter(starter) -> None:
    """Register (or clear, with None) the inbound server span factory."""
    global _server_span_starter
    _server_span_starter = starter


def register_tracer(tracer: Any) -> None:
    """Register (or clear, with None) the tracer of the SDK's own spans."""
    global _tracer
    _tracer = tracer


def registered_tracer() -> Any:
    """The tracer set up by ``configure_tracing``, or None."""
    return _tracer


# Ends the spans still open when the tracing SDK closes (logtide_sdk.ai).
_open_span_closers: list[Callable[[], None]] = []


def register_open_span_closer(closer: Callable[[], None]) -> None:
    """Add a function that ends spans still open, run when tracing shuts down."""
    _open_span_closers.append(closer)


def close_open_spans() -> None:
    """End the spans still open, so that they are exported."""
    for closer in _open_span_closers:
        try:
            closer()
        except Exception as error:  # noqa: BLE001  # shutting down must go on
            log.debug("Could not end the open spans: %s", type(error).__name__)


def active_trace_details() -> tuple[str | None, str | None, bool, str | None]:
    """Return the active span's (trace_id, span_id, sampled, tracestate).

    ``(None, None, True, None)`` when no span is active.
    """
    if _active_context_provider is None:
        return None, None, True, None
    try:
        result = _active_context_provider()
    except Exception:
        return None, None, True, None
    if not result or result[0] is None:
        return None, None, True, None
    if len(result) >= 4:
        return result[0], result[1], bool(result[2]), result[3]
    return result[0], result[1], True, None


def active_trace_context() -> tuple[str | None, str | None]:
    """Return the active span's (trace_id, span_id), or (None, None)."""
    trace_id, span_id, _, _ = active_trace_details()
    return trace_id, span_id


def start_server_span(method: str, path: str, headers):
    """Start the SERVER span of an inbound request, or return None.

    ``headers`` is a mapping of the request headers. Returns None when no
    OpenTelemetry preset is configured. The returned handle has
    ``set_route(route)``, ``set_status_code(code)``, ``record_exception(exc)``
    and ``end()``; the span is the active one until ``end()``.
    """
    if _server_span_starter is None:
        return None
    try:
        return _server_span_starter(method, path, headers)
    except Exception:
        return None


def inject_traceparent(headers) -> None:
    """Inject a W3C ``traceparent`` header for an outbound HTTP call (C25).

    Source order: active span (when OTel tracing is configured) -> current
    scope's trace context. The header carries the real sampled flag and, when
    there is one, the ``tracestate`` header is sent along. A scope without a
    span id gets a fresh one. Does nothing when no trace context is active or
    the header is already set.

    Works with any mutable mapping (``requests``/``httpx`` headers dicts)::

        headers = {}
        inject_traceparent(headers)
        requests.get(url, headers=headers)
    """
    if "traceparent" in headers:
        return

    trace_id, span_id, sampled, tracestate = active_trace_details()
    if trace_id is None:
        from logtide_sdk.scope import get_current_scope  # local: avoid cycle

        scope = get_current_scope()
        trace_id = scope.trace_id
        span_id = scope.span_id
        sampled = True if scope.trace_sampled is None else scope.trace_sampled
        tracestate = scope.trace_state

    if trace_id is None:
        return
    if span_id is None:
        span_id = generate_span_id()

    headers[TRACEPARENT_HEADER] = format_traceparent(trace_id, span_id, sampled)
    if tracestate and "tracestate" not in headers:
        headers[TRACESTATE_HEADER] = tracestate
