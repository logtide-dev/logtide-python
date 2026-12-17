"""Per-request trace handling shared by the framework middleware."""

from __future__ import annotations

from logtide_sdk.scope import Scope
from logtide_sdk.tracecontext import (
    LEGACY_TRACE_HEADER,
    TRACEPARENT_HEADER,
    TRACESTATE_HEADER,
    active_trace_context,
    parse_traceparent,
    resolve_trace_id,
    start_server_span,
)


class RequestTrace:
    """Trace state of one request.

    With an active OpenTelemetry span (an official instrumentor's, or the
    SERVER span this middleware creates when the preset is configured) log
    calls get ``trace_id=None`` so the client reads the active span's ids.
    Without OpenTelemetry the trace id comes from the inbound ``traceparent``
    (then the legacy header) or is generated.
    """

    def __init__(self, fallback_trace_id: str, span=None) -> None:
        self._fallback = fallback_trace_id
        self._span = span
        self._recorded: set[int] = set()

    @property
    def trace_id(self) -> str | None:
        """Value for the ``trace_id`` argument of log calls."""
        if active_trace_context()[0] is not None:
            return None
        return self._fallback

    def set_route(self, route: str | None) -> None:
        if self._span is not None:
            self._span.set_route(route)

    def set_status_code(self, code: int) -> None:
        if self._span is not None:
            self._span.set_status_code(code)

    def record_exception(self, exc: BaseException) -> None:
        if self._span is not None and id(exc) not in self._recorded:
            self._recorded.add(id(exc))
            self._span.record_exception(exc)

    def end(self) -> None:
        span, self._span = self._span, None
        if span is not None:
            span.end()


def begin_request_trace(
    scope: Scope,
    *,
    method: str,
    path: str,
    headers,
    create_span: bool = True,
) -> RequestTrace:
    """Resolve the request's trace, starting a SERVER span when needed.

    ``headers`` is a case-insensitive mapping of the request headers.
    """
    lowered = {str(k).lower(): v for k, v in headers.items()}
    inbound = parse_traceparent(lowered.get(TRACEPARENT_HEADER))

    if active_trace_context()[0] is not None:
        return RequestTrace(inbound.trace_id if inbound else resolve_trace_id(None, None))

    span = None
    if create_span:
        span = start_server_span(method, path, lowered)
    if span is not None and active_trace_context()[0] is not None:
        return RequestTrace(resolve_trace_id(None, None), span)

    trace_id = resolve_trace_id(
        lowered.get(TRACEPARENT_HEADER), lowered.get(LEGACY_TRACE_HEADER.lower())
    )
    if inbound is not None:
        scope.set_trace_context(
            trace_id,
            sampled=inbound.sampled,
            trace_state=lowered.get(TRACESTATE_HEADER) or None,
        )
    else:
        scope.set_trace_context(trace_id)
    return RequestTrace(trace_id, span)
