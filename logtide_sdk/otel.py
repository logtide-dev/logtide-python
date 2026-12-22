"""OpenTelemetry tracing preset for LogTide.

One call configures the official OpenTelemetry SDK to export spans to a
LogTide instance, and wires the active span's trace context into every log
entry captured by this SDK:

    from logtide_sdk.otel import configure_tracing

    provider = configure_tracing(
        dsn="https://lp_key@logs.example.com",
        service="checkout",
        environment="production",
    )

With the preset configured the Flask, Django and Starlette/FastAPI middleware
reuse the active OpenTelemetry server span (from the official instrumentors)
or create the SERVER span themselves, so logs and spans share one trace.

Requires the ``otel`` extra: ``pip install logtide-sdk[otel]``.
"""

from __future__ import annotations

try:
    from opentelemetry import context as _otel_context
    from opentelemetry import propagate as _otel_propagate
    from opentelemetry import trace as _otel_trace
    from opentelemetry.baggage.propagation import W3CBaggagePropagator
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.propagators.composite import CompositePropagator
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.sdk.trace.sampling import (
        Decision,
        ParentBased,
        Sampler,
        SamplingResult,
    )
    from opentelemetry.trace import SpanKind, Status, StatusCode, TraceState
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
except ImportError as _err:  # pragma: no cover
    raise ImportError(
        "OpenTelemetry is required for logtide_sdk.otel. "
        "Install it with: pip install logtide-sdk[otel]"
    ) from _err

import atexit
import math
from typing import Any

from logtide_sdk._version import SDK_NAME, VERSION
from logtide_sdk.dsn import parse_dsn
from logtide_sdk.tracecontext import (
    close_open_spans,
    register_active_context_provider,
    register_server_span_starter,
    register_tracer,
)

__all__ = ["LogTideSampler", "configure_tracing"]

_TWO_56 = 1 << 56
_R_MASK = _TWO_56 - 1


def _active_span_context() -> tuple[str, str, bool, str | None] | tuple[None, None, bool, None]:
    ctx = _otel_trace.get_current_span().get_span_context()
    if not ctx.is_valid:
        return None, None, True, None
    tracestate = ctx.trace_state.to_header() if ctx.trace_state else None
    return (
        format(ctx.trace_id, "032x"),
        format(ctx.span_id, "016x"),
        bool(ctx.trace_flags.sampled),
        tracestate or None,
    )


def _threshold(rate: float) -> int:
    """T = ceil((1 - rate) * 2^56)."""
    return math.ceil((1.0 - rate) * _TWO_56)


class _RootSampler(Sampler):
    """Decides by trace id: keep when the last 56 bits are >= the threshold.

    A kept root with 0 < rate < 1 carries ``ot=th:<T>`` in its tracestate so
    LogTide can scale counts by the sampling weight.
    """

    def __init__(self, rate: float) -> None:
        self._rate = rate
        self._th: str | None = None
        if rate >= 1.0:
            self._t = 0
        elif rate <= 0.0:
            self._t = _TWO_56
        else:
            self._t = _threshold(rate)
            self._th = format(self._t, "014x").rstrip("0")

    def should_sample(
        self,
        parent_context,
        trace_id,
        name,
        kind=None,
        attributes=None,
        links=None,
        trace_state=None,
    ) -> SamplingResult:
        if self._rate <= 0.0 or (trace_id & _R_MASK) < self._t:
            return SamplingResult(Decision.DROP, None, trace_state)
        if self._th is not None:
            trace_state = (trace_state or TraceState()).add("ot", f"th:{self._th}")
        return SamplingResult(Decision.RECORD_AND_SAMPLE, attributes, trace_state)

    def get_description(self) -> str:
        return f"LogTideRootSampler{{{self._rate}}}"


class LogTideSampler(ParentBased):
    """Parent-based sampler: ``rate`` applies only to roots.

    Children and requests with an inbound ``traceparent`` follow the parent
    (an inbound flag of 00 means not exported) and keep its tracestate.
    """

    def __init__(self, rate: float = 1.0) -> None:
        super().__init__(root=_RootSampler(rate))


class _ServerSpan:
    """The SERVER span of one inbound request, active until ``end()``."""

    def __init__(self, tracer, method: str, path: str, headers) -> None:
        self._method = (method or "").upper()
        self._error: str | None = None
        self._code: int | None = None
        self._ended = False
        carrier = {str(k).lower(): v for k, v in dict(headers).items()}
        parent = _otel_propagate.extract(carrier, context=_otel_context.Context())
        self._span = tracer.start_span(
            self._method,
            context=parent,
            kind=SpanKind.SERVER,
            attributes={"http.method": self._method, "http.target": path},
        )
        self._token = _otel_context.attach(_otel_trace.set_span_in_context(self._span, parent))

    def set_route(self, route: str | None) -> None:
        if not route:
            return
        try:
            self._span.update_name(f"{self._method} {route}")
            self._span.set_attribute("http.route", route)
        except Exception:
            pass

    def set_status_code(self, code: int) -> None:
        try:
            self._code = int(code)
            self._span.set_attribute("http.status_code", self._code)
        except Exception:
            pass

    def record_exception(self, exc: BaseException) -> None:
        try:
            self._span.record_exception(exc)
            self._error = str(exc) or type(exc).__name__
        except Exception:
            pass

    def end(self) -> None:
        if self._ended:
            return
        self._ended = True
        try:
            _otel_context.detach(self._token)
        except Exception:
            pass
        try:
            # The answer decides: an exception turned into a 4xx (a Http404) is
            # no server error, one that escaped without a response is.
            if self._code is None:
                failed = self._error is not None
            else:
                failed = self._code >= 500
            if failed:
                message = self._error or f"HTTP {self._code}"
                self._span.set_status(Status(StatusCode.ERROR, message))
        except Exception:
            pass
        try:
            self._span.end()
        except Exception:
            pass


def _close_open_spans_first(provider: TracerProvider) -> None:
    """Export the spans still open when the provider or the process shuts down."""
    shutdown = provider.shutdown

    def close_and_shut_down() -> None:
        close_open_spans()
        shutdown()

    patched: Any = provider
    patched.shutdown = close_and_shut_down
    # registered after the provider's own exit hook, so it runs before it
    atexit.register(close_open_spans)


def configure_tracing(
    *,
    api_url: str | None = None,
    api_key: str | None = None,
    dsn: str | None = None,
    service: str,
    environment: str | None = None,
    release: str | None = None,
    traces_sample_rate: float = 1.0,
    set_global: bool = True,
) -> TracerProvider:
    """Configure OpenTelemetry tracing exporting to LogTide.

    Builds a ``TracerProvider`` with the LogTide resource identity, a
    parent-based sampler, and a batching OTLP/HTTP exporter pointed at
    ``{api_url}/v1/otlp/traces`` with the ``X-API-Key`` header. Also registers
    the active-span lookup so log entries captured inside a span carry its
    ``trace_id``/``span_id``.

    Returns the provider (call ``provider.shutdown()`` on exit; when
    ``set_global`` is True it is also installed as the global provider).
    """
    if dsn:
        parts = parse_dsn(dsn)
        api_url = api_url or parts.api_url
        api_key = api_key or parts.api_key
    if not api_url or not api_key:
        raise ValueError("Either dsn or api_url + api_key must be provided")
    if not 0.0 <= traces_sample_rate <= 1.0:
        raise ValueError("traces_sample_rate must be between 0.0 and 1.0")

    attributes: dict[str, str] = {"service.name": service}
    if environment is not None:
        attributes["deployment.environment"] = environment
    if release is not None:
        attributes["service.version"] = release

    exporter = OTLPSpanExporter(
        endpoint=f"{api_url.rstrip('/')}/v1/otlp/traces",
        headers={"X-API-Key": api_key},
    )

    provider = TracerProvider(
        resource=Resource.create(attributes),
        sampler=LogTideSampler(traces_sample_rate),
    )
    provider.add_span_processor(BatchSpanProcessor(exporter))
    _close_open_spans_first(provider)

    tracer = provider.get_tracer(SDK_NAME, VERSION)
    register_active_context_provider(_active_span_context)
    register_tracer(tracer)
    register_server_span_starter(
        lambda method, path, headers: _ServerSpan(tracer, method, path, headers)
    )

    if set_global:
        try:
            _otel_trace.set_tracer_provider(provider)
        except Exception:  # already set: callers use the returned provider
            pass
        try:
            _otel_propagate.set_global_textmap(
                CompositePropagator([TraceContextTextMapPropagator(), W3CBaggagePropagator()])
            )
        except Exception:
            pass

    return provider
