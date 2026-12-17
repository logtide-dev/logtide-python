"""Root sampling rule and outbound traceparent with the OpenTelemetry preset."""

import math

import pytest

pytest.importorskip("opentelemetry.sdk.trace")

from opentelemetry import trace as otel_trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanContext, TraceFlags, TraceState, set_span_in_context

from logtide_sdk import tracecontext
from logtide_sdk.otel import LogTideSampler, configure_tracing
from logtide_sdk.tracecontext import inject_traceparent

TWO56 = 1 << 56


def make_provider(rate):
    exporter = InMemorySpanExporter()
    provider = TracerProvider(sampler=LogTideSampler(rate))
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider, exporter


def threshold_hex(rate):
    t = math.ceil((1 - rate) * TWO56)
    return format(t, "014x").rstrip("0")


def trace_id_with_r(r):
    return (0xAB << 64) | r


def test_rate_one_keeps_all_without_tracestate():
    provider, exporter = make_provider(1.0)
    tracer = provider.get_tracer("t")
    with tracer.start_as_current_span("a"):
        pass
    [span] = exporter.get_finished_spans()
    assert span.context.trace_state.get("ot") is None


def test_rate_zero_drops_all():
    provider, exporter = make_provider(0.0)
    tracer = provider.get_tracer("t")
    for _ in range(20):
        with tracer.start_as_current_span("a"):
            pass
    assert exporter.get_finished_spans() == ()


def test_root_decision_by_trace_id_threshold():
    rate = 0.25
    t = math.ceil((1 - rate) * TWO56)
    sampler = LogTideSampler(rate)
    keep = sampler.should_sample(None, trace_id_with_r(t), "x")
    drop = sampler.should_sample(None, trace_id_with_r(t - 1), "x")
    assert keep.decision.is_sampled()
    assert not drop.decision.is_sampled()


def test_sampled_root_carries_ot_th_tracestate():
    provider, exporter = make_provider(0.5)
    tracer = provider.get_tracer("t")
    kept = 0
    for _ in range(60):
        with tracer.start_as_current_span("a"):
            pass
    for span in exporter.get_finished_spans():
        kept += 1
        assert span.context.trace_state.get("ot") == f"th:{threshold_hex(0.5)}"
    assert 0 < kept < 60


def test_children_keep_parent_decision_and_tracestate():
    provider, exporter = make_provider(0.5)
    tracer = provider.get_tracer("t")
    for _ in range(40):
        with tracer.start_as_current_span("root"), tracer.start_as_current_span("child"):
            pass
    spans = exporter.get_finished_spans()
    roots = [s for s in spans if s.name == "root"]
    children = [s for s in spans if s.name == "child"]
    assert len(roots) == len(children) > 0
    for s in spans:
        assert s.context.trace_state.get("ot") == "th:8"


def test_inbound_parent_overrides_rate_and_tracestate_is_kept():
    provider, exporter = make_provider(0.0)
    tracer = provider.get_tracer("t")
    parent = SpanContext(
        trace_id=0x4BF92F3577B34DA6A3CE929D0E0E4736,
        span_id=0x00F067AA0BA902B7,
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
        trace_state=TraceState([("vendor", "x")]),
    )
    with tracer.start_as_current_span(
        "in", context=set_span_in_context(otel_trace.NonRecordingSpan(parent))
    ):
        pass
    [span] = exporter.get_finished_spans()
    assert span.context.trace_state.get("vendor") == "x"
    assert span.parent.span_id == 0x00F067AA0BA902B7


def test_unsampled_inbound_parent_is_not_exported():
    provider, exporter = make_provider(1.0)
    tracer = provider.get_tracer("t")
    parent = SpanContext(
        trace_id=0x4BF92F3577B34DA6A3CE929D0E0E4736,
        span_id=0x00F067AA0BA902B7,
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.DEFAULT),
    )
    with tracer.start_as_current_span(
        "in", context=set_span_in_context(otel_trace.NonRecordingSpan(parent))
    ):
        pass
    assert exporter.get_finished_spans() == ()


@pytest.fixture
def clean_provider():
    yield
    tracecontext.register_active_context_provider(None)
    tracecontext.register_server_span_starter(None)


def test_inject_traceparent_sends_true_sampled_flag_and_tracestate(clean_provider):
    configure_tracing(api_url="http://127.0.0.1:1", api_key="k", service="s", set_global=False)
    provider, _ = make_provider(1.0)
    tracer = provider.get_tracer("t")
    parent = SpanContext(
        trace_id=0x4BF92F3577B34DA6A3CE929D0E0E4736,
        span_id=0x00F067AA0BA902B7,
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.DEFAULT),
        trace_state=TraceState([("vendor", "x")]),
    )
    with tracer.start_as_current_span(
        "in", context=set_span_in_context(otel_trace.NonRecordingSpan(parent))
    ) as span:
        headers = {}
        inject_traceparent(headers)
        assert headers["traceparent"].endswith("-00")
        assert headers["traceparent"].split("-")[2] == format(
            span.get_span_context().span_id, "016x"
        )
        assert headers["tracestate"] == "vendor=x"

    with tracer.start_as_current_span("root"):
        headers = {}
        inject_traceparent(headers)
        assert headers["traceparent"].endswith("-01")


def test_inject_traceparent_keeps_existing_headers():
    headers = {"traceparent": "x", "tracestate": "y=1"}
    inject_traceparent(headers)
    assert headers == {"traceparent": "x", "tracestate": "y=1"}
