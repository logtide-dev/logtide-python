"""Middleware + OpenTelemetry preset: one trace for logs and spans."""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

pytest.importorskip("opentelemetry.sdk.trace")

from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode

from logtide_sdk import ClientOptions, LogTideClient, tracecontext
from logtide_sdk.otel import configure_tracing

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_SPAN = "00f067aa0ba902b7"
SAMPLED = f"00-{TRACE_ID}-{PARENT_SPAN}-01"
UNSAMPLED = f"00-{TRACE_ID}-{PARENT_SPAN}-00"
ZERO = "00-00000000000000000000000000000000-0000000000000000-01"


class _Sink(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps({}).encode())

    def log_message(self, *args):
        pass


@pytest.fixture
def otel_provider():
    server = HTTPServer(("127.0.0.1", 0), _Sink)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    provider = configure_tracing(
        api_url=f"http://127.0.0.1:{server.server_port}",
        api_key="lp_k",
        service="svc",
        set_global=False,
    )
    exporter = InMemorySpanExporter()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    yield provider, exporter
    provider.shutdown()
    server.shutdown()
    tracecontext.register_active_context_provider(None)
    tracecontext.register_server_span_starter(None)


@pytest.fixture
def otel(otel_provider):
    return otel_provider[1]


@pytest.fixture
def client():
    c = LogTideClient(ClientOptions(api_url="http://localhost:8080", api_key="k", batch_size=1000))
    yield c
    c._closed = True


def entries(client):
    return list(client._buffer)


def hexid(value, width):
    return format(value, f"0{width}x")


def assert_logs_match_span(client, span):
    logged = entries(client)
    assert logged, "middleware logged nothing"
    for entry in logged:
        assert entry.trace_id == hexid(span.context.trace_id, 32)
        assert entry.span_id == hexid(span.context.span_id, 16)


# ------------------------------------------------------------------ Flask


@pytest.fixture
def flask_app(client):
    flask = pytest.importorskip("flask")
    from logtide_sdk.middleware.flask import LogTideFlaskMiddleware

    app = flask.Flask(__name__)
    api = flask.Blueprint("api", __name__, url_prefix="/api")

    @api.route("/users/<int:uid>")
    def user(uid):
        return "ok"

    @app.route("/boom")
    def boom():
        raise RuntimeError("kaput")

    app.register_blueprint(api)
    LogTideFlaskMiddleware(app, client=client, service_name="flask-test")
    return app


def test_flask_root_span_matches_logs(flask_app, client, otel):
    flask_app.test_client().get("/api/users/7")
    [span] = otel.get_finished_spans()
    assert span.name == "GET /api/users/<int:uid>"
    assert span.kind == SpanKind.SERVER
    assert span.parent is None
    assert span.attributes["http.route"] == "/api/users/<int:uid>"
    assert span.attributes["http.status_code"] == 200
    assert span.instrumentation_scope.name == "logtide-python"
    assert_logs_match_span(client, span)


def test_flask_unknown_route_is_method_only(flask_app, client, otel):
    flask_app.test_client().get("/nope/123")
    [span] = otel.get_finished_spans()
    assert span.name == "GET"
    assert span.attributes["http.target"] == "/nope/123"


def test_flask_inbound_traceparent_is_parent(flask_app, client, otel):
    flask_app.test_client().get("/api/users/7", headers={"traceparent": SAMPLED})
    [span] = otel.get_finished_spans()
    assert hexid(span.context.trace_id, 32) == TRACE_ID
    assert hexid(span.parent.span_id, 16) == PARENT_SPAN
    assert_logs_match_span(client, span)


def test_flask_unsampled_inbound_exports_nothing_but_logs_flow(flask_app, client, otel):
    flask_app.test_client().get("/api/users/7", headers={"traceparent": UNSAMPLED})
    assert otel.get_finished_spans() == ()
    logged = entries(client)
    assert logged
    for entry in logged:
        assert entry.trace_id == TRACE_ID
        assert entry.span_id and entry.span_id != PARENT_SPAN


def test_flask_zero_traceparent_is_ignored(flask_app, client, otel):
    flask_app.test_client().get("/api/users/7", headers={"traceparent": ZERO})
    [span] = otel.get_finished_spans()
    assert span.parent is None
    assert hexid(span.context.trace_id, 32) != "0" * 32


def test_flask_exception_is_recorded_on_span(flask_app, client, otel):
    flask_app.test_client().get("/boom")
    [span] = otel.get_finished_spans()
    assert span.status.status_code == StatusCode.ERROR
    assert span.status.description == "kaput"
    [event] = [e for e in span.events if e.name == "exception"]
    assert event.attributes["exception.type"] == "RuntimeError"
    assert event.attributes["exception.message"] == "kaput"
    assert "Traceback" in event.attributes["exception.stacktrace"]


def test_flask_404_is_not_an_exception(flask_app, client, otel):
    flask_app.test_client().get("/nope")
    [span] = otel.get_finished_spans()
    assert not [e for e in span.events if e.name == "exception"]
    assert span.status.status_code == StatusCode.UNSET


def test_flask_uses_instrumentor_span_without_a_second_one(client, otel, otel_provider):
    flask = pytest.importorskip("flask")
    inst = pytest.importorskip("opentelemetry.instrumentation.flask")
    from logtide_sdk.middleware.flask import LogTideFlaskMiddleware

    app = flask.Flask(__name__)

    @app.route("/hello")
    def hello():
        return "ok"

    inst.FlaskInstrumentor().instrument_app(app, tracer_provider=otel_provider[0])
    LogTideFlaskMiddleware(app, client=client, service_name="f")
    app.test_client().get("/hello")
    spans = otel.get_finished_spans()
    assert len(spans) == 1
    assert_logs_match_span(client, spans[0])


def test_flask_instrumentor_registered_after_the_middleware(client, otel, otel_provider):
    flask = pytest.importorskip("flask")
    inst = pytest.importorskip("opentelemetry.instrumentation.flask")
    from logtide_sdk.middleware.flask import LogTideFlaskMiddleware

    app = flask.Flask(__name__)

    @app.route("/hello")
    def hello():
        return "ok"

    LogTideFlaskMiddleware(app, client=client, service_name="f")
    inst.FlaskInstrumentor().instrument_app(app, tracer_provider=otel_provider[0])
    app.test_client().get("/hello")
    assert len(otel.get_finished_spans()) == 1


# ------------------------------------------------------------------ Starlette


@pytest.fixture
def starlette_app(client):
    pytest.importorskip("starlette")
    from starlette.applications import Starlette
    from starlette.responses import PlainTextResponse
    from starlette.routing import Mount, Route

    from logtide_sdk.middleware.starlette import LogTideStarletteMiddleware

    async def user(request):
        return PlainTextResponse("ok")

    async def boom(request):
        raise RuntimeError("kaput")

    app = Starlette(
        routes=[
            Mount("/api", routes=[Route("/users/{uid:int}", user)]),
            Route("/boom", boom),
        ]
    )
    app.add_middleware(LogTideStarletteMiddleware, client=client, service_name="st")
    return app


def test_starlette_root_span_matches_logs(starlette_app, client, otel):
    from starlette.testclient import TestClient

    TestClient(starlette_app).get("/api/users/7")
    [span] = otel.get_finished_spans()
    assert span.name == "GET /api/users/{uid:int}"
    assert span.kind == SpanKind.SERVER
    assert span.parent is None
    assert_logs_match_span(client, span)


def test_starlette_inbound_traceparent_and_unknown_route(starlette_app, client, otel):
    from starlette.testclient import TestClient

    TestClient(starlette_app).get("/nope/1", headers={"traceparent": SAMPLED})
    [span] = otel.get_finished_spans()
    assert span.name == "GET"
    assert hexid(span.parent.span_id, 16) == PARENT_SPAN
    assert_logs_match_span(client, span)


def test_starlette_exception_recorded(starlette_app, client, otel):
    from starlette.testclient import TestClient

    with pytest.raises(RuntimeError):
        TestClient(starlette_app).get("/boom")
    [span] = otel.get_finished_spans()
    assert span.status.status_code == StatusCode.ERROR
    assert [e for e in span.events if e.name == "exception"]


def test_starlette_span_ends_on_cancellation(client, otel):
    import asyncio

    pytest.importorskip("starlette")
    from starlette.applications import Starlette
    from starlette.responses import PlainTextResponse
    from starlette.routing import Route

    from logtide_sdk.middleware.starlette import LogTideStarletteMiddleware

    async def slow(request):
        await asyncio.sleep(30)
        return PlainTextResponse("late")

    app = Starlette(routes=[Route("/slow", slow)])
    app.add_middleware(LogTideStarletteMiddleware, client=client, service_name="st")

    async def run():
        sent = []

        async def receive():
            await asyncio.sleep(30)

        async def send(message):
            sent.append(message)

        scope = {
            "type": "http",
            "method": "GET",
            "path": "/slow",
            "raw_path": b"/slow",
            "query_string": b"",
            "headers": [],
            "server": ("t", 80),
            "client": ("c", 1),
            "scheme": "http",
            "http_version": "1.1",
            "root_path": "",
        }
        task = asyncio.create_task(app(scope, receive, send))
        await asyncio.sleep(0.3)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run())
    [span] = otel.get_finished_spans()
    assert span.name == "GET /slow"


def test_starlette_with_official_asgi_instrumentor(client, otel, otel_provider):
    pytest.importorskip("opentelemetry.instrumentation.fastapi")
    fastapi = pytest.importorskip("fastapi")
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from starlette.testclient import TestClient

    from logtide_sdk.middleware.starlette import LogTideStarletteMiddleware

    app = fastapi.FastAPI()

    @app.get("/hello")
    def hello():
        return "ok"

    app.add_middleware(LogTideStarletteMiddleware, client=client, service_name="st")
    FastAPIInstrumentor.instrument_app(app, tracer_provider=otel_provider[0])
    TestClient(app).get("/hello")
    spans = [s for s in otel.get_finished_spans() if s.kind == SpanKind.SERVER]
    assert len(spans) == 1
    assert_logs_match_span(client, spans[0])


# ------------------------------------------------------------------ Django


def _user(request, uid):
    from django.http import HttpResponse

    return HttpResponse("ok")


def _boom(request):
    raise RuntimeError("kaput")


def _missing(request):
    from django.http import Http404

    raise Http404("no such user")


def _urlpatterns():
    from django.urls import include, path

    api = [path("users/<int:uid>/", _user)]
    return [path("api/", include(api)), path("boom/", _boom), path("missing/", _missing)]


def __getattr__(name):
    if name == "urlpatterns":
        return _urlpatterns()
    raise AttributeError(name)


@pytest.fixture
def django_client(client):
    django = pytest.importorskip("django")
    from django.conf import settings

    if not settings.configured:
        settings.configure(
            DEBUG=False,
            SECRET_KEY="x",
            ALLOWED_HOSTS=["*"],
            ROOT_URLCONF=__name__,
            MIDDLEWARE=["logtide_sdk.middleware.django.LogTideDjangoMiddleware"],
            LOGTIDE_CLIENT=client,
            LOGTIDE_SERVICE_NAME="dj",
        )
        django.setup()
    settings.LOGTIDE_CLIENT = client
    from django.test import Client

    return Client(raise_request_exception=False)


def test_django_root_span_matches_logs(django_client, client, otel):
    django_client.get("/api/users/7/")
    [span] = otel.get_finished_spans()
    assert span.name == "GET /api/users/<int:uid>/"
    assert span.kind == SpanKind.SERVER
    assert span.parent is None
    assert_logs_match_span(client, span)


def test_django_inbound_traceparent(django_client, client, otel):
    django_client.get("/api/users/7/", headers={"traceparent": SAMPLED})
    [span] = otel.get_finished_spans()
    assert hexid(span.parent.span_id, 16) == PARENT_SPAN


def test_django_exception_recorded(django_client, client, otel):
    django_client.get("/boom/")
    [span] = otel.get_finished_spans()
    assert span.status.status_code == StatusCode.ERROR
    assert [e for e in span.events if e.name == "exception"]
    assert span.attributes["http.status_code"] == 500


def test_django_http404_is_not_a_span_error(django_client, client, otel):
    django_client.get("/missing/")
    [span] = otel.get_finished_spans()
    assert span.attributes["http.status_code"] == 404
    assert span.status.status_code != StatusCode.ERROR
    assert [e for e in span.events if e.name == "exception"]
