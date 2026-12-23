"""Transport contract: outages, refusals, limits, shutdown and processes (T01 to T16)."""

from __future__ import annotations

import asyncio
import gzip
import json
import logging
import os
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from logtide_sdk import ClientOptions, LogTideClient, LogTideHandler
from logtide_sdk._queue import Limits, Queue
from logtide_sdk.circuit_breaker import CircuitBreaker


class Server:
    """``mode``: ok, down (503), hang, or a status code. ``rule`` overrides per request."""

    def __init__(self, port: int = 0) -> None:
        self.mode: Any = "ok"
        self.rule: Any = None
        self.headers: dict[str, str] = {}
        self.accepted: list[str] = []
        self.sizes: list[int] = []  # entries of each request
        self.bytes: list[int] = []
        self.spans: list[str] = []
        self.requests = 0
        self.compressed_logs = 0
        self.compressed_spans = 0
        self.busy = 0
        self.most_busy = 0
        self.release = threading.Event()
        lock = threading.Lock()
        server = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            # or each answer waits 40 ms on Linux for the client's delayed ACK
            disable_nagle_algorithm = True

            def log_message(self, format: str, *args: Any) -> None:
                pass

            def do_POST(self) -> None:
                raw = self.rfile.read(int(self.headers.get("content-length", 0)))
                if self.headers.get("content-encoding") == "gzip":
                    if not self.path.startswith("/v1/otlp"):
                        # the log route of LogTide does not inflate: all is refused
                        server.compressed_logs += 1
                        self.send_response(400)
                        self.send_header("content-length", "0")
                        self.end_headers()
                        return
                    server.compressed_spans += 1
                    raw = gzip.decompress(raw)
                with lock:
                    server.requests += 1
                    server.busy += 1
                    server.most_busy = max(server.most_busy, server.busy)
                try:
                    server.answer(self, raw)
                except (BrokenPipeError, ConnectionError):
                    pass
                finally:
                    with lock:
                        server.busy -= 1

        self.http = ThreadingHTTPServer(("127.0.0.1", port), Handler)
        self.http.daemon_threads = True
        self.http.handle_error = lambda *a: None  # type: ignore[method-assign]
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.http.server_address[1]}"

    def answer(self, h: Any, raw: bytes) -> None:
        if h.path.startswith("/v1/otlp"):
            from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
                ExportTraceServiceRequest,
            )

            request = ExportTraceServiceRequest.FromString(raw)
            names = [s.name for r in request.resource_spans for c in r.scope_spans for s in c.spans]
        else:
            names = [e["message"] for e in json.loads(raw)["logs"]]
        self.sizes.append(len(names))
        self.bytes.append(len(raw))
        status = self.rule(names) if self.rule else None
        if status is None:
            status = {"ok": 200, "down": 503, "hang": 0}.get(self.mode, self.mode)
        if status == 0:
            self.release.wait(10)
            status = 503
        if status == 200:
            (self.spans if h.path.startswith("/v1/otlp") else self.accepted).extend(names)
        h.send_response(status)
        for key, value in self.headers.items():
            h.send_header(key, value)
        h.send_header("content-length", "2")
        h.end_headers()
        h.wfile.write(b"{}")

    def close(self) -> None:
        self.release.set()
        self.http.shutdown()
        self.http.server_close()


@pytest.fixture(autouse=True)
def fresh_warnings():
    from logtide_sdk import _queue

    _queue._warned_keys.clear()


@pytest.fixture
def server():
    fake = Server()
    yield fake
    fake.close()


@pytest.fixture
def make(server):
    made = []

    def build(**options: Any) -> LogTideClient:
        settings: dict[str, Any] = {
            "api_url": server.url,
            "api_key": "lp_k",
            "service": "svc",
            "retry_delay_ms": 20,
            "circuit_breaker_reset_ms": 200,
            "flush_interval": 50,
            "flush_timeout_ms": 3000,
        }
        settings.update(options)
        client = LogTideClient(ClientOptions(**settings))
        made.append(client)
        return client

    yield build
    server.mode, server.rule = "ok", None
    for client in made:
        client.close()


def names(count: int, start: int = 0) -> list[str]:
    return [f"m{i}" for i in range(start, start + count)]


def send(client: LogTideClient, messages: list[str], **metadata: Any) -> None:
    for message in messages:
        client.info(message, dict(metadata))


def until(condition: Any, timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.01)


def test_t01_outage_then_everything_in_order(server, make):
    client = make()
    server.mode = "down"
    send(client, names(3500))
    time.sleep(0.3)
    server.mode = "ok"
    until(lambda: len(server.accepted) == 3500)
    assert server.accepted == names(3500)
    assert max(server.sizes) <= 1000
    assert server.most_busy == 1
    assert client.get_metrics().logs_dropped == 0


def test_t01_batch_size_over_1000_is_capped(server, make):
    client = make(batch_size=5000, flush_interval=0)
    send(client, names(2500))
    assert client.flush() is True
    assert max(server.sizes) <= 1000
    assert server.accepted == names(2500)


def test_capture_never_waits_for_the_server(server, make):
    client = make(batch_size=10)
    server.mode = "hang"
    started = time.monotonic()
    send(client, names(100))
    assert time.monotonic() - started < 0.5


def test_t02_bodies_stay_under_the_byte_limit(server, make):
    client = make(max_batch_bytes=20_000, batch_size=1000, flush_interval=0)
    send(client, names(60), text="word " * 300)
    client.flush()
    assert len(server.accepted) == 60
    assert max(server.bytes) <= 20_000


def test_a_log_body_over_1_mib_is_sent_as_it_is(server, make):
    client = make(batch_size=1000, flush_interval=0)
    send(client, names(300), a="word " * 900, b="word " * 900)
    assert client.flush() is True
    assert server.compressed_logs == 0
    assert server.accepted == names(300)
    assert max(server.bytes) > 1024 * 1024


def test_a_batch_of_many_mb_goes_in_several_requests(server, make):
    client = make(batch_size=1000, flush_interval=0, max_buffer_bytes=32 * 1024 * 1024)
    send(client, names(900), **{key: "word " * 1800 for key in "ab"})  # about 16 MB
    assert client.flush(timeout=30) is True
    assert server.accepted == names(900)
    assert len(server.bytes) >= 4
    assert max(server.bytes) <= 5 * 1024 * 1024
    assert server.compressed_logs == 0


@pytest.mark.asyncio
async def test_async_log_bodies_are_not_compressed(server):
    client = async_client(server, batch_size=1000, flush_interval=0)
    for name in names(300):
        await client.info(name, {"a": "word " * 900, "b": "word " * 900})
    assert await client.flush() is True
    assert server.compressed_logs == 0
    assert server.accepted == names(300)
    await client.close()


def test_large_span_bodies_may_be_compressed(server, tracing):
    tracer = tracing.get_tracer("t")
    for name in names(300):
        tracer.start_span(name, attributes={"text": "word " * 3000}).end()
    assert tracing.force_flush(10_000) is True
    assert server.spans == names(300)
    assert server.compressed_spans >= 1


def test_t03_open_breaker_drops_nothing(server, make):
    client = make(circuit_breaker_threshold=2)
    server.mode = "down"
    send(client, names(500))
    until(lambda: client.get_metrics().circuit_breaker_trips >= 1)
    assert client.get_metrics().logs_dropped == 0
    server.mode = "ok"
    until(lambda: len(server.accepted) == 500)
    assert server.accepted == names(500)


@pytest.mark.parametrize("limit", ["entries", "bytes"])
def test_t04_full_buffer_drops_the_oldest(server, make, limit):
    server.mode = "down"
    options: dict[str, Any] = {"flush_interval": 0, "batch_size": 1000}
    if limit == "entries":
        options["max_buffer_size"] = 100
    else:
        probe = make(flush_interval=0, batch_size=1000)
        send(probe, names(1, 100))
        size = probe._sender.queue.bytes
        probe._sender.queue.clear()
        options["max_buffer_bytes"] = size * 100
    client = make(**options)
    send(client, names(100, 100))
    send(client, names(50, 200))
    assert client.get_metrics().logs_dropped == 50
    server.mode = "ok"
    assert client.flush() is True
    assert server.accepted == names(100, 150)


@pytest.mark.parametrize("status", [400, 413])
def test_t05_one_refused_entry_costs_only_itself(server, make, status):
    server.rule = lambda sent: status if "m537" in sent else None
    client = make(batch_size=1000, flush_interval=0)
    send(client, names(1000))
    client.flush()
    assert server.accepted == [n for n in names(1000) if n != "m537"]
    assert server.requests < 30
    assert client.get_metrics().logs_dropped == 1


def test_t06_everything_refused_is_bounded(server, make):
    server.mode = 400
    client = make(batch_size=1000, flush_interval=0)
    send(client, names(1000))
    client.flush()
    assert server.requests < 150
    assert client.get_metrics().logs_dropped == 1000
    assert client.get_metrics().circuit_breaker_trips == 0


@pytest.mark.parametrize("status", [401, 403, 404])
def test_t07_permanent_refusal_is_one_request(server, make, status):
    server.mode = status
    client = make(flush_interval=0)
    send(client, names(10))
    assert client.flush() is False
    assert server.requests == 1
    assert client.get_metrics().logs_dropped == 10


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def queue(clock: Clock, **limits: Any) -> Queue:
    breaker = CircuitBreaker(5, 10_000, clock=clock)
    return Queue(Limits(**limits), breaker, clock=clock)


def taken(q: Queue) -> Any:
    batch = q.take()
    assert batch is not None
    return batch


def test_t08_retry_after_is_obeyed():
    clock = Clock()
    q = queue(clock)
    q.add("a", b"a")
    q.failure(taken(q), "retry", retry_after=40)
    clock.now += 39.9
    assert q.take() is None
    clock.now += 0.2
    assert q.take() is not None


def test_retry_after_is_capped_and_pauses_grow_to_ten_seconds():
    clock = Clock()
    q = queue(clock)
    q.add("a", b"a")
    q.failure(taken(q), "retry", retry_after=10_000)
    assert q.delay() == pytest.approx(300)
    for expected in (2, 4, 8, 10, 10):
        clock.now += 301
        q.failure(taken(q), "retry")
        assert expected * 0.8 <= q.delay() <= max(expected, 10)


def test_retry_after_header_as_a_date(server, make):
    from email.utils import formatdate

    server.mode, server.headers = 429, {"Retry-After": formatdate(time.time() + 30, usegmt=True)}
    client = make(flush_interval=0)
    send(client, names(1))
    assert client.flush(timeout=1) is False
    assert 20 < client._sender.queue.delay() <= 31


def test_t09_503_retries_the_same_batch(server, make):
    seen: list[list[str]] = []
    server.rule = lambda sent: seen.append(sent) or (503 if len(seen) < 3 else 200)
    client = make(flush_interval=0)
    send(client, names(20))
    assert client.flush() is True
    assert seen == [names(20)] * 3
    metrics = client.get_metrics()
    assert (metrics.retries, metrics.errors, metrics.logs_sent) == (2, 2, 20)


def test_retries_are_bounded_per_batch():
    clock = Clock()
    q = queue(clock, max_retries=2)
    q.add("a", b"a")
    for _ in range(3):
        clock.now += 400
        q.failure(taken(q), "retry")
    assert q.take(forced=True) is None
    assert q.metrics.logs_dropped == 1


def test_t10_silent_server_is_abandoned_at_the_timeout(server, make):
    server.mode = "hang"
    client = make(request_timeout_ms=200, max_buffer_size=50, batch_size=10)
    send(client, names(10))
    until(lambda: client.get_metrics().errors >= 1)
    send(client, names(100, 10))
    assert len(client._buffer) <= 50
    server.mode = "ok"
    server.release.set()
    until(lambda: "m109" in server.accepted)


class Unreadable:
    def __repr__(self) -> str:
        raise RuntimeError("no")


def test_t11_one_bad_entry_costs_only_itself(server, make):
    client = make(flush_interval=0)
    cycle: dict[str, Any] = {}
    cycle["self"] = cycle
    client.info("cycle", cycle)
    client.info("unreadable", {"value": Unreadable()})
    client.info("nan", {"value": float("nan")})
    client.info("surrogate \ud800", {"value": "\udfff"})
    client.info("fine", {})
    assert client.flush() is True
    assert server.accepted == ["cycle", "unreadable", "nan", "surrogate ?", "fine"]


def test_capture_never_throws_on_an_entry_that_cannot_be_read(server, make, monkeypatch):
    client = make(flush_interval=0)

    def boom(*args: Any) -> str:
        raise RecursionError

    monkeypatch.setattr("logtide_sdk.client.serialise", boom)
    client.info("lost", {})
    assert client.get_metrics().logs_dropped == 1


@pytest.mark.parametrize("mode", ["down", "hang"])
def test_t12_flush_and_close_return_in_time_while_down(server, make, mode):
    server.mode = mode
    client = make(flush_timeout_ms=700, flush_interval=0)
    send(client, names(2500))
    for call in (client.flush, client.close):
        started = time.monotonic()
        call()
        assert time.monotonic() - started < 1.6
    assert client.get_metrics().logs_dropped == 2500


def test_t13_close_delivers_through_an_open_breaker(server, make):
    server.mode = "down"
    client = make(circuit_breaker_threshold=1, circuit_breaker_reset_ms=60_000)
    send(client, names(250))
    until(lambda: client.get_metrics().circuit_breaker_trips == 1)
    server.mode = "ok"
    client.close()
    assert server.accepted == names(250)
    assert client.get_metrics().logs_dropped == 0


@pytest.mark.parametrize("seconds", [20, 60])
@pytest.mark.parametrize("rate", [50, 100, 200])
def test_t14_outage_loses_nothing_with_default_settings(seconds, rate):
    clock = Clock()
    q = queue(clock)
    delivered: list[int] = []
    produced = 0
    step = 0.1
    for tick in range(int((seconds + 30) / step)):
        down = tick * step < seconds
        for _ in range(int(rate * step)):
            q.add(produced, b"x" * 300)
            produced += 1
        while (batch := q.take()) is not None:
            if down:
                q.failure(batch, "retry")
            else:
                delivered.extend(r.item for r in batch.records)
                q.success(batch)
        clock.now += step
    assert q.metrics.logs_dropped == 0
    assert delivered == list(range(len(delivered)))
    assert produced - len(delivered) == len(q)
    assert len(q) <= 100  # only what the next batch is still waiting for


def test_t16_capture_after_close_is_counted_and_not_sent(server, make):
    client = make()
    client.close()
    client.close()
    send(client, names(3))
    time.sleep(0.2)
    assert server.requests == 0
    assert client.get_metrics().logs_dropped == 3


def test_concurrent_capture_and_flush(server, make):
    client = make(batch_size=50, flush_interval=10)

    def produce(start: int) -> None:
        for name in names(500, start):
            client.info(name)
            if name.endswith("99"):
                client.flush()

    threads = [threading.Thread(target=produce, args=(i * 500,)) for i in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
        assert not thread.is_alive()
    client.flush()
    assert sorted(server.accepted) == sorted(names(2000))
    assert server.most_busy == 1


def test_url_that_already_ends_with_the_endpoint(server, make):
    client = make(api_url=server.url + "/api/v1/ingest/", flush_interval=0)
    send(client, names(1))
    assert client.flush() is True


def test_logging_handler_during_an_outage(server, make):
    client = make()
    handler = LogTideHandler(client=client, service="svc")
    logger = logging.getLogger("transport-test")
    logger.addHandler(handler)
    server.mode = "down"
    started = time.monotonic()
    for i in range(300):
        logger.warning("w%d", i)
    assert time.monotonic() - started < 1
    server.mode = "ok"
    until(lambda: len(server.accepted) == 300)
    logger.removeHandler(handler)


# ----------------------------------------------------------------- processes

SCRIPT = """
import sys
from logtide_sdk import ClientOptions, LogTideClient

def client(url):
    return LogTideClient(ClientOptions(api_url=url, api_key="k", service="s"))

def work(url, label, made=None):
    (made or client(url)).info(label)

if __name__ == "__main__":
    import multiprocessing, os
    mode, url = sys.argv[1], sys.argv[2]
    if mode == "script":
        work(url, "script")
    elif mode == "process":
        process = multiprocessing.get_context("spawn").Process(target=work, args=(url, "child"))
        process.start()
        process.join(30)
    else:  # fork after the parent has a client and its sender
        shared = client(url)
        shared.info("parent")
        shared.flush()
        shared.info("waiting")
        if os.fork() == 0:
            shared.info("forked")
            sys.exit(0)
        os.wait()
"""


@pytest.mark.parametrize(
    ("mode", "expected"),
    [
        ("script", ["script"]),
        ("process", ["child"]),
        pytest.param(
            "fork",
            ["forked", "parent", "waiting"],
            marks=pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork"),
        ),
    ],
)
def test_short_lived_processes_deliver_at_exit(server, tmp_path, mode, expected):
    script = tmp_path / "script.py"
    script.write_text(SCRIPT)
    result = subprocess.run(
        [sys.executable, str(script), mode, server.url],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        env={**os.environ, "PYTHONPATH": os.getcwd()},
    )
    assert result.returncode == 0, result.stderr
    assert sorted(server.accepted) == expected, result.stderr


# ----------------------------------------------------------------- async


def async_client(server, **options: Any):
    pytest.importorskip("aiohttp")
    from logtide_sdk import AsyncLogTideClient

    settings: dict[str, Any] = {
        "api_url": server.url,
        "api_key": "k",
        "service": "s",
        "retry_delay_ms": 20,
        "circuit_breaker_reset_ms": 200,
        "flush_interval": 50,
        "flush_timeout_ms": 3000,
    }
    settings.update(options)
    return AsyncLogTideClient(ClientOptions(**settings))


@pytest.mark.asyncio
async def test_async_outage_order_and_no_waiting(server):
    async with async_client(server) as client:
        server.mode = "hang"
        started = time.monotonic()
        for name in names(2500):
            await client.info(name)
        assert time.monotonic() - started < 1
        server.mode = "down"
        server.release.set()
        await asyncio.sleep(0.3)
        server.mode = "ok"
        for _ in range(500):
            if len(server.accepted) == 2500:
                break
            await asyncio.sleep(0.02)
    assert server.accepted == names(2500)
    assert max(server.sizes) <= 1000


@pytest.mark.asyncio
async def test_async_close_while_down_returns_in_time(server):
    server.mode = "down"
    client = async_client(server, flush_timeout_ms=700)
    for name in names(200):
        await client.info(name)
    started = time.monotonic()
    await client.close()
    assert time.monotonic() - started < 1.6
    assert client.get_metrics().logs_dropped == 200


def test_async_client_not_closed_delivers_at_exit(server, tmp_path):
    pytest.importorskip("aiohttp")
    script = tmp_path / "script.py"
    script.write_text(
        "import asyncio, sys\n"
        "from logtide_sdk import AsyncLogTideClient, ClientOptions\n"
        "async def main():\n"
        "    c = AsyncLogTideClient(ClientOptions(api_url=sys.argv[1], api_key='k', service='s'))\n"
        "    await c.info('unclosed')\n"
        "asyncio.run(main())\n"
    )
    subprocess.run(
        [sys.executable, str(script), server.url],
        timeout=60,
        check=True,
        env={**os.environ, "PYTHONPATH": os.getcwd()},
    )
    assert server.accepted == ["unclosed"]


# ----------------------------------------------------------------- spans (T15)


@pytest.fixture
def tracing(server):
    pytest.importorskip("opentelemetry.exporter.otlp.proto.http")
    from logtide_sdk import tracecontext
    from logtide_sdk.otel import configure_tracing

    provider = configure_tracing(api_url=server.url, api_key="k", service="s", set_global=False)
    yield provider
    server.mode, server.rule = "ok", None
    provider.shutdown()
    tracecontext.register_tracer(None)
    tracecontext.register_active_context_provider(None)
    tracecontext.register_server_span_starter(None)


def make_spans(provider, count: int) -> None:
    tracer = provider.get_tracer("t")
    for name in names(count):
        tracer.start_span(name).end()


def test_t15_spans_survive_an_outage_in_order(server, tracing):
    from logtide_sdk.otel import get_span_metrics

    server.mode = "down"
    make_spans(tracing, 3500)
    tracing.force_flush(300)
    server.mode = "ok"
    assert tracing.force_flush(10_000) is True
    assert server.spans == names(3500)
    assert max(server.sizes) <= 1000
    assert get_span_metrics().logs_sent == 3500
    assert get_span_metrics().logs_dropped == 0


def test_t15_one_refused_span_costs_only_itself(server, tracing):
    server.rule = lambda sent: 400 if "m37" in sent else None
    make_spans(tracing, 200)
    tracing.force_flush(10_000)
    assert server.spans == [n for n in names(200) if n != "m37"]


def test_t15_spans_refused_for_the_key_are_dropped_once(server, tracing):
    from logtide_sdk.otel import get_span_metrics

    server.mode = 401
    make_spans(tracing, 10)
    assert tracing.force_flush(3000) is False
    assert server.requests == 1
    assert get_span_metrics().logs_dropped == 10


@pytest.mark.asyncio
async def test_async_background_task_stops_when_cancelled(server):
    """The task must end when cancelled, or the event loop cannot close."""
    for _ in range(10):
        client = async_client(server, flush_interval=0, batch_size=1)
        await client.info("x")
        assert await client.flush() is True
        task = client._flush_task
        assert task is not None
        task.cancel()  # as the loop does with what is left when it ends
        done, _ = await asyncio.wait({task}, timeout=2)
        assert done, "the background task ignored its cancellation"
        await client.close()


def test_one_sender_thread_however_many_threads_log_first(server, make):
    client = make(flush_interval=0)
    barrier = threading.Barrier(16)

    def first() -> None:
        barrier.wait()
        client.info("x")

    before = {t for t in threading.enumerate() if t.name == "logtide-sender"}
    threads = [threading.Thread(target=first) for _ in range(16)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    after = {t for t in threading.enumerate() if t.name == "logtide-sender"}
    assert len(after - before) == 1


def test_backlog_goes_out_after_an_outage_without_a_timer(server, make):
    server.mode = "down"
    client = make(flush_interval=0, batch_size=100)
    send(client, names(150))
    time.sleep(0.2)
    server.mode = "ok"
    until(lambda: len(server.accepted) == 150)


@pytest.mark.asyncio
async def test_async_delivers_by_itself_without_a_timer(server):
    server.mode = "down"
    client = async_client(server, flush_interval=0, batch_size=100)
    for name in names(150):
        await client.info(name)
    await asyncio.sleep(0.2)
    server.mode = "ok"
    for _ in range(300):
        if len(server.accepted) == 150:
            break
        await asyncio.sleep(0.02)
    assert server.accepted == names(150)  # no flush, no close
    await client.close()


@pytest.mark.asyncio
async def test_async_idle_task_does_not_spin(server):
    client = async_client(server, flush_interval=0)
    await client.info("waits for a full batch")
    started = time.process_time()
    await asyncio.sleep(0.5)
    assert time.process_time() - started < 0.2
    assert server.requests == 0
    await client.close()


# ------------------------------------------- everything refused (T06, default batch)


def test_t06_default_batch_stops_splitting_after_two_refused_batches(server, make, caplog):
    server.mode = 400
    client = make(flush_interval=0)  # no timer: every batch is a full one
    assert client.options.batch_size == 100
    with caplog.at_level(logging.WARNING, logger="logtide_sdk"):
        send(client, names(1000))
        client.flush()
        # two batches split up to the cap (129 requests each), eight sent once
        assert server.requests < 300
        first = server.requests
        send(client, names(1000, 1000))
        client.flush()
        assert server.requests - first == 10
    assert client.get_metrics().logs_dropped == 2000
    assert client.get_metrics().circuit_breaker_trips == 0
    warnings = [r for r in caplog.records if "refused" in r.getMessage()]
    assert len(warnings) == 1, warnings


def test_t06_one_accepted_batch_allows_splitting_again(server, make):
    server.mode = 400
    client = make(batch_size=100, flush_interval=0)
    send(client, names(300))
    client.flush()
    server.mode = "ok"
    send(client, names(100, 300))
    client.flush()
    server.rule = lambda sent: 400 if "m437" in sent else None
    send(client, names(100, 400))
    client.flush()
    assert server.accepted == [n for n in names(200, 300) if n != "m437"]


def test_one_bad_entry_per_batch_never_stops_the_splitting(server, make):
    server.rule = lambda sent: 400 if any(int(n[1:]) % 100 == 37 for n in sent) else None
    client = make(batch_size=100, flush_interval=0)
    send(client, names(1000))
    client.flush()
    assert server.accepted == [n for n in names(1000) if int(n[1:]) % 100 != 37]
    assert client.get_metrics().logs_dropped == 10


# --------------------------------------------------------- warnings and timeouts


@pytest.mark.parametrize("status", [401, 403])
def test_one_warning_for_a_refused_key(server, make, caplog, status):
    server.mode = status
    client = make(flush_interval=0)
    with caplog.at_level(logging.WARNING, logger="logtide_sdk"):
        for name in names(3):
            client.info(name)
            client.flush()
    warnings = [r for r in caplog.records if str(status) in r.getMessage()]
    assert len(warnings) == 1, caplog.records
    assert "lp_k" not in warnings[0].getMessage()
    assert client.get_metrics().logs_dropped == 3


@pytest.mark.asyncio
async def test_async_one_warning_for_a_refused_key(server, caplog):
    server.mode = 401
    client = async_client(server, flush_interval=0)
    with caplog.at_level(logging.WARNING, logger="logtide_sdk"):
        for name in names(3):
            await client.info(name)
            await client.flush()
    assert len([r for r in caplog.records if "401" in r.getMessage()]) == 1
    await client.close()


class Trickle:
    """Answers one byte every 0.2 s: no single read ever times out."""

    def __init__(self) -> None:
        self.socket = socket.socket()
        self.socket.bind(("127.0.0.1", 0))
        self.socket.listen(64)
        self.url = f"http://127.0.0.1:{self.socket.getsockname()[1]}"
        self.open = True
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while self.open:
            try:
                connection, _ = self.socket.accept()
            except OSError:
                return
            threading.Thread(target=self._answer, args=(connection,), daemon=True).start()

    def _answer(self, connection: socket.socket) -> None:
        try:
            connection.recv(65536)
            for byte in b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}" * 4:
                if not self.open:
                    break
                connection.sendall(bytes([byte]))
                time.sleep(0.2)
        except OSError:
            pass
        finally:
            connection.close()

    def close(self) -> None:
        self.open = False
        self.socket.close()


def test_request_timeout_covers_the_whole_request(make):
    trickle = Trickle()
    try:
        before = set(threading.enumerate())  # other tests' clients have their own
        client = make(api_url=trickle.url, request_timeout_ms=600, flush_interval=0)
        client.info("x")
        started = time.monotonic()
        assert client.flush(timeout=0.6) is False
        assert time.monotonic() - started < 1.2
        assert client.get_metrics().errors >= 1
        assert len(client._buffer) == 1  # kept, to be sent again
        for _ in range(10):
            client.flush(timeout=0.05)
        new = set(threading.enumerate()) - before
        abandoned = [t for t in new if t.name == "logtide-request"]
        assert len(abandoned) <= 6  # requests given up on do not pile up
        client._sender.queue.clear()
    finally:
        trickle.close()


# ------------------------------------------------- refused connections, T18, T19


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


@pytest.mark.parametrize("seconds", [3])
def test_outage_with_refused_connections(make, seconds):
    port = free_port()  # nothing listens there yet
    client = make(api_url=f"http://127.0.0.1:{port}", circuit_breaker_threshold=2)
    send(client, names(2500))
    time.sleep(seconds)
    assert client.get_metrics().errors >= 1
    assert client.get_metrics().logs_dropped == 0
    back = Server(port)
    try:
        until(lambda: len(back.accepted) == 2500, 30)
        assert back.accepted == names(2500)
        assert max(back.sizes) <= 1000
    finally:
        client.close()
        back.close()


def test_t18_flush_waits_for_the_request_under_way(server, make):
    release = threading.Event()
    server.rule = lambda sent: release.wait(5) and None
    client = make(batch_size=10, flush_interval=0)
    send(client, names(25))
    until(lambda: server.requests == 1)
    result: list[bool] = []
    flushing = threading.Thread(target=lambda: result.append(client.flush()))
    flushing.start()
    time.sleep(0.2)
    assert flushing.is_alive()
    release.set()
    flushing.join(5)
    assert result == [True]
    assert server.accepted == names(25)


def test_t19_a_pause_is_over_when_its_time_has_passed():
    clock = Clock()
    q = queue(clock)
    q.add("a", b"a")
    q.failure(taken(q), "retry", retry_after=30)
    clock.now += 3600  # frozen for an hour: no timer fired
    assert q.delay() == 0
    assert q.take() is not None


def test_t06_small_refused_batches_do_not_count(server, make):
    """Two refused single entries in a row must not stop the splitting."""
    server.rule = lambda sent: 400 if any(n.startswith("bad") for n in sent) else None
    client = make(batch_size=100, flush_interval=0)
    for name in ("bad1", "bad2", "bad3"):
        client.info(name)
        client.flush()
    send(client, [*names(50), "bad4", *names(49, 50)])
    client.flush()
    assert server.accepted == names(99)


def test_idle_client_keeps_no_timer_running(server, make):
    client = make(flush_interval=100)
    until(lambda: client._sender.idle)
    time.sleep(0.3)
    assert client._sender.idle  # not woken by any interval
    client.info("after a quiet while")
    until(lambda: server.accepted == ["after a quiet while"], 3)
    until(lambda: client._sender.idle, 3)


@pytest.mark.asyncio
async def test_async_idle_client_keeps_no_timer_running(server):
    client = async_client(server, flush_interval=50)
    await client.start()
    await asyncio.sleep(0.2)
    assert client._idle
    await client.info("after a quiet while")
    for _ in range(150):
        if server.accepted:
            break
        await asyncio.sleep(0.02)
    assert server.accepted == ["after a quiet while"]
    await client.close()


def test_one_warning_for_logs_and_spans_together(server, make, tracing, caplog):
    server.mode = 401
    client = make(flush_interval=0, api_key="k")  # the key the spans use
    with caplog.at_level(logging.WARNING, logger="logtide_sdk"):
        client.info("x")
        client.flush()
        make_spans(tracing, 3)
        tracing.force_flush(3000)
    assert len([r for r in caplog.records if "API key" in r.getMessage()]) == 1


def test_celery_pool_workers_flush_on_their_shutdown_signal(server, make, monkeypatch):
    """Celery's prefork children leave through ``os._exit``: no atexit, no finalizer.

    What they do run is the ``worker_process_shutdown`` signal. The real worker
    is exercised on Linux; here a stand-in for ``celery.signals``.
    """
    from types import ModuleType

    from logtide_sdk import _sender

    receivers: list[Any] = []

    class Signal:
        def connect(self, receiver: Any, weak: bool = True) -> None:
            assert weak is False
            receivers.append(receiver)

    module = ModuleType("celery.signals")
    module.worker_process_shutdown = Signal()  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "celery.signals", module)
    monkeypatch.setattr(_sender, "_celery_connected", False)

    first = make(flush_interval=600_000)
    second = make(flush_interval=600_000)
    first.info("a")
    second.info("b")
    assert server.accepted == []
    assert len(receivers) == 1
    receivers[0](sender=None, pid=1, exitcode=0)
    assert sorted(server.accepted) == ["a", "b"]
