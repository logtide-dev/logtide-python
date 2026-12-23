"""A fake provider and a fake LogTide in one local HTTP server."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, cast

from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from logtide_sdk import tracecontext
from logtide_sdk.otel import configure_tracing

MARKER = "SECRET-MARKER-7f3a"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def do_POST(self) -> None:
        raw = self.rfile.read(int(self.headers.get("content-length", 0)))
        fake = cast(_Server, self.server).fake
        if self.path.startswith("/v1/otlp"):
            fake.exports.append(raw)
            self.json({})
            return
        body = json.loads(raw) if raw else {}
        fake.requests.append((self.path, body, dict(self.headers)))
        try:
            fake.reply(self, body)
        except (BrokenPipeError, ConnectionError):
            pass

    def json(self, data: Any, status: int = 200) -> None:
        payload = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(payload)))
        self.send_header("x-request-id", "req_1")
        self.send_header("x-should-retry", "false")
        self.end_headers()
        self.wfile.write(payload)

    def open_sse(self) -> None:
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("transfer-encoding", "chunked")
        self.end_headers()

    def chunk(self, text: str) -> None:
        data = text.encode()
        self.wfile.write(b"%x\r\n%s\r\n" % (len(data), data))
        self.wfile.flush()

    def event(self, data: Any, name: str | None = None) -> None:
        line = data if isinstance(data, str) else json.dumps(data)
        self.chunk((f"event: {name}\n" if name else "") + f"data: {line}\n\n")

    def finish(self) -> None:
        if getattr(self, "_streaming", False):
            self._streaming = False
        super().finish()

    def end_chunks(self) -> None:
        self.wfile.write(b"0\r\n\r\n")

    def cut(self) -> None:
        """Drop the connection in the middle of a chunked body."""
        self.wfile.flush()
        self.close_connection = True


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    fake: Fake

    def handle_error(self, request: Any, client_address: Any) -> None:
        pass


class Span:
    def __init__(self, proto: Any) -> None:
        self.name: str = proto.name
        self.kind: int = proto.kind
        self.trace_id: str = proto.trace_id.hex()
        self.span_id: str = proto.span_id.hex()
        self.parent: str = proto.parent_span_id.hex()
        self.status: int = proto.status.code
        self.message: str = proto.status.message
        self.duration: int = proto.end_time_unix_nano - proto.start_time_unix_nano
        self.attrs: dict[str, Any] = {a.key: _value(a.value) for a in proto.attributes}
        self.events = [
            (e.name, {a.key: _value(a.value) for a in e.attributes}) for e in proto.events
        ]

    def __repr__(self) -> str:
        return f"Span({self.name!r}, {self.attrs})"

    def json(self, key: str) -> Any:
        return json.loads(self.attrs[key])


def _value(value: Any) -> Any:
    kind = value.WhichOneof("value")
    if kind == "array_value":
        return [_value(v) for v in value.array_value.values]
    return getattr(value, kind)


class Fake:
    def __init__(self) -> None:
        self.exports: list[bytes] = []
        self.requests: list[tuple[str, Any, dict[str, str]]] = []
        self.reply: Any = lambda h, body: h.json({"error": {"message": "no reply"}}, 500)
        self.server = _Server(("127.0.0.1", 0), Handler)
        self.server.fake = self
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.provider: Any = None

    def init(self) -> None:
        self.provider = configure_tracing(
            api_url=self.url, api_key="lp_test", service="ai-test", set_global=False
        )

    def spans(self) -> list[Span]:
        if self.provider is not None:
            self.provider.force_flush()
        out = []
        for raw in self.exports:
            request = ExportTraceServiceRequest.FromString(raw)
            for resource in request.resource_spans:
                for scope in resource.scope_spans:
                    out.extend(Span(s) for s in scope.spans)
        return out

    def span(self) -> Span:
        spans = self.spans()
        assert len(spans) == 1, spans
        return spans[0]

    def raw_export(self) -> bytes:
        self.provider.force_flush()
        return b"".join(self.exports)

    def close(self) -> None:
        if self.provider is not None:
            self.provider.shutdown()
        tracecontext.register_tracer(None)
        tracecontext.register_active_context_provider(None)
        tracecontext.register_server_span_starter(None)
        self.server.shutdown()
        self.server.server_close()


# ------------------------------------------------------------------ replies

MESSAGES: Any = [{"role": "user", "content": "hi"}]


def completion(**over: Any) -> dict[str, Any]:
    return {
        "id": "chatcmpl-1",
        "object": "chat.completion",
        "created": 1,
        "model": "gpt-4o-2024",
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": "Hello", "refusal": None},
                "finish_reason": "stop",
                "logprobs": None,
            }
        ],
        "usage": {"prompt_tokens": 10, "completion_tokens": 3, "total_tokens": 13},
        **over,
    }


def chunk(delta: Any, finish: str | None = None) -> dict[str, Any]:
    return {
        "id": "chatcmpl-1",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": "gpt-4o-2024",
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
    }


def usage_chunk(usage: Any) -> dict[str, Any]:
    return {**chunk({}), "choices": [], "usage": usage}


def chat_stream(*chunks: Any) -> Any:
    chunks = chunks or (
        chunk({"role": "assistant", "content": "Hel"}),
        chunk({"content": "lo"}),
        chunk({}, "stop"),
        usage_chunk({"prompt_tokens": 10, "completion_tokens": 3, "total_tokens": 13}),
    )

    def reply(h: Handler, body: Any) -> None:
        h.open_sse()
        for c in chunks:
            h.event(c)
        h.event("[DONE]")
        h.end_chunks()

    return reply


def message(**over: Any) -> dict[str, Any]:
    return {
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "model": "claude-x-2026",
        "content": [{"type": "text", "text": "Hello"}],
        "stop_reason": "end_turn",
        "stop_sequence": None,
        "usage": {"input_tokens": 10, "output_tokens": 3},
        **over,
    }


def message_events(
    content: list[dict[str, Any]] | None = None,
    stop: str = "end_turn",
    usage: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    start_usage = {"input_tokens": 10, "output_tokens": 1, **(usage or {})}
    events: list[dict[str, Any]] = [
        {
            "type": "message_start",
            "message": message(content=[], stop_reason=None, usage=start_usage),
        }
    ]
    for i, block in enumerate(content or [{"type": "text", "text": "Hello"}]):
        if block["type"] == "text":
            events.append(
                {"type": "content_block_start", "index": i, "content_block": {**block, "text": ""}}
            )
            for part in (block["text"][:3], block["text"][3:]):
                delta = {"type": "text_delta", "text": part}
                events.append({"type": "content_block_delta", "index": i, "delta": delta})
        else:
            events.append(
                {"type": "content_block_start", "index": i, "content_block": {**block, "input": {}}}
            )
            delta = {"type": "input_json_delta", "partial_json": json.dumps(block["input"])}
            events.append({"type": "content_block_delta", "index": i, "delta": delta})
        events.append({"type": "content_block_stop", "index": i})
    events.append(
        {
            "type": "message_delta",
            "delta": {"stop_reason": stop, "stop_sequence": None},
            "usage": {"output_tokens": 3},
        }
    )
    events.append({"type": "message_stop"})
    return events


def typed_stream(events: list[dict[str, Any]]) -> Any:
    def reply(h: Handler, body: Any) -> None:
        h.open_sse()
        for e in events:
            h.event(e, e["type"])
        h.end_chunks()

    return reply


def anthropic_reply(content: list[dict[str, Any]] | None = None, stop: str = "end_turn") -> Any:
    """JSON or SSE, as the request asks."""

    def reply(h: Handler, body: Any) -> None:
        if body.get("stream"):
            typed_stream(message_events(content, stop))(h, body)
        else:
            over = {"content": content} if content else {}
            h.json(message(stop_reason=stop, **over))

    return reply


def openai_chat_reply() -> Any:
    def reply(h: Handler, body: Any) -> None:
        if body.get("stream"):
            chat_stream()(h, body)
        else:
            h.json(completion())

    return reply


def response(**over: Any) -> dict[str, Any]:
    return {
        "id": "resp_1",
        "object": "response",
        "created_at": 1,
        "model": "gpt-5-2026",
        "status": "completed",
        "output": [
            {
                "id": "m1",
                "type": "message",
                "role": "assistant",
                "status": "completed",
                "content": [{"type": "output_text", "text": "Hello", "annotations": []}],
            }
        ],
        "parallel_tool_calls": True,
        "tool_choice": "auto",
        "tools": [],
        "usage": {
            "input_tokens": 10,
            "output_tokens": 3,
            "total_tokens": 13,
            "input_tokens_details": {"cached_tokens": 0},
            "output_tokens_details": {"reasoning_tokens": 0},
        },
        **over,
    }


def response_events() -> list[dict[str, Any]]:
    done = response()
    opened = response(status="in_progress", output=[], usage=None)
    item = done["output"][0]
    part = {"type": "output_text", "text": "", "annotations": []}
    base = {"output_index": 0, "content_index": 0, "item_id": "m1"}
    events = [
        {"type": "response.created", "response": opened},
        {
            "type": "response.output_item.added",
            "output_index": 0,
            "item": {**item, "status": "in_progress", "content": []},
        },
        {"type": "response.content_part.added", **base, "part": part},
        {"type": "response.output_text.delta", **base, "delta": "Hel", "logprobs": []},
        {"type": "response.output_text.delta", **base, "delta": "lo", "logprobs": []},
        {"type": "response.output_text.done", **base, "text": "Hello", "logprobs": []},
        {"type": "response.content_part.done", **base, "part": item["content"][0]},
        {"type": "response.output_item.done", "output_index": 0, "item": item},
        {"type": "response.completed", "response": done},
    ]
    return [{**e, "sequence_number": i} for i, e in enumerate(events)]


def responses_reply() -> Any:
    def reply(h: Handler, body: Any) -> None:
        if body.get("stream"):
            typed_stream(response_events())(h, body)
        else:
            h.json(response())

    return reply


def embeddings_reply(h: Handler, body: Any) -> None:
    h.json(
        {
            "object": "list",
            "model": "embed-2026",
            "data": [{"object": "embedding", "index": 0, "embedding": [0.5, 0.25]}],
            "usage": {"prompt_tokens": 4, "total_tokens": 4},
        }
    )


def error_reply(message: str = "bad request " + MARKER, status: int = 400) -> Any:
    def reply(h: Handler, body: Any) -> None:
        h.json(
            {"type": "error", "error": {"type": "invalid_request_error", "message": message}},
            status,
        )

    return reply
