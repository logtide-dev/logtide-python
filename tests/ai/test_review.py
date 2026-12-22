"""Cases from review: client telemetry, exit, async abandon, content oddities, A16 to A18."""

from __future__ import annotations

import asyncio
import gc
import inspect
import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import anthropic
import openai
import pytest
from pydantic import BaseModel, ValidationError

from logtide_sdk.ai import start_ai_call, with_conversation, wrap_anthropic, wrap_openai
from tests.ai.fake import (
    MARKER,
    MESSAGES,
    anthropic_reply,
    chat_stream,
    completion,
    error_reply,
    message,
    openai_chat_reply,
)

PARAMS: Any = {"model": "claude-x", "max_tokens": 10, "messages": MESSAGES}
has_own_spans = pytest.mark.skipif(
    "open_telemetry" not in inspect.signature(anthropic.Anthropic).parameters,
    reason="this anthropic version has no spans of its own",
)
needs_tool_runner = pytest.mark.skipif(
    not hasattr(anthropic, "beta_tool"), reason="no tool runner in this anthropic version"
)


def names(fake):
    return [s.name for s in fake.spans()]


# ---------------------------------------------------- the client's own spans


def traced(fake, cls=None):
    return (cls or anthropic.Anthropic)(
        api_key="k",
        base_url=fake.url,
        max_retries=0,
        open_telemetry={"tracer_provider": fake.provider},
    )


@has_own_spans
def test_client_spans_are_off_on_the_wrapped_copy_only(fake):
    fake.reply = anthropic_reply()
    original = traced(fake)
    wrapped = wrap_anthropic(original)
    wrapped.messages.create(**PARAMS)
    list(wrapped.messages.create(**PARAMS, stream=True))
    wrapped.with_options(timeout=3).messages.create(**PARAMS)
    wrapped.copy().beta.messages.create(**PARAMS)
    assert names(fake) == ["chat claude-x"] * 4
    assert original.open_telemetry["traces"]["enabled"] is True
    fake.exports.clear()
    original.messages.create(**PARAMS)
    assert names(fake) == ["anthropic.messages.create"]


@has_own_spans
@pytest.mark.asyncio
async def test_client_spans_are_off_on_the_wrapped_async_copy(fake):
    fake.reply = anthropic_reply()
    await wrap_anthropic(traced(fake, anthropic.AsyncAnthropic)).messages.create(**PARAMS)
    assert names(fake) == ["chat claude-x"]


@has_own_spans
def test_keep_client_telemetry(fake):
    fake.reply = anthropic_reply()
    wrap_anthropic(traced(fake), keep_client_telemetry=True).messages.create(**PARAMS)
    assert sorted(names(fake)) == ["anthropic.messages.create", "chat claude-x"]


@has_own_spans
def test_client_spans_off_through_the_private_switch(fake, monkeypatch):
    fake.reply = anthropic_reply()
    original = traced(fake)

    def refuse(*args, **kwargs):
        raise TypeError("a subclass whose with_options does not take open_telemetry")

    monkeypatch.setattr(original, "with_options", refuse)
    wrap_anthropic(original).messages.create(**PARAMS)
    assert names(fake) == ["chat claude-x"]


@has_own_spans
@needs_tool_runner
def test_client_tool_runner_spans_go_too(fake):
    turns = [
        anthropic_reply([{"type": "tool_use", "id": "t", "name": "look", "input": {}}], "tool_use")
    ]
    fake.reply = lambda h, b: (turns.pop() if turns else anthropic_reply())(h, b)

    def look() -> str:
        """Look."""
        return "ok"

    runner = wrap_anthropic(traced(fake)).beta.messages.tool_runner(
        tools=[anthropic.beta_tool(look)], **PARAMS
    )
    runner.until_done()
    assert names(fake) == ["chat claude-x"] * 2


# ----------------------------------------------------- A16: exit and close


EXIT = """
import sys, time, weakref
mode, url = sys.argv[1], sys.argv[2]
class Kept: pass
kept = Kept()
if mode == "finalizer-first":  # as any library may do at import
    weakref.finalize(kept, lambda: None)
import openai
from logtide_sdk.ai import start_ai_call, wrap_openai
from logtide_sdk.otel import configure_tracing
configure_tracing(api_url=url, api_key="lp_test", service="x", set_global=False)
client = wrap_openai(openai.OpenAI(api_key="sk", base_url=url + "/v1", max_retries=0))
stream = client.chat.completions.create(
    model="m", messages=[{"role": "user", "content": "hi"}], stream=True)
for chunk in stream:
    break
manual = start_ai_call(model="manual")
"""


@pytest.mark.parametrize("mode", ["plain", "finalizer-first"])
def test_open_calls_are_exported_at_process_exit(server, mode):
    server.reply = chat_stream()
    result = subprocess.run(
        [sys.executable, "-c", EXIT, mode, server.url],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert sorted(names(server)) == ["chat m", "chat manual"], result.stderr


def test_sdk_close_exports_open_calls_as_of_their_last_byte(fake, clients):
    fake.reply = chat_stream()
    stream = wrap_openai(clients.openai()).chat.completions.create(
        model="m", messages=MESSAGES, stream=True
    )
    next(stream)
    time.sleep(0.6)
    fake.provider.shutdown()
    span = fake.spans()[0]
    assert span.name == "chat m"
    assert span.attrs["gen_ai.response.id"] == "chatcmpl-1"
    assert span.duration < 500_000_000
    assert span.status != 2


# ------------------------------------------------------ async abandonment


async def collect():
    for _ in range(3):
        gc.collect()
        await asyncio.sleep(0.05)


def loop_errors():
    """What the loop logs about generators; a client left by another test is not ours."""
    errors: list[Any] = []

    def handle(loop, context):
        if "generator" in repr(context):
            errors.append(context)

    asyncio.get_running_loop().set_exception_handler(handle)
    return errors


@pytest.mark.asyncio
async def test_abandoned_async_stream_logs_nothing(fake, clients):
    errors = loop_errors()
    fake.reply = chat_stream()
    wrapped = wrap_openai(clients.aopenai())

    async def leave():
        async for _ in await wrapped.chat.completions.create(
            model="m", messages=MESSAGES, stream=True
        ):
            break

    async def leave_helper():
        async with wrapped.chat.completions.stream(model="m", messages=MESSAGES) as stream:
            async for _ in stream:
                break

    for part in (leave, leave_helper):
        await part()
        await collect()
    assert errors == []
    assert len(fake.spans()) == 2


@needs_tool_runner
@pytest.mark.parametrize("streaming", [False, True])
@pytest.mark.asyncio
async def test_abandoned_async_tool_runner_logs_nothing(fake, clients, streaming):
    errors = loop_errors()
    fake.reply = anthropic_reply()
    wrapped = wrap_anthropic(clients.aanthropic())

    async def look() -> str:
        """Look."""
        return "ok"

    def runner(client=wrapped):
        return client.beta.messages.tool_runner(
            tools=[anthropic.beta_async_tool(look)], stream=streaming, **PARAMS
        )

    async def leave(client):
        async for _ in runner(client):
            break

    # the client's own streaming runner logs when abandoned: add nothing to it
    await leave(clients.aanthropic())
    await collect()
    unwrapped = len(errors)
    errors.clear()
    await leave(wrapped)
    await collect()
    assert len(errors) <= unwrapped
    errors.clear()
    # closing it explicitly still reaches the client's own loop
    closed = runner()
    async for _ in closed:
        break
    if hasattr(closed, "close"):
        await closed.close()
        assert [item async for item in closed] == []
    await collect()
    assert errors == []


# ------------------------------------------------------------- A18 content


def sent_messages(fake):
    return fake.spans()[-1].json("gen_ai.input.messages")


@pytest.mark.parametrize(
    "odd",
    [
        {"type": ["string", "null"]},
        {"type": {"nested": True}},
        {"type": 5, "data": "x"},
        {"value": float("nan")},
    ],
)
def test_unusual_values_drop_nothing_else(fake, clients, odd):
    fake.reply = openai_chat_reply()
    wrap_openai(clients.openai(), capture_content=True).chat.completions.create(
        model="m",
        messages=[
            {"role": "user", "content": "keep me"},
            {"role": "tool", "tool_call_id": "t", "content": json.dumps(odd)},
        ],
    )
    sent = sent_messages(fake)
    assert sent[0]["parts"][0]["content"] == "keep me"
    assert sent[1]["parts"][0]["id"] == "t"


def test_unusual_values_in_manual_calls(fake):
    loop: list[Any] = ["kept"]
    loop.append(loop)

    class Broken:
        def model_dump(self, **kwargs):
            raise RuntimeError("no")

    with start_ai_call(
        operation="execute_tool",
        tool_name="t",
        capture_content=True,
        tool_arguments={"type": ["string", "null"], "loop": loop, "broken": Broken()},
    ) as call:
        call.record_response(tool_result={"type": ["object"]})
    span = fake.span()
    arguments = span.json("gen_ai.tool.call.arguments")
    assert arguments["type"] == ["string", "null"]
    assert arguments["loop"][0] == "kept"
    assert arguments["broken"] == "[Broken]"
    assert span.json("gen_ai.tool.call.result") == {"type": ["object"]}


def test_embedded_mcp_resources_keep_type_and_size_only(fake, clients):
    fake.reply = openai_chat_reply()
    uri = "https://files.example.test/x?sig=SECRETURL"
    blob = "QkxPQkJZVEVT" * 4
    result = {
        "content": [
            {
                "type": "resource",
                "resource": {"uri": uri, "blob": blob, "mimeType": "application/pdf"},
            },
            {"type": "resource", "resource": {"uri": uri, "text": "SECRETTEXT"}},
            {"type": "image", "data": blob, "mimeType": "image/png"},
        ]
    }
    wrap_openai(clients.openai(), capture_content=True).chat.completions.create(
        model="m",
        messages=[{"role": "tool", "tool_call_id": "t", "content": json.dumps(result)}],
    )
    assert sent_messages(fake)[0]["parts"][0]["response"]["content"] == [
        {"type": "resource", "mime_type": "application/pdf", "size": 36},
        {"type": "resource", "size": 10},
        {"type": "image", "mime_type": "image/png", "size": 36},
    ]
    exported = fake.raw_export()
    for secret in (b"SECRETURL", b"SECRETTEXT", blob.encode()):
        assert secret not in exported


def test_embedding_errors_have_no_message_even_with_content_on(fake, clients):
    fake.reply = error_reply("invalid input: " + MARKER)
    with pytest.raises(openai.BadRequestError):
        wrap_openai(clients.openai(), capture_content=True).embeddings.create(
            model="e", input=MARKER
        )
    with (
        pytest.raises(ValueError, match=MARKER),
        start_ai_call(operation="embeddings", model="e", capture_content=True),
    ):
        raise ValueError(MARKER)
    for span in fake.spans():
        assert span.status == 2
        assert span.events == [("exception", {"exception.type": span.attrs["error.type"]})]
    assert MARKER.encode() not in fake.raw_export()


# ---------------------------------------------------- coroutine functions


def surface(client):
    paths = ["chat.completions", "responses", "embeddings", "messages", "beta.messages"]
    for path in paths:
        for accessor in ("", "with_raw_response", "with_streaming_response"):
            target: Any = client
            for part in filter(None, [*path.split("."), accessor]):
                target = getattr(target, part, None)
            if target is None:
                continue
            for name in dir(target):
                if name.startswith("_"):
                    continue
                value = getattr(target, name)
                if callable(value) and not inspect.isclass(value):
                    yield f"{path}.{accessor}.{name}", getattr(target, name)


@pytest.mark.parametrize("initialised", [True, False])
@pytest.mark.parametrize("asynchronous", [True, False])
def test_coroutine_functions_stay_coroutine_functions(server, clients, initialised, asynchronous):
    if initialised:
        server.init()
    for client, wrap in (
        (clients.aopenai() if asynchronous else clients.openai(), wrap_openai),
        (clients.aanthropic() if asynchronous else clients.anthropic(), wrap_anthropic),
    ):
        expected = {k: inspect.iscoroutinefunction(v) for k, v in surface(client)}
        found = {k: inspect.iscoroutinefunction(v) for k, v in surface(wrap(client))}
        assert found == expected
        assert any(expected.values()) is asynchronous


# -------------------------------------------------------- failed parse()


class Answer(BaseModel):
    number: int


@pytest.mark.parametrize("finish", ["length", "stop"])
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.asyncio
async def test_failed_parse_keeps_the_usage(fake, clients, finish, asynchronous):
    body = completion()
    body["choices"][0]["message"]["content"] = "{"
    body["choices"][0]["finish_reason"] = finish
    fake.reply = lambda h, b: h.json(body)
    wrapped = wrap_openai(clients.aopenai() if asynchronous else clients.openai())
    expected = openai.LengthFinishReasonError if finish == "length" else ValidationError
    with pytest.raises(expected):  # noqa: PT012
        result = wrapped.chat.completions.parse(
            model="m", messages=MESSAGES, response_format=Answer
        )
        if asynchronous:
            await result
    span = fake.span()
    assert span.status == 2
    assert span.attrs["gen_ai.usage.output_tokens"] == 3
    assert span.attrs["gen_ai.response.finish_reasons"] == [finish]


def test_failed_anthropic_parse_keeps_the_usage(fake, clients):
    wrapped = wrap_anthropic(clients.anthropic())
    if not hasattr(wrapped.messages, "parse"):
        pytest.skip("no parse in this anthropic version")
    fake.reply = lambda h, b: h.json(message())
    with pytest.raises(ValidationError):
        wrapped.messages.parse(**PARAMS, output_format=Answer)
    assert fake.span().attrs["gen_ai.usage.output_tokens"] == 3


# ------------------------------------------------------------ with_options


def test_resources_are_prepared_only_when_used(fake, clients):
    fake.reply = openai_chat_reply()
    original = clients.openai()
    wrapped = wrap_openai(original)
    for client in (wrapped, wrapped.with_options(timeout=5)):
        assert isinstance(client, openai.OpenAI)
        assert not {"chat", "responses", "embeddings", "with_raw_response"} & set(vars(client))
        assert isinstance(client.chat.completions, type(original.chat.completions))
    with with_conversation("c"):
        wrapped.with_options(timeout=5).chat.completions.create(model="m", messages=MESSAGES)
    assert fake.span().attrs["gen_ai.conversation.id"] == "c"


def test_with_options_behaves_as_on_the_original(fake):
    def token_provider() -> Any:
        raise AssertionError("never asked")

    if "credentials" not in inspect.signature(anthropic.Anthropic).parameters:
        pytest.skip("no credentials in this anthropic version")
    token: Any = token_provider
    original = anthropic.Anthropic(credentials=token, base_url=fake.url)
    wrapped = wrap_anthropic(original)
    assert wrapped.with_options(timeout=3).credentials is token
    assert wrapped.with_options(timeout=3).copy().credentials is token


# ------------------------------------------------------- A17 kept objects


def test_kept_objects_carry_no_old_conversation(fake, clients):
    fake.reply = openai_chat_reply()
    wrapped = wrap_openai(clients.openai())
    with with_conversation("first"):
        completions = wrapped.chat.completions
        create = completions.with_streaming_response.create
        parse = wrapped.with_raw_response.chat.completions.create
        completions.create(model="a", messages=MESSAGES)

    def later(name):
        conversation = with_conversation(name) if name != "none" else None
        if conversation:
            conversation.__enter__()
        try:
            completions.create(model=name, messages=MESSAGES)
            with create(model=name, messages=MESSAGES) as response:
                response.parse()
            parse(model=name, messages=MESSAGES).parse()
        finally:
            if conversation:
                conversation.__exit__(None, None, None)

    with ThreadPoolExecutor(1) as pool:
        for name in ("second", "none", "third"):
            pool.submit(later, name).result()
    seen = [
        (s.attrs["gen_ai.request.model"], s.attrs.get("gen_ai.conversation.id"))
        for s in fake.spans()
    ]
    assert seen[0] == ("a", "first")
    assert seen[1:] == [
        (name, None if name == "none" else name)
        for name in ("second", "none", "third")
        for _ in range(3)
    ]


def test_kept_thread_carries_no_old_conversation(fake, clients):
    wrapped = wrap_anthropic(clients.anthropic())
    if not hasattr(wrapped.beta.messages, "thread"):
        pytest.skip("no message threads in this anthropic version")
    fake.reply = anthropic_reply()
    with with_conversation("first"):
        thread = wrapped.beta.messages.thread(model="claude-x", max_tokens=10)
        thread.send(MESSAGES[0])
    thread.send(MESSAGES[0])
    with thread.stream(MESSAGES[0]) as stream:
        stream.until_done()
    assert [s.attrs.get("gen_ai.conversation.id") for s in fake.spans()] == ["first", None, None]


def test_thread_falls_back_on_where_it_was_made_only_while_open(fake, clients):
    wrapped = wrap_anthropic(clients.anthropic())
    if not hasattr(wrapped.beta.messages, "thread"):
        pytest.skip("no message threads in this anthropic version")
    fake.reply = anthropic_reply()
    tracer = fake.provider.get_tracer("app")

    with ThreadPoolExecutor(1) as pool:  # a worker with no context of its own
        with with_conversation("made"), tracer.start_as_current_span("app"):
            thread = wrapped.beta.messages.thread(model="claude-x", max_tokens=10)
            pool.submit(thread.send, MESSAGES[0]).result()  # both still open

            def own_conversation():
                with with_conversation("own"):  # captured in part: not completed
                    thread.send(MESSAGES[0])

            pool.submit(own_conversation).result()
        pool.submit(thread.send, MESSAGES[0]).result()  # both closed

    spans = fake.spans()
    app = next(s for s in spans if s.name == "app")
    open_, own, closed = [s for s in spans if s.name != "app"]
    assert (open_.attrs.get("gen_ai.conversation.id"), open_.parent) == ("made", app.span_id)
    assert (own.attrs.get("gen_ai.conversation.id"), own.parent) == ("own", "")
    assert (closed.attrs.get("gen_ai.conversation.id"), closed.parent) == (None, "")
