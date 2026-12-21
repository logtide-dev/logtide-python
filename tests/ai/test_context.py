"""A10, A12, A14, parents."""

from __future__ import annotations

import asyncio
import os
from concurrent.futures import ThreadPoolExecutor

import pytest

from logtide_sdk import push_scope
from logtide_sdk.ai import start_ai_call, with_conversation, wrap_openai
from logtide_sdk.scope import Scope
from tests.ai.fake import MESSAGES, completion, openai_chat_reply, responses_reply


def call(client, model, **kw):
    return client.chat.completions.create(model=model, messages=MESSAGES, **kw)


def conversations(fake):
    return {
        s.attrs["gen_ai.request.model"]: s.attrs.get("gen_ai.conversation.id") for s in fake.spans()
    }


@pytest.mark.asyncio
async def test_conversation_across_concurrent_calls(fake, clients):
    fake.reply = openai_chat_reply()
    wrapped = wrap_openai(clients.aopenai(), conversation_id="from-option")

    async def one(name):
        with with_conversation(name):
            await asyncio.sleep(0.01)
            await call(wrapped, name)

    await asyncio.gather(one("a"), one("b"), call(wrapped, "none"))
    assert conversations(fake) == {"a": "a", "b": "b", "none": "from-option"}


@pytest.mark.asyncio
async def test_conversation_is_captured_when_the_call_is_made(fake, clients):
    fake.reply = openai_chat_reply()
    wrapped = wrap_openai(clients.aopenai())
    with with_conversation("early"):
        pending = call(wrapped, "m")
    await pending
    assert conversations(fake) == {"m": "early"}


def test_conversation_across_threads(fake, clients):
    fake.reply = openai_chat_reply()
    wrapped = wrap_openai(clients.openai())

    def one(name):
        with with_conversation(name):
            call(wrapped, name)

    with ThreadPoolExecutor(4) as pool:
        list(pool.map(one, "abcd"))
    assert conversations(fake) == {c: c for c in "abcd"}


def test_conversation_precedence(fake, clients):
    fake.reply = responses_reply()

    # extra_body: older clients have no ``conversation`` argument
    def respond(client, model, conversation):
        client.responses.create(model=model, input="hi", extra_body={"conversation": conversation})

    respond(wrap_openai(clients.openai()), "a", "conv_1")
    respond(wrap_openai(clients.openai()), "b", {"id": "conv_2"})
    respond(wrap_openai(clients.openai(), conversation_id="opt"), "c", "conv_3")
    with with_conversation("outer"), with_conversation("inner"):
        wrap_openai(clients.openai()).responses.create(model="d", input="hi")
    wrap_openai(clients.openai()).responses.create(model="e", input="hi")
    start_ai_call(model="f", conversation_id="manual").end()
    assert conversations(fake) == {
        "a": "conv_1",
        "b": "conv_2",
        "c": "opt",
        "d": "inner",
        "e": None,
        "f": "manual",
    }


def test_parent_is_the_active_span(fake, clients):
    fake.reply = openai_chat_reply()
    wrapped = wrap_openai(clients.openai())
    tracer = fake.provider.get_tracer("app")
    with tracer.start_as_current_span("request"):
        call(wrapped, "a")
        stream = wrapped.chat.completions.stream(model="b", messages=MESSAGES)
    with stream as events:
        events.until_done()
    spans = {s.name: s for s in fake.spans()}
    for name in ("chat a", "chat b"):
        assert spans[name].parent == spans["request"].span_id
        assert spans[name].trace_id == spans["request"].trace_id


def test_parent_from_scopes(fake, clients):
    fake.reply = openai_chat_reply()
    wrapped = wrap_openai(clients.openai())
    with push_scope() as scope:
        scope.set_trace_context("a" * 32, "b" * 16)
        call(wrapped, "current")
    given = Scope()
    given.set_trace_context("c" * 32, "d" * 16)
    with fake.provider.get_tracer("app").start_as_current_span("request"):
        call(wrap_openai(clients.openai(), scope=given), "given")
    with push_scope() as scope:
        scope.set_trace_context("e" * 32)  # no span: a new trace
        call(wrapped, "new1")
        call(wrapped, "new2")
    spans = {s.name: s for s in fake.spans()}
    assert (spans["chat current"].trace_id, spans["chat current"].parent) == ("a" * 32, "b" * 16)
    assert (spans["chat given"].trace_id, spans["chat given"].parent) == ("c" * 32, "d" * 16)
    assert spans["chat new1"].parent == ""
    assert len({"e" * 32, spans["chat new1"].trace_id, spans["chat new2"].trace_id}) == 3


def test_helper_failures_do_not_change_the_call(fake, clients, monkeypatch):
    from logtide_sdk.ai import _call, _openai

    fake.reply = openai_chat_reply()
    wrapped = wrap_openai(clients.openai(), capture_content=True)

    def boom(*a, **kw):
        raise RuntimeError("helper bug")

    for target, name in (
        (_openai, "read_request"),
        (_openai, "read_response"),
        (_openai.ChatStream, "add"),
        (_call.AiCall, "end"),
        (_call, "begin_call"),
        (_call, "capture"),
    ):
        with monkeypatch.context() as patch:
            patch.setattr(target, name, boom)
            assert call(wrapped, "m").id == "chatcmpl-1", name
            assert len(list(call(wrapped, "m", stream=True))) == 4, name
            with wrapped.chat.completions.stream(model="m", messages=MESSAGES) as stream:
                assert stream.get_final_completion().id == "chatcmpl-1", name


def test_manual_call(fake):
    handle = start_ai_call(provider="mistral", model="large")
    handle.record_response(model="large-2", id="x1", finish_reasons=["stop", None])
    handle.record_usage(input_tokens=5, output_tokens=2, cache_read_input_tokens=None)
    handle.end()
    handle.end()
    handle.record_usage(output_tokens=99)
    span = fake.span()
    assert span.name == "chat large"
    assert span.kind == 3
    assert span.attrs == {
        "gen_ai.operation.name": "chat",
        "gen_ai.provider.name": "mistral",
        "gen_ai.request.model": "large",
        "gen_ai.response.model": "large-2",
        "gen_ai.response.id": "x1",
        "gen_ai.response.finish_reasons": ["stop"],
        "gen_ai.usage.input_tokens": 5,
        "gen_ai.usage.output_tokens": 2,
    }


def test_manual_call_as_context_manager_and_tool(fake):
    with pytest.raises(KeyError), start_ai_call(provider="x", model="m"):
        raise KeyError("boom")
    with start_ai_call(operation="execute_tool", tool_name="get_order") as tool:
        tool.record_response(tool_result={"ok": True})
    failed, tool_span = fake.spans()
    assert failed.status == 2
    assert failed.attrs["error.type"] == "KeyError"
    assert tool_span.name == "execute_tool get_order"
    assert tool_span.kind == 1
    assert tool_span.attrs == {
        "gen_ai.operation.name": "execute_tool",
        "gen_ai.tool.name": "get_order",
    }


def test_manual_call_without_sdk(server):
    with start_ai_call(model="m") as handle:
        handle.record_usage(input_tokens=1)
        handle.record_error(ValueError())
    assert server.exports == []


def test_completion_is_untouched(fake, clients):
    fake.reply = lambda h, b: h.json(completion())
    messages = [{"role": "user", "content": "hi"}]
    wrap_openai(clients.openai(), capture_content=True).chat.completions.create(
        model="m", messages=messages
    )
    assert messages == [{"role": "user", "content": "hi"}]
    assert fake.requests[0][1] == {"model": "m", "messages": messages}


def test_open_calls_are_capped_and_the_oldest_is_dropped(fake, monkeypatch):
    from logtide_sdk.ai import _call

    assert _call.MAX_OPEN_CALLS == 1000
    monkeypatch.setattr(_call, "MAX_OPEN_CALLS", 2)
    calls = [start_ai_call(model=name) for name in ("oldest", "second", "third")]
    for handle in calls:
        handle.end()
    assert [s.name for s in fake.spans()] == ["chat second", "chat third"]


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
def test_fork_does_not_export_the_parents_open_calls(fake):
    handle = start_ai_call(model="parent")
    pid = os.fork()  # type: ignore[attr-defined,unused-ignore]
    if pid == 0:
        from logtide_sdk.ai import _call

        os._exit(0 if handle._ended and not _call._open else 1)
    assert os.waitpid(pid, 0)[1] == 0
    handle.end()
