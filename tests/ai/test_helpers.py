"""A15: every lazy helper records one ended span per request, in its conversation."""

from __future__ import annotations

import functools
import inspect
from typing import Any

import anthropic
import openai
import pytest

from logtide_sdk.ai import start_ai_call, with_conversation, wrap_anthropic, wrap_openai
from tests.ai.fake import (
    MESSAGES,
    anthropic_reply,
    error_reply,
    openai_chat_reply,
    responses_reply,
)

needs_tool_runner = pytest.mark.skipif(
    not hasattr(anthropic, "beta_tool"), reason="no tool runner in this anthropic version"
)

TOOL_USE = {"type": "tool_use", "id": "toolu_1", "name": "lookup", "input": {"q": "x"}}
PARAMS = {"model": "claude-x", "max_tokens": 100}


def lookup(q: str) -> str:
    """Look something up.

    Args:
        q: what
    """
    return "found"


def two_turns():
    """A tool call, then the final answer."""
    first = anthropic_reply([TOOL_USE], "tool_use")
    last = anthropic_reply()
    turns = [first]

    def reply(h, body):
        (turns.pop() if turns else last)(h, body)

    return reply


def check(fake, count, conversation="conv", error=None):
    spans = [s for s in fake.spans() if s.attrs.get("gen_ai.operation.name") == "chat"]
    assert len(spans) == count == len(fake.requests), (spans, len(fake.requests))
    parent = {s.parent for s in spans}
    for span in spans:
        assert span.attrs.get("gen_ai.conversation.id") == conversation, span
        if error:
            assert span.attrs["error.type"] == error
        else:
            assert span.status != 2, span
            assert span.attrs["gen_ai.usage.output_tokens"] == 3, span
    return parent


def made_inside(fake, factory):
    """Build the helper inside a conversation and a span, use it outside."""
    with with_conversation("conv"), fake.provider.get_tracer("app").start_as_current_span("app"):
        return factory()


def parented(fake, parents):
    app = [s for s in fake.spans() if s.name == "app"]
    assert parents == {app[0].span_id}


STREAMING = pytest.mark.parametrize("streaming", [False, True])


@needs_tool_runner
@STREAMING
def test_tool_runner(fake, clients, streaming):
    fake.reply = two_turns()
    client = wrap_anthropic(clients.anthropic())
    runner = made_inside(
        fake,
        lambda: client.beta.messages.tool_runner(
            tools=[anthropic.beta_tool(lookup)], messages=MESSAGES, stream=streaming, **PARAMS
        ),
    )
    assert type(runner).__name__.endswith("ToolRunner")
    for item in runner:
        if streaming:
            item.until_done()
    parented(fake, check(fake, 2))


@needs_tool_runner
@STREAMING
@pytest.mark.asyncio
async def test_async_tool_runner(fake, clients, streaming):
    fake.reply = two_turns()
    client = wrap_anthropic(clients.aanthropic())

    async def alookup(q: str) -> str:
        """Look something up."""
        return "found"

    tool = anthropic.beta_async_tool(alookup, name="lookup")
    runner = made_inside(
        fake,
        lambda: client.beta.messages.tool_runner(
            tools=[tool], messages=MESSAGES, stream=streaming, **PARAMS
        ),
    )
    async for item in runner:
        if streaming:
            await item.until_done()
    parented(fake, check(fake, 2))


@needs_tool_runner
@STREAMING
def test_tool_runner_error(fake, clients, streaming):
    fake.reply = error_reply()
    client = wrap_anthropic(clients.anthropic())
    runner = made_inside(
        fake,
        lambda: client.beta.messages.tool_runner(
            tools=[anthropic.beta_tool(lookup)], messages=MESSAGES, stream=streaming, **PARAMS
        ),
    )
    with pytest.raises(anthropic.BadRequestError):
        runner.until_done()
    check(fake, 1, error="BadRequestError")


def has_threads(client):
    return hasattr(client.beta.messages, "thread")


@pytest.mark.parametrize("helper", ["send", "parse", "stream", "tool_runner", "stream_runner"])
@pytest.mark.parametrize("fails", [False, True])
def test_thread(fake, clients, helper, fails):
    client = wrap_anthropic(clients.anthropic())
    if not has_threads(client):
        pytest.skip("no message threads in this anthropic version")
    fake.reply = error_reply() if fails else anthropic_reply()
    thread = client.beta.messages.thread(tools=[anthropic.beta_tool(lookup)], **PARAMS)
    message = MESSAGES[0]

    def build():
        if helper == "send":
            return lambda: thread.send(message)
        if helper == "parse":
            return lambda: thread.parse(message)
        if helper == "stream":
            manager = thread.stream(message)

            def read():
                with manager as stream:
                    stream.until_done()

            return read
        thread.append(message)
        runner = thread.tool_runner(stream=helper == "stream_runner")

        def run():
            for item in runner:
                if helper == "stream_runner":
                    item.until_done()

        return run

    if helper in ("send", "parse"):
        with with_conversation("conv"):
            run = build()
            if fails:
                with pytest.raises(anthropic.BadRequestError):
                    run()
            else:
                run()
    else:
        run = made_inside(fake, build)
        if fails:
            with pytest.raises(anthropic.BadRequestError):
                run()
        else:
            run()
    check(fake, 1, error="BadRequestError" if fails else None)


@pytest.mark.asyncio
async def test_async_thread(fake, clients):
    client = wrap_anthropic(clients.aanthropic())
    if not has_threads(client):
        pytest.skip("no message threads in this anthropic version")
    fake.reply = anthropic_reply()
    thread = client.beta.messages.thread(**PARAMS)
    with with_conversation("conv"):
        pending = thread.send(MESSAGES[0])
    await pending
    with with_conversation("conv"):
        manager = thread.stream(MESSAGES[0])
    async with manager as stream:
        await stream.until_done()
    check(fake, 2)


def test_forked_thread(fake, clients):
    client = wrap_anthropic(clients.anthropic())
    if not has_threads(client):
        pytest.skip("no message threads in this anthropic version")
    fake.reply = anthropic_reply()
    fork = client.beta.messages.thread(**PARAMS).fork()
    manager = made_inside(fake, lambda: fork.stream(MESSAGES[0]))
    with manager as stream:
        stream.until_done()
    parented(fake, check(fake, 1))


def anthropic_stream(client, beta):
    messages = client.beta.messages if beta else client.messages
    return messages.stream(messages=MESSAGES, **PARAMS)


@pytest.mark.parametrize("beta", [False, True])
@pytest.mark.parametrize("fails", [False, True])
def test_anthropic_stream_manager(fake, clients, beta, fails):
    fake.reply = error_reply() if fails else anthropic_reply()
    client = wrap_anthropic(clients.anthropic())
    manager = made_inside(fake, lambda: anthropic_stream(client, beta))
    if fails:
        with pytest.raises(anthropic.BadRequestError), manager:
            pass
    else:
        with manager as stream:
            stream.until_done()
    parented(fake, check(fake, 1, error="BadRequestError" if fails else None))


@pytest.mark.parametrize("beta", [False, True])
@pytest.mark.parametrize("fails", [False, True])
@pytest.mark.asyncio
async def test_async_anthropic_stream_manager(fake, clients, beta, fails):
    fake.reply = error_reply() if fails else anthropic_reply()
    client = wrap_anthropic(clients.aanthropic())
    manager = made_inside(fake, lambda: anthropic_stream(client, beta))
    if fails:
        with pytest.raises(anthropic.BadRequestError):
            async with manager:
                pass
    else:
        async with manager as stream:
            await stream.until_done()
    parented(fake, check(fake, 1, error="BadRequestError" if fails else None))


def openai_helper(client, name):
    if name == "chat":
        return client.chat.completions.stream(model="gpt-4o", messages=MESSAGES)
    return client.responses.stream(model="gpt-5", input="hi")


@pytest.mark.parametrize("name", ["chat", "responses"])
@pytest.mark.parametrize("fails", [False, True])
def test_openai_stream_manager(fake, clients, name, fails):
    reply = openai_chat_reply() if name == "chat" else responses_reply()
    fake.reply = error_reply() if fails else reply
    client = wrap_openai(clients.openai())
    manager = made_inside(fake, lambda: openai_helper(client, name))
    if fails:
        with pytest.raises(openai.BadRequestError), manager:
            pass
    else:
        with manager as stream:
            stream.until_done()
    parented(fake, check(fake, 1, error="BadRequestError" if fails else None))


@pytest.mark.parametrize("name", ["chat", "responses"])
@pytest.mark.parametrize("fails", [False, True])
@pytest.mark.asyncio
async def test_async_openai_stream_manager(fake, clients, name, fails):
    reply = openai_chat_reply() if name == "chat" else responses_reply()
    fake.reply = error_reply() if fails else reply
    client = wrap_openai(clients.aopenai())
    manager = made_inside(fake, lambda: openai_helper(client, name))
    if fails:
        with pytest.raises(openai.BadRequestError):
            async with manager:
                pass
    else:
        async with manager as stream:
            await stream.until_done()
    parented(fake, check(fake, 1, error="BadRequestError" if fails else None))


@pytest.mark.parametrize("access", ["with_raw_response", "with_streaming_response"])
def test_response_wrappers_keep_the_conversation(fake, clients, access):
    fake.reply = openai_chat_reply()
    client = wrap_openai(clients.openai())
    create = made_inside(fake, lambda: getattr(client.chat.completions, access))
    with with_conversation("conv"), fake.provider.get_tracer("app").start_as_current_span("app"):
        pending = create.create(model="m", messages=MESSAGES)
    if access == "with_raw_response":
        pending.parse()
    else:
        with pending as response:
            response.parse()
    check(fake, 1)


def test_responses_tool_runner(fake, clients):
    runners = pytest.importorskip("openai.lib.responses_tool_runner")
    fake.reply = responses_reply()
    client = wrap_openai(clients.openai())
    with with_conversation("conv"):
        result = runners.ResponsesToolRunner().run(client, {"model": "gpt-5", "input": "hi"})
    assert result.id == "resp_1"
    check(fake, 1)


def test_no_provider_is_imported_by_the_sdk():
    import subprocess
    import sys

    code = (
        "import sys, logtide_sdk, logtide_sdk.ai;"
        "bad = [m for m in ('openai', 'anthropic', 'opentelemetry') if m in sys.modules];"
        "sys.exit(bad and str(bad) or 0)"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


# ---------------------------------------- tool runner steps run in context


def tool_span(fake):
    spans = [s for s in fake.spans() if s.name == "execute_tool lookup"]
    assert len(spans) == 1, spans
    app = [s for s in fake.spans() if s.name == "app"]
    assert spans[0].attrs.get("gen_ai.conversation.id") == "conv"
    assert spans[0].parent == app[0].span_id


def recording_lookup(q: str) -> str:
    """Look something up.

    Args:
        q: what
    """
    start_ai_call(operation="execute_tool", tool_name="lookup").end()
    return "found"


@needs_tool_runner
@pytest.mark.parametrize("kind", ["plain", "streaming", "thread", "eager", "until_done"])
def test_tool_runner_steps_run_in_the_captured_context(fake, clients, kind):
    fake.reply = two_turns()
    client = wrap_anthropic(clients.anthropic())
    tool = anthropic.beta_tool(recording_lookup, name="lookup")

    def factory():
        if kind == "thread":
            if not has_threads(client):
                pytest.skip("no message threads in this anthropic version")
            thread = client.beta.messages.thread(tools=[tool], **PARAMS)
            thread.append(MESSAGES[0])
            return thread.tool_runner()
        extra = {"stream": kind in ("streaming", "eager")}
        if kind == "eager":
            extra["run_tools_eagerly"] = True
        runner = client.beta.messages.tool_runner
        if kind == "eager" and "run_tools_eagerly" not in inspect.signature(runner).parameters:
            pytest.skip("no eager tools in this anthropic version")
        return runner(tools=[tool], messages=MESSAGES, **extra, **PARAMS)

    runner = made_inside(fake, factory)
    if kind == "until_done":
        runner.until_done()
    else:
        for item in runner:
            if kind in ("streaming", "eager"):
                item.until_done()
    tool_span(fake)


@needs_tool_runner
@pytest.mark.parametrize("streaming", [False, True])
@pytest.mark.asyncio
async def test_async_tool_runner_steps_run_in_the_captured_context(fake, clients, streaming):
    fake.reply = two_turns()
    client = wrap_anthropic(clients.aanthropic())

    async def lookup(q: str) -> str:
        """Look something up."""
        return recording_lookup(q)

    runner = made_inside(
        fake,
        lambda: client.beta.messages.tool_runner(
            tools=[anthropic.beta_async_tool(lookup)],
            messages=MESSAGES,
            stream=streaming,
            **PARAMS,
        ),
    )
    async for item in runner:
        if streaming:
            await item.until_done()
    tool_span(fake)


# ------------------------------------------------ raw response access paths


def create_of(client, level, access, resource="chat.completions"):
    path = f"{access}.{resource}" if level == "client" else f"{resource}.{access}"
    return functools.reduce(getattr, path.split("."), client).create


LEVELS = pytest.mark.parametrize("level", ["client", "resource"])
ACCESS = pytest.mark.parametrize("access", ["with_raw_response", "with_streaming_response"])


def read_raw(pending, access, streaming):
    def read(response):
        parsed = response.parse()
        if streaming:
            list(parsed)

    if access == "with_raw_response":
        read(pending)
    else:
        with pending as response:
            read(response)


@LEVELS
@ACCESS
@STREAMING
@pytest.mark.parametrize("fails", [False, True])
def test_openai_raw_access(fake, clients, level, access, streaming, fails):
    fake.reply = error_reply() if fails else openai_chat_reply()
    client = wrap_openai(clients.openai())
    create = made_inside(fake, lambda: create_of(client, level, access))
    pending: Any = None
    with with_conversation("conv"), fake.provider.get_tracer("app").start_as_current_span("x"):
        if fails and access == "with_raw_response":
            with pytest.raises(openai.BadRequestError):
                create(model="m", messages=MESSAGES, stream=streaming)
        else:
            pending = create(model="m", messages=MESSAGES, stream=streaming)
    if fails:
        if access == "with_streaming_response":
            with pytest.raises(openai.BadRequestError), pending:
                pass
    else:
        read_raw(pending, access, streaming)
    check(fake, 1, error="BadRequestError" if fails else None)


@LEVELS
@ACCESS
@STREAMING
def test_anthropic_raw_access(fake, clients, level, access, streaming):
    fake.reply = anthropic_reply()
    client = wrap_anthropic(clients.anthropic())
    with with_conversation("conv"):
        create = create_of(client, level, access, "messages")
        pending = create(messages=MESSAGES, stream=streaming, **PARAMS)
    read_raw(pending, access, streaming)
    check(fake, 1)


@ACCESS
@STREAMING
@pytest.mark.asyncio
async def test_async_raw_access(fake, clients, access, streaming):
    fake.reply = anthropic_reply()
    client = wrap_anthropic(clients.aanthropic())
    with with_conversation("conv"):
        pending = create_of(client, "resource", access, "messages")(
            messages=MESSAGES, stream=streaming, **PARAMS
        )

    async def read(response):
        parsed = response.parse()
        if inspect.isawaitable(parsed):
            parsed = await parsed
        if streaming:
            async for _ in parsed:
                pass

    if access == "with_raw_response":
        await read(await pending)
    else:
        async with pending as response:
            await read(response)
    check(fake, 1)
