"""A02, A03, A04."""

from __future__ import annotations

import asyncio
import gc
import threading

import anthropic
import openai
import pytest

from logtide_sdk.ai import wrap_anthropic, wrap_openai
from tests.ai.fake import (
    MESSAGES,
    chat_stream,
    chunk,
    message_events,
    response_events,
    typed_stream,
)


def chat(client, **kw):
    return client.chat.completions.create(model="gpt-4o", messages=MESSAGES, stream=True, **kw)


def claude(client, **kw):
    return client.messages.create(model="claude-x", max_tokens=10, messages=MESSAGES, **kw)


def done(span):
    assert span.status != 2, span
    assert span.attrs["gen_ai.response.finish_reasons"]
    assert span.attrs["gen_ai.usage.output_tokens"] == 3
    assert span.attrs["gen_ai.usage.input_tokens"] == 10


def test_chat_stream_to_the_end(fake, clients):
    fake.reply = chat_stream()
    stream = chat(wrap_openai(clients.openai()))
    assert isinstance(stream, openai.Stream)
    assert [c.choices[0].delta.content for c in stream if c.choices][:2] == ["Hel", "lo"]
    assert "stream_options" not in fake.requests[0][1]
    done(fake.span())


@pytest.mark.asyncio
async def test_async_chat_stream_to_the_end(fake, clients):
    fake.reply = chat_stream()
    stream = await chat(wrap_openai(clients.aopenai()))
    assert isinstance(stream, openai.AsyncStream)
    assert len([c async for c in stream]) == 4
    done(fake.span())


def test_stream_next_and_context_manager(fake, clients):
    fake.reply = chat_stream()
    with chat(wrap_openai(clients.openai())) as stream:
        assert next(stream).id == "chatcmpl-1"
        assert len(list(stream)) == 3
    done(fake.span())


def test_openai_stream_helpers(fake, clients):
    wrapped = wrap_openai(clients.openai())
    fake.reply = chat_stream()
    with wrapped.chat.completions.stream(model="gpt-4o", messages=MESSAGES) as stream:
        assert stream.get_final_completion().choices[0].message.content == "Hello"
    fake.reply = typed_stream(response_events())
    with wrapped.responses.stream(model="gpt-5", input="hi") as responses:
        assert responses.get_final_response().output_text == "Hello"
    assert list(wrapped.responses.create(model="gpt-5", input="hi", stream=True))
    for span in fake.spans():
        done(span)
    assert len(fake.spans()) == 3


def test_anthropic_streams(fake, clients):
    fake.reply = typed_stream(message_events())
    wrapped = wrap_anthropic(clients.anthropic())
    list(claude(wrapped, stream=True))
    for messages in (wrapped.messages, wrapped.beta.messages):
        with messages.stream(model="claude-x", max_tokens=10, messages=MESSAGES) as stream:
            assert stream.get_final_message().content[0].text == "Hello"
    with wrapped.messages.stream(model="claude-x", max_tokens=10, messages=MESSAGES) as stream:
        assert "".join(stream.text_stream) == "Hello"
    assert len(fake.spans()) == 4
    for span in fake.spans():
        done(span)


@pytest.mark.asyncio
async def test_async_stream_helpers(fake, clients):
    wrapped = wrap_anthropic(clients.aanthropic())
    fake.reply = typed_stream(message_events())
    async with wrapped.messages.stream(
        model="claude-x", max_tokens=10, messages=MESSAGES
    ) as stream:
        assert (await stream.get_final_message()).content[0].text == "Hello"
    fake.reply = chat_stream()
    async with wrap_openai(clients.aopenai()).chat.completions.stream(
        model="gpt-4o", messages=MESSAGES
    ) as chats:
        assert (await chats.get_final_completion()).id == "chatcmpl-1"
    first, second = fake.spans()
    done(first)
    done(second)


def test_raw_response_stream(fake, clients):
    fake.reply = chat_stream()
    raw = wrap_openai(clients.openai()).chat.completions.with_raw_response.create(
        model="gpt-4o", messages=MESSAGES, stream=True
    )
    stream = raw.parse()
    del raw
    gc.collect()
    assert len(list(stream)) == 4
    done(fake.span())


def held(events, release):
    """Send the first event, then wait."""

    def reply(h, body):
        h.open_sse()
        h.event(events[0], events[0].get("type"))
        release.wait(5)
        for e in events[1:]:
            h.event(e, e.get("type"))
        h.end_chunks()

    return reply


def abandoned(span):
    assert span.status != 2, span
    assert "error.type" not in span.attrs
    assert "gen_ai.usage.output_tokens" not in span.attrs


def test_chunks_are_not_delayed_and_break_is_not_an_error(fake, clients):
    release = threading.Event()
    fake.reply = held([chunk({"content": "Hel"}), chunk({}, "stop")], release)
    wrapped = wrap_openai(clients.openai())
    stream = chat(wrapped)
    for c in stream:
        assert c.choices[0].delta.content == "Hel"
        break
    release.set()
    stream.close()
    span = fake.span()
    abandoned(span)
    assert span.attrs["gen_ai.response.model"] == "gpt-4o-2024"


def test_dropped_stream_ends_its_span(fake, clients):
    fake.reply = chat_stream()
    wrapped = wrap_openai(clients.openai())
    for _ in chat(wrapped):
        break
    chat(wrapped)  # never read
    gc.collect()
    first, second = fake.spans()
    abandoned(first)
    abandoned(second)


@pytest.mark.asyncio
async def test_dropped_async_stream_ends_its_span(fake, clients):
    fake.reply = chat_stream()
    wrapped = wrap_openai(clients.aopenai())

    async def read_one():
        async for _ in await chat(wrapped):
            break

    await read_one()
    for _ in range(3):
        gc.collect()
        await asyncio.sleep(0.05)
    abandoned(fake.span())


def test_abandoned_helpers(fake, clients):
    fake.reply = typed_stream(message_events())
    wrapped = wrap_anthropic(clients.anthropic())
    with wrapped.messages.stream(model="c", max_tokens=10, messages=MESSAGES) as stream:
        for _ in stream:
            break
    with claude(wrapped, stream=True) as raw:
        next(raw)
    for span in fake.spans():
        abandoned(span)
        # message_start carries a provisional output_tokens
        assert span.attrs["gen_ai.usage.input_tokens"] == 10
    assert len(fake.spans()) == 2


def test_generator_closed_early(fake, clients):
    fake.reply = typed_stream(message_events())
    wrapped = wrap_anthropic(clients.anthropic())

    def text():
        with wrapped.messages.stream(model="c", max_tokens=10, messages=MESSAGES) as stream:
            yield from stream.text_stream

    generator = text()
    assert next(generator) == "Hel"
    generator.close()
    abandoned(fake.span())


@pytest.mark.asyncio
async def test_async_context_manager_left_early(fake, clients):
    fake.reply = typed_stream(message_events())
    wrapped = wrap_anthropic(clients.aanthropic())
    async with wrapped.messages.stream(model="c", max_tokens=10, messages=MESSAGES) as stream:
        async for _ in stream:
            break
    abandoned(fake.span())


@pytest.mark.parametrize("streaming", [True, False])
@pytest.mark.asyncio
async def test_cancelled_before_the_answer(fake, clients, streaming):
    release = threading.Event()
    fake.reply = lambda h, b: release.wait(5)
    wrapped = wrap_openai(clients.aopenai())
    task = asyncio.ensure_future(
        wrapped.chat.completions.create(model="m", messages=MESSAGES, stream=streaming)
    )
    while not fake.requests:
        await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    release.set()
    span = fake.span()
    if streaming:
        abandoned(span)
    else:
        assert span.status == 2
        assert span.attrs["error.type"] == "CancelledError"


def cut_after(*events, named=False):
    def reply(h, body):
        h.open_sse()
        for e in events:
            h.event(e, e.get("type") if named else None)
        h.cut()

    return reply


def test_stream_that_is_cut(fake, clients):
    fake.reply = cut_after(chunk({"content": "Hel"}))
    # newer clients raise their own connection error, older ones let httpx's through
    with pytest.raises(Exception) as first_caught:  # noqa: PT011
        list(chat(wrap_openai(clients.openai())))
    fake.reply = cut_after(*message_events()[:3], named=True)
    wrapped = wrap_anthropic(clients.anthropic())
    manager = wrapped.messages.stream(model="c", max_tokens=10, messages=MESSAGES)
    with pytest.raises(Exception) as caught, manager as stream:  # noqa: PT011
        stream.until_done()
    first, second = fake.spans()
    assert first.status == 2
    assert first.attrs["error.type"] == type(first_caught.value).__name__
    assert first.attrs["gen_ai.response.id"] == "chatcmpl-1"
    assert second.attrs["error.type"] == type(caught.value).__name__


@pytest.mark.asyncio
async def test_error_event_midway(fake, clients):
    error = {"type": "error", "error": {"type": "overloaded_error", "message": "busy"}}
    fake.reply = typed_stream([*message_events()[:3], error])
    wrapped = wrap_anthropic(clients.aanthropic())
    with pytest.raises(anthropic.APIStatusError) as caught:
        async with wrapped.messages.stream(model="c", max_tokens=10, messages=MESSAGES) as stream:
            await stream.until_done()
    span = fake.span()
    assert span.status == 2
    assert span.attrs["error.type"] == type(caught.value).__name__
    assert "gen_ai.usage.output_tokens" not in span.attrs


def test_failed_responses_stream(fake, clients):
    events = response_events()[:4]
    events.append(
        {
            "type": "error",
            "code": "server_error",
            "message": "x",
            "param": None,
            "sequence_number": 4,
        }
    )
    fake.reply = typed_stream(events)
    list(wrap_openai(clients.openai()).responses.create(model="g", input="hi", stream=True))
    span = fake.span()
    assert span.status == 2
    assert span.attrs["error.type"] == "server_error"
