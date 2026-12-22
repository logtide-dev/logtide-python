"""A01, A05, A07, A11, A13."""

from __future__ import annotations

import inspect

import anthropic
import openai
import pytest
from openai.types.chat import ChatCompletion
from pydantic import BaseModel

from logtide_sdk.ai import wrap_anthropic, wrap_openai
from tests.ai.fake import (
    MESSAGES,
    anthropic_reply,
    completion,
    embeddings_reply,
    error_reply,
    message,
    message_events,
    openai_chat_reply,
    response,
    responses_reply,
    typed_stream,
)

CLIENT = 3


def test_plain_chat_call(fake, clients):
    fake.reply = openai_chat_reply()
    original = clients.openai()
    wrapped = wrap_openai(original)

    result = wrapped.chat.completions.create(model="gpt-4o", messages=MESSAGES)

    assert result == original.chat.completions.create(model="gpt-4o", messages=MESSAGES)
    assert isinstance(wrapped, openai.OpenAI)
    assert isinstance(result, ChatCompletion)
    span = fake.span()
    assert span.name == "chat gpt-4o"
    assert span.kind == CLIENT
    assert span.status != 2
    assert span.parent == ""
    assert span.attrs == {
        "gen_ai.operation.name": "chat",
        "gen_ai.provider.name": "openai",
        "gen_ai.request.model": "gpt-4o",
        "gen_ai.response.model": "gpt-4o-2024",
        "gen_ai.response.id": "chatcmpl-1",
        "gen_ai.response.finish_reasons": ["stop"],
        "gen_ai.usage.input_tokens": 10,
        "gen_ai.usage.output_tokens": 3,
    }


async def _async_chat(client):
    return await client.chat.completions.create(model="gpt-4o", messages=MESSAGES)


@pytest.mark.asyncio
async def test_plain_async_calls(fake, clients):
    fake.reply = openai_chat_reply()
    wrapped = wrap_openai(clients.aopenai())
    result = await _async_chat(wrapped)
    assert isinstance(wrapped, openai.AsyncOpenAI)
    assert result.choices[0].message.content == "Hello"

    fake.reply = lambda h, b: h.json(message())
    assert (
        await wrap_anthropic(clients.aanthropic()).messages.create(
            model="claude-x", max_tokens=10, messages=MESSAGES
        )
    ).content[0].text == "Hello"
    assert [s.name for s in fake.spans()] == ["chat gpt-4o", "chat claude-x"]


def test_anthropic_create_and_beta_create(fake, clients):
    fake.reply = lambda h, b: h.json(message())
    wrapped = wrap_anthropic(clients.anthropic())
    wrapped.messages.create(model="claude-x", max_tokens=10, messages=MESSAGES)
    wrapped.beta.messages.create(model="claude-x", max_tokens=10, messages=MESSAGES)
    first, second = fake.spans()
    assert first.attrs == second.attrs
    assert first.attrs["gen_ai.provider.name"] == "anthropic"
    assert first.attrs["gen_ai.response.finish_reasons"] == ["end_turn"]


def test_responses(fake, clients):
    fake.reply = responses_reply()
    wrap_openai(clients.openai()).responses.create(model="gpt-5", input="hi")
    span = fake.span()
    assert span.attrs["gen_ai.response.finish_reasons"] == ["completed"]
    assert span.attrs["gen_ai.response.id"] == "resp_1"
    assert span.attrs["gen_ai.usage.input_tokens"] == 10


def test_incomplete_and_failed_responses(fake, clients):
    wrapped = wrap_openai(clients.openai())
    fake.reply = lambda h, b: h.json(
        response(status="incomplete", incomplete_details={"reason": "max_output_tokens"})
    )
    wrapped.responses.create(model="gpt-5", input="hi")
    fake.reply = lambda h, b: h.json(
        response(status="failed", error={"code": "server_error", "message": "x"})
    )
    wrapped.responses.create(model="gpt-5", input="hi")
    incomplete, failed = fake.spans()
    assert incomplete.attrs["gen_ai.response.finish_reasons"] == ["max_output_tokens"]
    assert failed.status == 2
    assert failed.attrs["error.type"] == "server_error"


def test_original_client_is_not_modified_and_clones_stay_wrapped(fake, clients):
    fake.reply = openai_chat_reply()
    original = clients.openai()
    wrapped = wrap_openai(original, provider="groq")
    original.chat.completions.create(model="gpt-4o", messages=MESSAGES)
    assert fake.spans() == []

    rewrapped = wrap_openai(wrapped, provider="other")
    rewrapped.chat.completions.create(model="a", messages=MESSAGES)
    wrapped.with_options(timeout=5).chat.completions.create(model="b", messages=MESSAGES)
    wrapped.copy().chat.completions.create(model="c", messages=MESSAGES)
    assert [s.attrs["gen_ai.provider.name"] for s in fake.spans()] == ["other", "groq", "groq"]


def test_raw_and_streaming_response_access(fake, clients):
    fake.reply = openai_chat_reply()
    wrapped = wrap_openai(clients.openai())
    raw = wrapped.chat.completions.with_raw_response.create(model="a", messages=MESSAGES)
    assert raw.headers["x-request-id"] == "req_1"
    assert raw.parse().id == "chatcmpl-1"
    with wrapped.chat.completions.with_streaming_response.create(
        model="b", messages=MESSAGES
    ) as lazy:
        assert not lazy.is_closed
        assert lazy.parse().id == "chatcmpl-1"
    with wrapped.with_streaming_response.chat.completions.create(
        model="c", messages=MESSAGES
    ) as untouched:
        assert not untouched.http_response.is_stream_consumed
    with wrapped.chat.completions.with_streaming_response.create(
        model="d", messages=MESSAGES
    ) as lines:
        assert list(lines.iter_lines())
    spans = fake.spans()
    assert [s.attrs["gen_ai.request.model"] for s in spans] == ["a", "b", "c", "d"]
    assert spans[0].attrs["gen_ai.usage.output_tokens"] == 3
    assert spans[1].attrs["gen_ai.usage.output_tokens"] == 3
    assert "gen_ai.usage.output_tokens" not in spans[2].attrs


@pytest.mark.asyncio
async def test_async_raw_and_streaming_response_access(fake, clients):
    fake.reply = openai_chat_reply()
    wrapped = wrap_openai(clients.aopenai())
    raw = await wrapped.chat.completions.with_raw_response.create(model="a", messages=MESSAGES)
    assert raw.parse().id == "chatcmpl-1"
    async with wrapped.chat.completions.with_streaming_response.create(
        model="b", messages=MESSAGES
    ) as lazy:
        assert (await lazy.parse()).id == "chatcmpl-1"
    first, second = fake.spans()
    assert first.attrs["gen_ai.usage.output_tokens"] == 3
    assert second.attrs["gen_ai.usage.output_tokens"] == 3


class Answer(BaseModel):
    text: str


def test_parse_helpers_return_typed_results(fake, clients):
    body = completion()
    body["choices"][0]["message"]["content"] = '{"text": "Hello"}'
    fake.reply = lambda h, b: h.json(body)
    result = wrap_openai(clients.openai()).chat.completions.parse(
        model="gpt-4o", messages=MESSAGES, response_format=Answer
    )
    assert isinstance(result.choices[0].message.parsed, Answer)
    assert fake.span().attrs["gen_ai.usage.output_tokens"] == 3


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.asyncio
async def test_provider_error_reaches_the_caller(fake, clients, asynchronous):
    fake.reply = error_reply()
    with pytest.raises(openai.BadRequestError) as caught:  # noqa: PT012
        if asynchronous:
            await _async_chat(wrap_openai(clients.aopenai()))
        else:
            wrap_openai(clients.openai()).chat.completions.create(model="m", messages=MESSAGES)
    assert len(fake.requests) == 1
    assert caught.value.status_code == 400
    span = fake.span()
    assert span.status == 2
    assert span.message == "BadRequestError"
    assert span.attrs["error.type"] == "BadRequestError"
    assert span.attrs["http.response.status_code"] == 400
    assert span.events == [("exception", {"exception.type": "BadRequestError"})]


def test_body_that_does_not_parse_is_an_error(fake, clients):
    def reply(h, body):
        h.send_response(200)
        h.send_header("content-type", "application/json")
        h.send_header("content-length", "3")
        h.end_headers()
        h.wfile.write(b"{{{")

    fake.reply = reply
    with pytest.raises(Exception) as caught:  # noqa: PT011
        wrap_openai(clients.openai()).chat.completions.create(model="m", messages=MESSAGES)
    assert fake.span().attrs["error.type"] == type(caught.value).__name__


def test_anthropic_cached_tokens_are_added(fake, clients):
    cache = {"cache_read_input_tokens": 100, "cache_creation_input_tokens": 20}
    wrapped = wrap_anthropic(clients.anthropic())
    fake.reply = lambda h, b: h.json(
        message(usage={"input_tokens": 10, "output_tokens": 3, **cache})
    )
    wrapped.messages.create(model="c", max_tokens=10, messages=MESSAGES)
    fake.reply = typed_stream(message_events(usage=cache))
    list(wrapped.messages.create(model="c", max_tokens=10, messages=MESSAGES, stream=True))
    for span in fake.spans():
        assert span.attrs["gen_ai.usage.input_tokens"] == 130
        assert span.attrs["gen_ai.usage.cache_read.input_tokens"] == 100
        assert span.attrs["gen_ai.usage.cache_write.input_tokens"] == 20


def test_openai_cached_tokens_are_not_added(fake, clients):
    usage = {
        "prompt_tokens": 10,
        "completion_tokens": 3,
        "total_tokens": 13,
        "prompt_tokens_details": {"cached_tokens": 8},
    }
    fake.reply = lambda h, b: h.json(completion(usage=usage))
    wrap_openai(clients.openai()).chat.completions.create(model="m", messages=MESSAGES)
    span = fake.span()
    assert span.attrs["gen_ai.usage.input_tokens"] == 10
    assert span.attrs["gen_ai.usage.cache_read.input_tokens"] == 8
    assert "gen_ai.usage.cache_write.input_tokens" not in span.attrs


def test_values_not_sent_are_left_out(fake, clients):
    fake.reply = lambda h, b: h.json(completion(usage=None))
    wrap_openai(clients.openai()).chat.completions.create(model="m", messages=MESSAGES)
    assert not [k for k in fake.span().attrs if k.startswith("gen_ai.usage")]


def test_embeddings(fake, clients):
    fake.reply = embeddings_reply
    result = wrap_openai(clients.openai(), capture_content=True).embeddings.create(
        model="embed", input="do not record me", encoding_format="float"
    )
    assert result.data[0].embedding == [0.5, 0.25]
    span = fake.span()
    assert span.name == "embeddings embed"
    assert span.attrs == {
        "gen_ai.operation.name": "embeddings",
        "gen_ai.provider.name": "openai",
        "gen_ai.request.model": "embed",
        "gen_ai.response.model": "embed-2026",
        "gen_ai.usage.input_tokens": 4,
    }


def test_uninitialised_sdk_changes_nothing(server, clients):
    server.reply = openai_chat_reply()
    wrapped = wrap_openai(clients.openai())
    assert wrapped.chat.completions.create(model="m", messages=MESSAGES).id == "chatcmpl-1"
    stream = wrapped.chat.completions.create(model="m", messages=MESSAGES, stream=True)
    assert type(stream) is openai.Stream
    assert len(list(stream)) == 4
    server.reply = lambda h, b: h.json(message())
    with pytest.raises(openai.NotFoundError):  # noqa: PT012
        server.reply = error_reply(status=404)
        wrapped.chat.completions.create(model="m", messages=MESSAGES)
    assert server.exports == []


def test_anthropic_iterations_are_summed(fake, clients):
    iterations = [
        {"type": "compaction", "input_tokens": 100, "output_tokens": 7},
        {
            "type": "message",
            "input_tokens": 10,
            "output_tokens": 3,
            "cache_read_input_tokens": 20,
            "cache_creation_input_tokens": 5,
        },
    ]
    usage = {"input_tokens": 10, "output_tokens": 3, "iterations": iterations}
    wrapped = wrap_anthropic(clients.anthropic())
    fake.reply = lambda h, b: h.json(message(usage=usage))
    wrapped.beta.messages.create(model="c", max_tokens=10, messages=MESSAGES)
    events = message_events()
    events[-2]["usage"] = {"output_tokens": 3, "iterations": iterations}
    fake.reply = typed_stream(events)
    list(wrapped.beta.messages.create(model="c", max_tokens=10, messages=MESSAGES, stream=True))
    for span in fake.spans():
        assert span.attrs["gen_ai.usage.input_tokens"] == 135
        assert span.attrs["gen_ai.usage.output_tokens"] == 10
        assert span.attrs["gen_ai.usage.cache_read.input_tokens"] == 20
        assert span.attrs["gen_ai.usage.cache_write.input_tokens"] == 5


def test_azure_client(fake, clients):
    fake.reply = openai_chat_reply()
    original = openai.AzureOpenAI(
        api_key="k", azure_endpoint=fake.url, api_version="2024-10-21", max_retries=0
    )
    wrapped = wrap_openai(original)
    wrapped.chat.completions.create(model="dep", messages=MESSAGES)
    assert isinstance(wrapped, openai.AzureOpenAI)
    assert fake.requests[0][0].startswith("/openai/deployments/dep/chat/completions")
    assert fake.span().name == "chat dep"


@pytest.mark.parametrize("provider", ["openai", "anthropic"])
def test_retries_are_one_span(fake, provider):
    attempts = []

    def reply(h, body):
        attempts.append(1)
        if len(attempts) > 1:
            h.json(completion() if provider == "openai" else message())
            return
        h.send_response(500)
        h.send_header("retry-after-ms", "1")
        h.send_header("content-length", "0")
        h.end_headers()

    fake.reply = reply
    if provider == "openai":
        client = wrap_openai(openai.OpenAI(api_key="k", base_url=fake.url + "/v1", max_retries=2))
        client.chat.completions.create(model="m", messages=MESSAGES)
    else:
        client = wrap_anthropic(anthropic.Anthropic(api_key="k", base_url=fake.url, max_retries=2))
        client.messages.create(model="m", max_tokens=10, messages=MESSAGES)
    assert len(attempts) == 2
    span = fake.span()
    assert span.status != 2
    assert "error.type" not in span.attrs


def own_spans_client(fake, **kw):
    if "open_telemetry" not in inspect.signature(anthropic.Anthropic).parameters:
        pytest.skip("this anthropic version has no spans of its own")
    return anthropic.Anthropic(api_key="k", base_url=fake.url, max_retries=0, **kw)


@pytest.mark.parametrize("streaming", [False, True])
def test_client_that_emits_its_own_spans(fake, streaming):
    fake.reply = anthropic_reply()

    def call(client):
        result = client.messages.create(
            model="m", max_tokens=10, messages=MESSAGES, stream=streaming
        )
        if streaming:
            list(result)

    both = own_spans_client(fake, open_telemetry={"tracer_provider": fake.provider})
    call(wrap_anthropic(both, keep_client_telemetry=True))
    assert len(fake.spans()) == 2
    fake.exports.clear()

    off = own_spans_client(fake, open_telemetry=False)
    call(wrap_anthropic(off))
    call(wrap_anthropic(both))
    call(wrap_anthropic(both, keep_client_telemetry=True).with_options(open_telemetry=False))
    assert [s.name for s in fake.spans()] == ["chat m"] * 3


def test_client_spans_turned_off_by_environment(fake, monkeypatch):
    monkeypatch.setenv("ANTHROPIC_OPEN_TELEMETRY", "false")
    client = own_spans_client(fake)
    assert client.open_telemetry["traces"]["enabled"] is False
