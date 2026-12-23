"""A06, A08, A09."""

from __future__ import annotations

import base64
import json

import openai
import pytest

from logtide_sdk.ai import start_ai_call, wrap_anthropic, wrap_openai
from tests.ai.fake import (
    MARKER,
    anthropic_reply,
    chat_stream,
    chunk,
    completion,
    error_reply,
    message_events,
    response,
    response_events,
    typed_stream,
)

PNG = base64.b64encode(b"x" * 300).decode()
URL = "https://files.example.test/private.png"

TOOL_CALL = {
    "id": "call_1",
    "type": "function",
    "function": {"name": "lookup", "arguments": json.dumps({"q": MARKER})},
}
TOOL_USE = {"type": "tool_use", "id": "toolu_1", "name": "lookup", "input": {"q": MARKER}}


def openai_messages():
    return [
        {"role": "system", "content": f"system {MARKER}"},
        {
            "role": "user",
            "content": [
                {"type": "text", "text": f"prompt {MARKER}"},
                {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{PNG}"}},
                {"type": "image_url", "image_url": {"url": URL}},
            ],
        },
        {"role": "assistant", "content": None, "tool_calls": [TOOL_CALL]},
        {"role": "tool", "tool_call_id": "call_1", "content": f"result {MARKER}"},
    ]


def anthropic_messages():
    nested = [
        {"type": "text", "text": f"result {MARKER}"},
        {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": PNG}},
        {"type": "image", "source": {"type": "url", "url": URL}},
        {
            "type": "document",
            "source": {
                "type": "content",
                "content": [{"type": "image", "source": {"type": "url", "url": URL}}],
            },
        },
        {"type": "search_result", "source": URL, "title": "t", "content": []},
    ]
    return [
        {"role": "user", "content": f"prompt {MARKER}"},
        {"role": "assistant", "content": [TOOL_USE]},
        {
            "role": "user",
            "content": [{"type": "tool_result", "tool_use_id": "toolu_1", "content": nested}],
        },
    ]


def tool_reply():
    body = completion()
    body["choices"][0]["message"] = {
        "role": "assistant",
        "content": f"answer {MARKER}",
        "tool_calls": [TOOL_CALL],
    }
    body["choices"][0]["finish_reason"] = "tool_calls"
    return lambda h, b: h.json(body)


def tool_chunks():
    start = {"index": 0, "id": "call_1", "type": "function"}
    start["function"] = {"name": "lookup", "arguments": '{"q": '}
    rest = {"index": 0, "function": {"arguments": f'"{MARKER}"}}'}}
    return chat_stream(
        chunk({"role": "assistant", "content": f"answer {MARKER}", "tool_calls": [start]}),
        chunk({"tool_calls": [rest]}),
        chunk({}, "tool_calls"),
    )


def run_everything(fake, clients, capture):
    oai = wrap_openai(clients.openai(), capture_content=capture)
    ant = wrap_anthropic(clients.anthropic(), capture_content=capture)
    fake.reply = tool_reply()
    oai.chat.completions.create(model="m", messages=openai_messages())
    fake.reply = tool_chunks()
    list(oai.chat.completions.create(model="m", messages=openai_messages(), stream=True))
    content = [{"type": "text", "text": f"answer {MARKER}"}, TOOL_USE]
    fake.reply = anthropic_reply(content, "tool_use")
    kwargs = {"model": "c", "max_tokens": 9, "system": f"system {MARKER}"}
    ant.messages.create(messages=anthropic_messages(), **kwargs)
    with ant.messages.stream(messages=anthropic_messages(), **kwargs) as stream:
        stream.until_done()
    fake.reply = lambda h, b: h.json(response())
    oai.responses.create(
        model="g",
        instructions=f"system {MARKER}",
        input=[
            {
                "role": "user",
                "content": [
                    {"type": "input_text", "text": f"prompt {MARKER}"},
                    {"type": "input_image", "image_url": URL, "detail": "auto"},
                    {"type": "input_file", "file_url": URL},
                ],
            },
            {
                "type": "function_call_output",
                "call_id": "c1",
                "output": [
                    {"type": "input_image", "image_url": f"data:image/png;base64,{PNG}"},
                    {"type": "input_file", "file_data": PNG, "filename": f"{MARKER}.pdf"},
                    {"type": "input_image", "image_url": URL},
                ],
            },
        ],
    )


def test_tool_calls_are_recorded(fake, clients):
    run_everything(fake, clients, False)
    reasons = [s.attrs["gen_ai.response.finish_reasons"] for s in fake.spans()]
    assert reasons == [["tool_calls"], ["tool_calls"], ["tool_use"], ["tool_use"], ["completed"]]


def test_content_off_exports_no_content(fake, clients):
    run_everything(fake, clients, False)
    oai = wrap_openai(clients.openai())
    ant = wrap_anthropic(clients.anthropic())
    fake.reply = error_reply()
    with pytest.raises(openai.BadRequestError):
        oai.chat.completions.create(model="m", messages=openai_messages())
    midway = {"error": {"message": f"bad {MARKER}", "code": MARKER}}
    fake.reply = chat_stream(chunk({"content": MARKER}), midway)
    with pytest.raises(openai.APIError):
        list(oai.chat.completions.create(model="m", messages=openai_messages(), stream=True))
    error = {"type": "error", "error": {"type": MARKER, "message": MARKER}}
    fake.reply = typed_stream([*message_events()[:2], error])
    with pytest.raises(Exception, match=MARKER):
        list(
            ant.messages.create(model="c", max_tokens=9, messages=anthropic_messages(), stream=True)
        )
    fake.reply = lambda h, b: h.json(
        response(status="failed", error={"code": f"Not a code {MARKER}", "message": MARKER})
    )
    oai.responses.create(model="g", input=MARKER)
    with (  # noqa: PT012
        pytest.raises(ValueError, match=MARKER),
        start_ai_call(
            model="m",
            input_messages=[{"role": "user", "parts": [{"type": "text", "content": MARKER}]}],
            system_instructions=[{"type": "text", "content": MARKER}],
            tool_arguments=MARKER,
        ) as handle,
    ):
        handle.record_response(
            output_messages=[{"role": "assistant", "parts": []}], tool_result=MARKER
        )
        raise ValueError(MARKER)
    exported = fake.raw_export()
    assert len(fake.spans()) == 10
    assert MARKER.encode() not in exported
    assert URL.encode() not in exported
    assert PNG[:40].encode() not in exported


def test_content_on(fake, clients):
    run_everything(fake, clients, True)
    exported = fake.raw_export()
    assert URL.encode() not in exported
    assert PNG[:40].encode() not in exported
    chat, streamed, claude, claude_streamed, responses = fake.spans()

    for span in (chat, streamed):
        sent = span.json("gen_ai.input.messages")
        assert sent[0] == {
            "role": "system",
            "parts": [{"type": "text", "content": f"system {MARKER}"}],
        }
        assert sent[1]["parts"][1] == {
            "type": "blob",
            "modality": "image",
            "mime_type": "image/png",
            "size": 300,
        }
        assert sent[1]["parts"][2] == {"type": "uri", "modality": "image"}
        assert sent[2]["parts"][0]["arguments"] == {"q": MARKER}
        assert sent[3]["parts"][0]["type"] == "tool_call_response"
        answer = span.json("gen_ai.output.messages")
        assert answer == [
            {
                "role": "assistant",
                "parts": [
                    {"type": "text", "content": f"answer {MARKER}"},
                    {
                        "type": "tool_call",
                        "id": "call_1",
                        "name": "lookup",
                        "arguments": {"q": MARKER},
                    },
                ],
                "finish_reason": "tool_calls",
            }
        ]

    for span in (claude, claude_streamed):
        assert span.json("gen_ai.system_instructions") == [
            {"type": "text", "content": f"system {MARKER}"}
        ]
        result = span.json("gen_ai.input.messages")[2]["parts"][0]["response"]
        assert result[0]["content"] == f"result {MARKER}"
        assert result[1] == {
            "type": "blob",
            "modality": "image",
            "mime_type": "image/png",
            "size": 300,
        }
        assert result[2] == {"type": "uri", "modality": "image"}
        assert span.json("gen_ai.output.messages")[0]["parts"] == [
            {"type": "text", "content": f"answer {MARKER}"},
            {"type": "tool_call", "id": "toolu_1", "name": "lookup", "arguments": {"q": MARKER}},
        ]

    assert responses.json("gen_ai.output.messages")[0]["parts"][0]["content"] == "Hello"
    assert responses.json("gen_ai.system_instructions")[0]["content"] == f"system {MARKER}"


def test_content_stays_under_the_limit(fake, clients):
    fake.reply = lambda h, b: h.json(completion())
    wrapped = wrap_openai(clients.openai(), capture_content=True)
    many = [{"role": "user", "content": f"{i} " + "a" * 500} for i in range(60)]
    wrapped.chat.completions.create(model="m", messages=many)
    wrapped.chat.completions.create(model="m", messages=[{"role": "user", "content": "é" * 50_000}])
    first, second = fake.spans()
    kept = first.json("gen_ai.input.messages")
    assert len(first.attrs["gen_ai.input.messages"]) <= 10_240
    assert "earlier messages omitted" in kept[0]["parts"][0]["content"]
    assert kept[-1]["parts"][0]["content"].startswith("59 ")
    assert len(second.attrs["gen_ai.input.messages"]) <= 10_240
    assert second.json("gen_ai.input.messages")[0]["parts"][0]["content"].startswith("é")


def test_abandoned_stream_keeps_what_was_received(fake, clients):
    fake.reply = chat_stream()
    with wrap_openai(clients.openai(), capture_content=True).chat.completions.create(
        model="m", messages=[{"role": "user", "content": "hi"}], stream=True
    ) as stream:
        next(stream)
    assert fake.span().json("gen_ai.output.messages")[0]["parts"][0]["content"] == "Hel"


def test_manual_content_and_error_with_content_on(fake):
    with (  # noqa: PT012
        pytest.raises(ValueError, match="why"),
        start_ai_call(
            operation="execute_tool",
            tool_name="t",
            capture_content=True,
            tool_arguments={"url": URL, "file": b"12345"},
        ) as handle,
    ):
        handle.record_response(tool_result=[f"data:image/png;base64,{PNG}"])
        raise ValueError("why")
    with start_ai_call(
        model="m",
        capture_content=True,
        input_messages=[
            {
                "role": "user",
                "parts": [
                    {"type": "blob", "modality": "image", "content": PNG},
                    {"type": "uri", "modality": "image", "uri": URL},
                ],
            }
        ],
    ):
        pass
    tool, chat = fake.spans()
    assert tool.message == "why"
    assert tool.events[0][1]["exception.message"] == "why"
    assert "exception.stacktrace" in tool.events[0][1]
    arguments = tool.json("gen_ai.tool.call.arguments")
    assert arguments == {"url": URL, "file": {"type": "blob", "modality": "file", "size": 5}}
    assert tool.json("gen_ai.tool.call.result") == [
        {"type": "blob", "modality": "file", "mime_type": "image/png", "size": 300}
    ]
    assert chat.json("gen_ai.input.messages")[0]["parts"] == [
        {"type": "blob", "modality": "image", "size": 300},
        {"type": "uri", "modality": "image"},
    ]
    # the uri part lost its link; the tool argument is ordinary data and keeps it
    assert URL not in chat.attrs["gen_ai.input.messages"]
    assert PNG[:40].encode() not in fake.raw_export()


def test_urls_in_text_stay_and_urls_of_parts_go(fake, clients):
    fake.reply = lambda h, b: h.json(completion())
    link = "https://docs.example.test/page"
    parts_in_json = json.dumps(
        {
            "found": [
                {"type": "image_url", "image_url": {"url": URL}},
                {"type": "image", "source": {"type": "url", "url": URL}},
                {"type": "resource_link", "uri": URL, "name": "report"},
                {"type": "input_file", "file_url": URL},
                {"type": "input_image", "image_url": URL},
            ],
            "see": link,
        }
    )
    call = {**TOOL_CALL, "function": {"name": "lookup", "arguments": json.dumps({"url": link})}}
    wrap_openai(clients.openai(), capture_content=True).chat.completions.create(
        model="m",
        messages=[
            {"role": "user", "content": link},
            {"role": "user", "content": f"read {link} please"},
            {"role": "assistant", "content": None, "tool_calls": [call]},
            {"role": "tool", "tool_call_id": "call_1", "content": parts_in_json},
        ],
    )
    sent = fake.span().json("gen_ai.input.messages")
    assert sent[0]["parts"][0]["content"] == link
    assert sent[1]["parts"][0]["content"] == f"read {link} please"
    assert sent[2]["parts"][0]["arguments"] == {"url": link}
    assert sent[3]["parts"][0]["response"]["see"] == link
    assert URL.encode() not in fake.raw_export()


def test_abandoned_responses_and_messages_streams_keep_what_was_received(fake, clients):
    fake.reply = typed_stream(response_events())
    with wrap_openai(clients.openai(), capture_content=True).responses.create(
        model="g", input="hi", stream=True
    ) as stream:
        for event in stream:
            if event.type == "response.output_text.delta":
                break
    fake.reply = typed_stream(message_events([TOOL_USE]))
    with wrap_anthropic(clients.anthropic(), capture_content=True).messages.create(
        model="c", max_tokens=9, messages=[{"role": "user", "content": "hi"}], stream=True
    ) as events:
        for event in events:
            if event.type == "content_block_delta":
                break
    first, second = fake.spans()
    assert first.json("gen_ai.output.messages")[0]["parts"] == [{"type": "text", "content": "Hel"}]
    assert second.json("gen_ai.output.messages")[0]["parts"][0]["arguments"] == {"q": MARKER}
