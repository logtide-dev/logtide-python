"""How to read OpenAI requests and responses. Never imports ``openai``."""

from __future__ import annotations

import re
from typing import Any

from logtide_sdk.ai._call import AiCall
from logtide_sdk.ai._content import (
    blob_part,
    get,
    items,
    parse_arguments,
    text_part,
    url_part,
)

PROVIDER = "openai"

# request path -> (operation, kind)
ENDPOINTS = {
    "/chat/completions": ("chat", "chat"),
    "/responses": ("chat", "responses"),
    "/embeddings": ("embeddings", "embeddings"),
}

# resources whose methods remember where they were called
RESOURCES = ("chat.completions", "responses", "embeddings", "beta.chat.completions")

_CODE = re.compile(r"[a-z0-9_]{1,64}")


def _part(block: Any) -> list[dict[str, Any]]:
    """A content part of the chat completions or responses API."""
    kind = get(block, "type")
    if kind in ("text", "input_text", "output_text"):
        return text_part(get(block, "text"))
    if kind == "refusal":
        return text_part(get(block, "refusal"))
    if kind == "image_url":
        return [url_part("image", get(get(block, "image_url"), "url"))]
    if kind == "input_image":
        url = get(block, "image_url")
        return [url_part("image", url) if url else {"type": "file", "modality": "image"}]
    if kind == "input_audio":
        audio = get(block, "input_audio")
        mime_type = f"audio/{get(audio, 'format')}"
        return [blob_part("audio", mime_type, get(audio, "data"))]
    if kind in ("file", "input_file"):
        data = get(get(block, "file"), "file_data") or get(block, "file_data")
        if isinstance(data, str):
            if data.startswith("data:"):
                return [url_part("file", data)]
            return [blob_part("file", None, data)]
        return [{"type": "uri" if get(block, "file_url") else "file", "modality": "file"}]
    return [{"type": str(kind)}]


def _parts(content: Any) -> list[dict[str, Any]]:
    if isinstance(content, str):
        return text_part(content)
    return [part for block in items(content) for part in _part(block)]


def _tool_call(id: Any, name: Any, arguments: Any) -> dict[str, Any]:
    return {"type": "tool_call", "id": id, "name": name, "arguments": parse_arguments(arguments)}


def _tool_response(id: Any, response: Any) -> dict[str, Any]:
    value = _parts(response) if isinstance(response, (list, tuple)) else parse_arguments(response)
    return {"type": "tool_call_response", "id": id, "response": value}


def _chat_message(message: Any, role: str | None = None) -> dict[str, Any]:
    role = str(get(message, "role") or role)
    content = get(message, "content")
    if role in ("tool", "function"):
        id = get(message, "tool_call_id") or get(message, "name")
        return {"role": role, "parts": [_tool_response(id, content)]}
    parts = _parts(content) + text_part(get(message, "refusal"))
    audio = get(message, "audio")
    if audio is not None:
        if get(audio, "data"):
            parts.append(blob_part("audio", None, get(audio, "data")))
            parts += text_part(get(audio, "transcript"))
        else:
            parts.append({"type": "file", "modality": "audio"})
    for call in items(get(message, "tool_calls")):
        function = get(call, "function") or get(call, "custom")
        arguments = get(function, "arguments")
        if arguments is None:
            arguments = get(function, "input")
        parts.append(_tool_call(get(call, "id"), get(function, "name"), arguments))
    legacy = get(message, "function_call")
    if legacy is not None:
        parts.append(_tool_call(None, get(legacy, "name"), get(legacy, "arguments")))
    return {"role": role, "parts": parts}


def _item(entry: Any) -> dict[str, Any]:
    """An item of the responses API input or output."""
    kind = get(entry, "type")
    if kind in (None, "message"):
        return {"role": str(get(entry, "role")), "parts": _parts(get(entry, "content"))}
    if kind in ("function_call", "custom_tool_call"):
        arguments = get(entry, "arguments")
        if arguments is None:
            arguments = get(entry, "input")
        call = _tool_call(get(entry, "call_id"), get(entry, "name"), arguments)
        return {"role": "assistant", "parts": [call]}
    if kind in ("function_call_output", "custom_tool_call_output"):
        response = _tool_response(get(entry, "call_id"), get(entry, "output"))
        return {"role": "tool", "parts": [response]}
    if kind == "reasoning":
        parts = [
            {"type": "reasoning", "content": get(summary, "text")}
            for summary in items(get(entry, "summary"))
            if get(summary, "text")
        ]
        return {"role": "assistant", "parts": parts}
    # other tools and references: only their kind
    return {"role": "assistant", "parts": [{"type": str(kind)}]}


def conversation(kind: str, body: dict[str, Any]) -> str | None:
    """The provider's own conversation id in the request."""
    value = body.get("conversation") if kind == "responses" else None
    value = value if isinstance(value, str) else get(value, "id")
    return value if isinstance(value, str) else None


def read_request(kind: str, body: dict[str, Any]) -> tuple[Any, Any]:
    """(system instructions, input messages), for content capture only."""
    if kind == "chat":
        return None, [_chat_message(m) for m in items(body.get("messages"))]
    if kind == "responses":
        input = body.get("input")
        if isinstance(input, str):
            messages = [{"role": "user", "parts": text_part(input)}]
        else:
            messages = [_item(entry) for entry in items(input)]
        return text_part(body.get("instructions")), messages
    return None, None


def _usage(call: AiCall, usage: Any, input: str, output: str, details: str) -> None:
    if usage is None:
        return
    cached = get(usage, details)
    # OpenAI counts cached tokens inside the input tokens: nothing to add
    call.record_usage(
        input_tokens=get(usage, input),
        output_tokens=get(usage, output),
        cache_read_input_tokens=get(cached, "cached_tokens"),
        cache_write_input_tokens=get(cached, "cache_write_tokens"),
    )


def read_response(call: AiCall, kind: str, data: Any) -> None:
    if kind == "embeddings":
        call.record_usage(input_tokens=get(get(data, "usage"), "prompt_tokens"))
        call.record_response(model=get(data, "model"))
    elif kind == "chat":
        _read_chat(call, data)
    else:
        _read_responses(call, data)


def _read_chat(call: AiCall, data: Any) -> None:
    _usage(call, get(data, "usage"), "prompt_tokens", "completion_tokens", "prompt_tokens_details")
    choices = items(get(data, "choices"))
    outputs = []
    if call.capture_content:
        for choice in choices:
            message = get(choice, "message")
            if message is None:
                continue
            out = _chat_message(message, "assistant")
            if out["parts"]:
                reason = get(choice, "finish_reason")
                outputs.append({**out, **({"finish_reason": reason} if reason else {})})
    call.record_response(
        model=get(data, "model"),
        id=get(data, "id"),
        finish_reasons=[get(choice, "finish_reason") for choice in choices],
        output_messages=outputs,
    )


def _read_responses(call: AiCall, data: Any) -> None:
    _usage(call, get(data, "usage"), "input_tokens", "output_tokens", "input_tokens_details")
    # the API has no finish reason: an incomplete answer says why
    status = get(data, "status")
    reason = None
    if status == "incomplete":
        reason = get(get(data, "incomplete_details"), "reason") or status
    elif status == "completed":
        reason = status
    outputs = []
    if call.capture_content:
        parts = [p for entry in items(get(data, "output")) for p in _item(entry)["parts"]]
        if parts:
            extra = {"finish_reason": reason} if reason else {}
            outputs.append({"role": "assistant", "parts": parts, **extra})
    call.record_response(
        model=get(data, "model"),
        id=get(data, "id"),
        finish_reasons=[reason],
        output_messages=outputs,
    )
    # a failure the API reports inside a successful answer
    error = get(data, "error")
    if status == "failed" or error is not None:
        code = get(error, "code")
        # only something that looks like a code: longer text could be anything
        is_code = isinstance(code, str) and _CODE.fullmatch(code)
        message = get(error, "message")
        details = {}
        if call.capture_content and isinstance(message, str):
            details["exception.message"] = message
        call.fail(code if is_code else "response_failed", details)


class ChatStream:
    """Collects chat chunks into the shape of a completion."""

    def __init__(self, capture_content: bool) -> None:
        self._capture = capture_content
        self._data: dict[str, Any] = {}
        self._choices: dict[int, dict[str, Any]] = {}

    def add(self, chunk: Any) -> None:
        for key in ("id", "model", "usage"):
            if get(chunk, key):
                self._data[key] = get(chunk, key)
        for piece in items(get(chunk, "choices")):
            index = get(piece, "index") or 0
            choice = self._choices.setdefault(index, {"message": {"role": "assistant"}})
            if get(piece, "finish_reason"):
                choice["finish_reason"] = get(piece, "finish_reason")
            delta = get(piece, "delta")
            if self._capture and delta is not None:
                self._add_delta(choice["message"], delta)

    @staticmethod
    def _add_delta(message: dict[str, Any], delta: Any) -> None:
        for key in ("content", "refusal"):
            if get(delta, key):
                message[key] = message.get(key, "") + get(delta, key)
        for piece in items(get(delta, "tool_calls")):
            tools = message.setdefault("tool_calls", [])
            index = get(piece, "index") or 0
            while len(tools) <= index:
                tools.append({"function": {"arguments": ""}})
            tool = tools[index]
            if get(piece, "id"):
                tool["id"] = get(piece, "id")
            function = get(piece, "function")
            if get(function, "name"):
                tool["function"]["name"] = get(function, "name")
            tool["function"]["arguments"] += get(function, "arguments") or ""

    def result(self) -> dict[str, Any]:
        return {**self._data, "choices": [self._choices[i] for i in sorted(self._choices)]}


class ResponsesStream:
    """Keeps the last response object, and the output items for content."""

    def __init__(self, capture_content: bool) -> None:
        self._capture = capture_content
        self._response: Any = None
        self._error: Any = None
        self._items: dict[int, dict[str, Any]] = {}

    def add(self, event: Any) -> None:
        kind = get(event, "type")
        if get(event, "response") is not None:
            self._response = get(event, "response")
        elif kind == "error":
            self._error = event
        elif kind is None and get(event, "event") == "error":
            # older clients hand the error event over wrapped instead of typed
            self._error = get(event, "data")
        if not self._capture:
            return
        index = get(event, "output_index")
        if kind in ("response.output_item.added", "response.output_item.done"):
            # copied now: the client's helpers build on the objects they receive
            self._items[index] = _item(get(event, "item"))
        elif kind in ("response.output_text.delta", "response.refusal.delta"):
            entry = self._items.setdefault(index, {"role": "assistant", "parts": []})
            parts = entry["parts"]
            if not parts or parts[-1]["type"] != "text":
                parts.append({"type": "text", "content": ""})
            parts[-1]["content"] += get(event, "delta") or ""

    def result(self) -> dict[str, Any]:
        response = self._response
        keys = ("id", "model", "status", "usage", "error", "incomplete_details", "output")
        data = {key: get(response, key) for key in keys}
        if self._error is not None:
            data.update(status="failed", error=self._error)
        if not data["output"]:
            # an unfinished response: what arrived item by item
            data["output"] = [
                {"type": "message", "role": "assistant", "content": _as_content(entry["parts"])}
                for _, entry in sorted(self._items.items())
            ]
        return data


def _as_content(parts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{"type": "text", "text": p["content"]} for p in parts if p["type"] == "text"]


def stream_reader(kind: str, capture_content: bool) -> ChatStream | ResponsesStream:
    return ChatStream(capture_content) if kind == "chat" else ResponsesStream(capture_content)
