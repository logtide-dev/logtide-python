"""How to read Anthropic requests and responses. Never imports ``anthropic``."""

from __future__ import annotations

from typing import Any

from logtide_sdk.ai._call import AiCall
from logtide_sdk.ai._content import blob_part, get, items, parse_arguments, text_part

PROVIDER = "anthropic"

# request path -> (operation, kind)
ENDPOINTS = {"/v1/messages": ("chat", "messages")}

# resources whose methods remember where they were called
RESOURCES = ("messages", "beta.messages")


def _file(modality: str, source: Any) -> dict[str, Any]:
    """An image or document block."""
    kind = get(source, "type")
    if kind == "base64":
        return blob_part(modality, get(source, "media_type"), get(source, "data"))
    if kind == "text":
        part = blob_part(modality, get(source, "media_type"), None)
        return {**part, "size": len(str(get(source, "data")).encode("utf-8", "replace"))}
    if kind == "url":
        return {"type": "uri", "modality": modality}
    if kind == "file":
        return {"type": "file", "modality": modality}
    return {"type": "blob", "modality": modality}


def _part(block: Any) -> list[dict[str, Any]]:
    kind = get(block, "type")
    if kind == "text":
        return text_part(get(block, "text"))
    if kind == "thinking":
        thinking = get(block, "thinking")
        return [{"type": "reasoning", "content": thinking}] if thinking else []
    if kind in ("tool_use", "server_tool_use", "mcp_tool_use"):
        return [
            {
                "type": "tool_call",
                "id": get(block, "id"),
                "name": get(block, "name"),
                "arguments": parse_arguments(get(block, "input")),
            }
        ]
    if kind in ("tool_result", "mcp_tool_result"):
        content = get(block, "content")
        response = (
            _parts(content) if isinstance(content, (list, tuple)) else parse_arguments(content)
        )
        return [
            {"type": "tool_call_response", "id": get(block, "tool_use_id"), "response": response}
        ]
    if kind in ("image", "document"):
        return [_file(kind, get(block, "source"))]
    # redacted thinking, server tool results, search results: only their kind
    return [{"type": str(kind)}]


def _parts(content: Any) -> list[dict[str, Any]]:
    if isinstance(content, str):
        return text_part(content)
    return [part for block in items(content) for part in _part(block)]


def conversation(kind: str, body: dict[str, Any]) -> str | None:
    """The messages API has no conversation id of its own."""
    return None


def read_request(kind: str, body: dict[str, Any]) -> tuple[Any, Any]:
    """(system instructions, input messages), for content capture only."""
    messages = [
        {"role": str(get(m, "role")), "parts": _parts(get(m, "content"))}
        for m in items(body.get("messages"))
    ]
    return _parts(body.get("system")), messages


def _total(entries: list[Any], key: str) -> int | None:
    values = [get(entry, key) for entry in entries]
    present = [value for value in values if isinstance(value, int)]
    return sum(present) if present else None


def read_response(call: AiCall, kind: str, data: Any) -> None:
    usage = get(data, "usage")
    if usage is not None:
        # with server side loops the top level counts only part of what is billed
        entries = items(get(usage, "iterations")) or [usage]
        read = _total(entries, "cache_read_input_tokens")
        creation = _total(entries, "cache_creation_input_tokens")
        input_tokens = _total(entries, "input_tokens")
        call.record_usage(
            # Anthropic counts cached tokens apart from ``input_tokens``
            input_tokens=None
            if input_tokens is None
            else input_tokens + (read or 0) + (creation or 0),
            output_tokens=_total(entries, "output_tokens"),
            cache_read_input_tokens=read,
            cache_write_input_tokens=creation,
        )
    reason = get(data, "stop_reason")
    outputs = []
    if call.capture_content:
        parts = _parts(get(data, "content"))
        if parts:
            extra = {"finish_reason": reason} if reason else {}
            outputs.append({"role": "assistant", "parts": parts, **extra})
    call.record_response(
        model=get(data, "model"),
        id=get(data, "id"),
        finish_reasons=[reason],
        output_messages=outputs,
    )


_USAGE = (
    "input_tokens",
    "output_tokens",
    "cache_read_input_tokens",
    "cache_creation_input_tokens",
    "iterations",
)
# confirmed by message_delta only
_PROVISIONAL = ("output_tokens", "iterations")
_BLOCK = ("type", "id", "name", "text", "thinking", "input")
_DELTAS = {"text_delta": "text", "thinking_delta": "thinking", "input_json_delta": "partial_json"}


class MessagesStream:
    """Collects events into the shape of a message.

    Everything is copied: the client's MessageStream grows the objects it gets.
    """

    def __init__(self, capture_content: bool) -> None:
        self._capture = capture_content
        self._data: dict[str, Any] = {"usage": {}}
        self._blocks: dict[int, dict[str, Any]] = {}

    def _add_usage(self, usage: Any, keys: tuple[str, ...] = _USAGE) -> None:
        for key in keys:
            if get(usage, key) is not None:
                self._data["usage"][key] = get(usage, key)

    def add(self, event: Any) -> None:
        kind = get(event, "type")
        if kind == "message_start":
            message = get(event, "message")
            self._data.update(id=get(message, "id"), model=get(message, "model"))
            confirmed = tuple(k for k in _USAGE if k not in _PROVISIONAL)
            self._add_usage(get(message, "usage"), confirmed)
        elif kind == "message_delta":
            reason = get(get(event, "delta"), "stop_reason")
            if reason:
                self._data["stop_reason"] = reason
            self._add_usage(get(event, "usage"))
        elif not self._capture:
            return
        elif kind == "content_block_start":
            block = get(event, "content_block")
            self._blocks[get(event, "index")] = {key: get(block, key) for key in _BLOCK}
        elif kind == "content_block_delta":
            self._add_delta(self._blocks.get(get(event, "index")), get(event, "delta"))

    @staticmethod
    def _add_delta(block: dict[str, Any] | None, delta: Any) -> None:
        field = _DELTAS.get(get(delta, "type"))
        if block is None or field is None:
            return
        block[field] = (block.get(field) or "") + (get(delta, field) or "")

    def result(self) -> dict[str, Any]:
        content = [
            {**block, "input": block["partial_json"]} if block.get("partial_json") else block
            for _, block in sorted(self._blocks.items())
        ]
        return {**self._data, "content": content}


def stream_reader(kind: str, capture_content: bool) -> MessagesStream:
    return MessagesStream(capture_content)
