"""Message content in the OpenTelemetry GenAI JSON shape.

Files become their type and size, the links of files, images and link parts are
removed at any depth (a URL written in ordinary text stays), and each attribute
is kept under a length limit while staying valid JSON. Nothing here runs unless
content capture is on.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

# the 10 KiB per field the SDK allows for log metadata
MAX_CONTENT_LENGTH = 10_240

_CUT = "...[truncated]"
# objects with one of these types are parts: their links are removed
_LINK_PARTS = frozenset(
    (
        "audio",
        "document",
        "file",
        "image",
        "image_url",
        "input_file",
        "input_image",
        "resource",
        "resource_link",
        "uri",
        "url",
        "video",
    )
)
_LINK_KEYS = frozenset(("file_url", "image_url", "uri", "url"))


def get(value: Any, key: str) -> Any:
    """A field of a request dict or of a response model."""
    if isinstance(value, Mapping):
        return value.get(key)
    return getattr(value, key, None)


def items(value: Any) -> list[Any]:
    # only real lists: reading a generator would take it away from the caller
    if not isinstance(value, (list, tuple)):
        return []
    return [entry for entry in value if entry is not None]


def text_part(content: Any) -> list[dict[str, Any]]:
    return [{"type": "text", "content": content}] if isinstance(content, str) and content else []


def parse_arguments(value: Any) -> Any:
    """Tool arguments and results often arrive as JSON text: store them as JSON."""
    if isinstance(value, str) and value.lstrip()[:1] in ("{", "["):
        try:
            return json.loads(value)
        except ValueError:
            pass
    return value


def _base64_size(data: str) -> int:
    return max(0, len(data) * 3 // 4 - (len(data) - len(data.rstrip("="))))


def blob_part(modality: str | None, mime_type: Any, data: Any) -> dict[str, Any]:
    """A file sent inline: its type and size, never its bytes."""
    part: dict[str, Any] = {"type": "blob"}
    if modality:
        part["modality"] = modality
    if isinstance(mime_type, str) and mime_type:
        part["mime_type"] = mime_type
    if isinstance(data, str):
        part["size"] = _base64_size(data)
    elif isinstance(data, (bytes, bytearray, memoryview)):
        part["size"] = len(data)
    return part


def url_part(modality: str | None, url: Any) -> dict[str, Any]:
    """A ``data:`` URL becomes a blob; any other URL is left out."""
    if isinstance(url, str) and url.startswith("data:"):
        header, _, data = url[5:].partition(",")
        mime_type = header.split(";")[0]
        if header.endswith(";base64"):
            return blob_part(modality, mime_type, data)
        return {**blob_part(modality, mime_type, None), "size": len(data)}
    return {"type": "uri", **({"modality": modality} if modality else {})}


def _is_base64_url(value: str) -> bool:
    return value.startswith("data:") and ";base64," in value


def scrub(value: Any) -> Any:
    """Remove file bytes and the links of parts from any structure, at any depth."""
    if isinstance(value, str):
        return url_part("file", value) if _is_base64_url(value) else value
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return blob_part("file", None, value)
    if isinstance(value, Mapping):
        kind = value.get("type")
        if kind == "blob" and "content" in value:
            return blob_part(value.get("modality"), value.get("mime_type"), value["content"])
        mime_type = value.get("media_type") or value.get("mime_type") or value.get("mimeType")
        out: dict[str, Any] = {}
        for key, entry in value.items():
            # an inline file stays as its size, a link goes
            inline = isinstance(entry, str) and _is_base64_url(entry)
            if kind in _LINK_PARTS and key in _LINK_KEYS and not inline:
                continue
            is_file = key == "file_data" or (key == "data" and (kind == "base64" or mime_type))
            if is_file and isinstance(entry, str) and not _is_base64_url(entry):
                out["size"] = _base64_size(entry)
            else:
                out[str(key)] = scrub(entry)
        return out
    if isinstance(value, (list, tuple, set)):
        return [scrub(entry) for entry in value]
    dump = getattr(value, "model_dump", None)
    if callable(dump):
        return scrub(dump(exclude_unset=True, warnings=False))
    return f"[{type(value).__name__}]"


def _dumps(value: Any) -> str:
    text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    # a lone surrogate would make the whole export fail to encode
    return text.encode("utf-8", "replace").decode("utf-8")


def clamp_text(value: str, limit: int = MAX_CONTENT_LENGTH) -> str:
    text = value if len(value) <= limit else value[:limit] + _CUT
    return text.encode("utf-8", "replace").decode("utf-8")


def _clamp(value: Any, limit: int) -> Any:
    if isinstance(value, str):
        return clamp_text(value, limit)
    if isinstance(value, list):
        return [_clamp(entry, limit) for entry in value]
    if isinstance(value, dict):
        return {key: _clamp(entry, limit) for key, entry in value.items()}
    return value


def _shrink(value: Any, fallback: Any) -> str:
    """Shorten strings until the JSON fits."""
    limit = MAX_CONTENT_LENGTH // 2
    while limit >= 32:
        text = _dumps(_clamp(value, limit))
        if len(text) <= MAX_CONTENT_LENGTH:
            return text
        limit //= 2
    return _dumps(fallback)


def messages_json(messages: Sequence[Mapping[str, Any]]) -> str:
    """Messages as JSON: the oldest go first, then long strings are shortened."""
    clean = scrub(list(messages))
    text = _dumps(clean)
    if len(text) <= MAX_CONTENT_LENGTH:
        return text
    sizes = [len(_dumps(message)) + 1 for message in clean]
    total, dropped = sum(sizes) + 1, 0
    # leaving room for the note that replaces the dropped messages
    while dropped < len(clean) - 1 and total + 128 > MAX_CONTENT_LENGTH:
        total -= sizes[dropped]
        dropped += 1
    kept = clean[dropped:]
    if dropped:
        note = text_part(f"[{dropped} earlier messages omitted]")
        kept.insert(0, {"role": "system", "parts": note})
    text = _dumps(kept)
    if len(text) <= MAX_CONTENT_LENGTH:
        return text
    return _shrink(kept, [{"role": "system", "parts": text_part("[truncated]")}])


def parts_json(parts: Sequence[Mapping[str, Any]]) -> str:
    clean = scrub(list(parts))
    text = _dumps(clean)
    if len(text) <= MAX_CONTENT_LENGTH:
        return text
    return _shrink(clean, text_part("[truncated]"))


def value_json(value: Any) -> str:
    """Tool arguments or results: text as it is, anything else as JSON."""
    clean = scrub(parse_arguments(value))
    if isinstance(clean, str):
        return clamp_text(clean, MAX_CONTENT_LENGTH - len(_CUT))
    text = _dumps(clean)
    return text if len(text) <= MAX_CONTENT_LENGTH else _shrink(clean, "[truncated]")
