"""Message content in the OpenTelemetry GenAI JSON shape.

Files become their type and size, the links of files, images and link parts are
removed at any depth (a URL written in ordinary text stays), and each attribute
is kept under a length limit while staying valid JSON. Nothing here runs unless
content capture is on.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from typing import Any

# the 10 KiB per field the SDK allows for log metadata
MAX_CONTENT_LENGTH = 10_240

_CUT = "...[truncated]"
# `type` values of objects that stand for an image, a file or a link
_FILE_PARTS = frozenset(
    (
        "audio",
        "base64",
        "blob",
        "document",
        "file",
        "image",
        "image_url",
        "input_audio",
        "input_file",
        "input_image",
        "resource",
        "resource_link",
        "uri",
        "url",
        "video",
    )
)
# where such a part carries its bytes, or its link
_BYTE_KEYS = ("data", "file_data", "content", "blob")
_LINK_KEYS = (
    "uri",
    "url",
    "file_url",
    "image_url",
    "file_uri",
    "file_id",
    "source",
    "file",
    "input_audio",
    "resource",
)
_MAX_DEPTH = 32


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
        except (ValueError, RecursionError):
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


def _text_size(value: str) -> int:
    return len(value.encode("utf-8", "replace"))


def _file_part(part: Mapping[Any, Any]) -> dict[str, Any] | None:
    """A file or link part reduced to what it is and how big, or None."""
    kind = part.get("type")
    if not isinstance(kind, str) or kind not in _FILE_PARTS:
        return None
    if not any(part.get(key) is not None for key in (*_BYTE_KEYS, *_LINK_KEYS)):
        return None
    # the bytes may sit one level down: `source`, `file`, `resource`, ...
    holders = [part, *(v for v in map(part.get, _LINK_KEYS) if isinstance(v, Mapping))]
    mime_type: Any = None
    size: int | None = None
    for holder in holders:
        for key in ("mime_type", "media_type", "mimeType"):
            mime_type = mime_type or holder.get(key)
        for key in (*_BYTE_KEYS, "url", "image_url", "text"):
            value = holder.get(key)
            if size is not None:
                break
            if isinstance(value, (bytes, bytearray, memoryview)):
                size = len(value)
            elif not isinstance(value, str):
                continue
            elif value.startswith("data:"):
                blob = url_part(None, value)
                mime_type = mime_type or blob.get("mime_type")
                size = blob.get("size")
            elif key == "text":
                # the text of an embedded resource is the file itself
                size = _text_size(value) if holder is not part else None
            elif key not in ("url", "image_url"):
                # the `data` of a text source is the text itself, not base64
                size = _text_size(value) if holder.get("type") == "text" else _base64_size(value)
    out: dict[str, Any] = {"type": kind}
    if isinstance(part.get("modality"), str):
        out["modality"] = part["modality"]
    if isinstance(mime_type, str) and mime_type:
        out["mime_type"] = mime_type
    if isinstance(part.get("size"), int):
        out["size"] = part["size"]
    elif size is not None:
        out["size"] = size
    return out


def scrub(value: Any, parts: bool = True, above: tuple[int, ...] = ()) -> Any:
    """Remove file bytes and the links of parts, at any depth, and make it JSON.

    A URL inside ordinary text stays. With ``parts`` false (the arguments of a
    tool, which are not parts) only bytes and whole ``data:`` URLs are replaced.
    A value that cannot be read is replaced by its type, alone.
    """
    try:
        return _scrub(value, parts, above)
    except Exception:  # noqa: BLE001  # one unreadable value, not the whole content
        return f"[{type(value).__name__}]"


def _scrub(value: Any, parts: bool, above: tuple[int, ...]) -> Any:
    if isinstance(value, str):
        if value.startswith("data:") and ";base64," in value:
            return url_part("file", value)
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return blob_part("file", None, value)
    # a structure that contains itself, or goes on and on
    if id(value) in above or len(above) >= _MAX_DEPTH:
        return "[nested]"
    above = (*above, id(value))
    if isinstance(value, Mapping):
        reduced = _file_part(value) if parts else None
        if reduced is not None:
            return reduced
        mime_type = value.get("media_type") or value.get("mime_type") or value.get("mimeType")
        out: dict[str, Any] = {}
        for key, entry in value.items():
            is_file = key == "file_data" or (key == "data" and mime_type)
            if is_file and isinstance(entry, str) and not entry.startswith("data:"):
                out["size"] = _base64_size(entry)
            else:
                out[str(key)] = scrub(entry, parts and key != "arguments", above)
        return out
    if isinstance(value, (list, tuple, set)):
        return [scrub(entry, parts, above) for entry in value]
    dump = getattr(value, "model_dump", None)
    if callable(dump):
        return scrub(dump(exclude_unset=True, warnings=False), parts, above)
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


def value_json(value: Any, parts: bool = True) -> str:
    """Tool arguments or results: text as it is, anything else as JSON."""
    clean = scrub(parse_arguments(value), parts)
    if isinstance(clean, str):
        return clamp_text(clean, MAX_CONTENT_LENGTH - len(_CUT))
    text = _dumps(clean)
    return text if len(text) <= MAX_CONTENT_LENGTH else _shrink(clean, "[truncated]")
