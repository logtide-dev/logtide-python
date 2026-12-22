import base64
import binascii
import re
from typing import Any

from logtide_sdk.models import PayloadLimitsOptions


def apply_payload_limits(
    value: Any, path: str, lim: PayloadLimitsOptions, above: tuple[int, ...] = ()
) -> Any:
    """Recursively apply payload limits, and replace embedded files by their size."""

    if value is None:
        return

    field_name = path.split(".")[-1]
    if field_name in lim.exclude_fields:
        return "[EXCLUDED]"

    if isinstance(value, str):
        size = _embedded_file_size(value)
        if size is not None:
            return f"[BASE64 DATA REMOVED: {size} bytes]"
        if len(value) > lim.max_field_size:
            return value[: lim.max_field_size] + lim.truncation_marker
        return value

    if isinstance(value, (dict, list)):
        if id(value) in above or len(above) > 100:
            return "[circular]"
        above = (*above, id(value))
    if isinstance(value, dict):
        return {k: apply_payload_limits(v, f"{path}.{k}", lim, above) for k, v in value.items()}
    if isinstance(value, list):
        return [apply_payload_limits(v, f"{path}[{i}]", lim, above) for i, v in enumerate(value)]

    return value


# a media type, or ";base64": "data: the rows read" is ordinary text
_DATA_URI = re.compile(r"data:([\w.+-]+/[\w.+-]+)?((?:;[^;,\s]*)*),")
_BASE64_RE = re.compile(r"[A-Za-z0-9+/]+={0,2}")
# below this a string is an identifier, a hash, a token or a path, not a file
_SMALLEST_FILE = 4096


def _embedded_file_size(value: str) -> int | None:
    """The size in bytes of the file a string surely is, or None.

    A ``data:`` URI, or some kilobytes of base64 that decode to something which
    is not text. Anything else is only trimmed by length, like other strings.
    """
    if len(value) < 100:
        return None
    if value.startswith("data:"):
        uri = _DATA_URI.match(value)
        if uri is None or not (uri[1] or ";base64" in uri[2]):
            return None
        data = value[uri.end() :]
        if ";base64" not in uri[2]:
            return len(data.encode("utf-8", "replace"))
        data = "".join(data.split())
        return len(data) * 3 // 4 - (len(data) - len(data.rstrip("=")))
    if len(value) < _SMALLEST_FILE:
        return None
    compact = value.replace("\r", "").replace("\n", "")
    if len(compact) % 4 or not _BASE64_RE.fullmatch(compact):
        return None
    if compact == compact.lower() or compact == compact.upper():
        return None  # hexadecimal and the like: base64 of a file mixes cases
    try:
        raw = base64.b64decode(compact, validate=True)
    except (binascii.Error, ValueError):
        return None
    return None if _is_text(raw) else len(raw)


def _is_text(raw: bytes) -> bool:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return False
    readable = sum(c.isprintable() or c in "\r\n\t" for c in text)
    return readable >= len(text) * 0.95
