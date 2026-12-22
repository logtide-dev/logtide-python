import traceback
from collections import deque
from typing import Any

# what the server reads: more frames and causes are ignored
_MAX_FRAMES = 100
_MAX_CAUSES = 10


def serialize_exception(exc: BaseException) -> dict[str, Any]:
    """
    Serialize an exception into a structured format.

    Returns a dict with keys: type, message, language, stacktrace, raw.
    stacktrace is a list of frame dicts: {file, function, line}, from where the
    exception was thrown (first) outwards, at most the innermost 100. The server
    groups errors by the first ones. raw is the usual Python traceback.
    Chained exceptions (exc.__cause__) are serialized as 'cause', at most 10.
    """
    return _serialize(exc, {id(exc)}, 0)


def _serialize(exc: BaseException, seen: set[int], depth: int) -> dict[str, Any]:
    # Python lists the oldest call first: keep the last ones, then turn them around
    frames: deque[dict[str, Any]] = deque(maxlen=_MAX_FRAMES)
    tb = exc.__traceback__
    while tb is not None:
        frame = tb.tb_frame
        frames.append(
            {
                "file": frame.f_code.co_filename,
                "function": frame.f_code.co_name,
                "line": tb.tb_lineno,
            }
        )
        tb = tb.tb_next

    result: dict[str, Any] = {
        "type": type(exc).__name__,
        "message": str(exc),
        "language": "python",
        "stacktrace": list(reversed(frames)),
        "raw": "".join(traceback.format_exception(type(exc), exc, exc.__traceback__)),
    }

    cause = exc.__cause__
    if cause is not None and depth < _MAX_CAUSES and id(cause) not in seen:
        seen.add(id(cause))
        result["cause"] = _serialize(cause, seen, depth + 1)

    return result


def outline_exception(exception: dict[str, Any], frames: int) -> dict[str, Any]:
    """A serialized exception cut down for an entry over its size: no raw text,
    and only the innermost ``frames`` of each level."""
    outline: dict[str, Any] = {
        "type": exception.get("type"),
        "message": str(exception.get("message"))[:1000],
        "language": exception.get("language"),
        "stacktrace": list(exception.get("stacktrace") or [])[:frames],
    }
    cause = exception.get("cause")
    if isinstance(cause, dict):
        outline["cause"] = outline_exception(cause, frames)
    return outline
