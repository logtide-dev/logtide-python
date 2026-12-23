"""Stack frames run from where the error was thrown outwards (spec 003 §4)."""

import json
import logging
from typing import Any

from logtide_sdk import ClientOptions, LogTideClient, LogTideHandler, PayloadLimitsOptions
from logtide_sdk.serialization import serialize_exception


def dive(depth: int) -> None:
    if depth == 0:
        raise ValueError("at the bottom")  # the throwing line
    dive(depth - 1)


def fail_below_a_cause(depth: int) -> None:
    try:
        dive(depth)
    except ValueError as error:
        raise_deep(depth, error)


def raise_deep(depth: int, cause: Exception) -> None:
    if depth == 0:
        raise KeyError("wrapped") from cause  # the outer throwing line
    raise_deep(depth - 1, cause)


def caught(function: Any, *args: Any) -> BaseException:
    try:
        function(*args)
    except Exception as error:  # noqa: BLE001  # whatever it throws is what we want
        return error
    raise AssertionError("did not raise")


def line_of(function: Any, marker: str) -> int:
    import inspect

    lines, start = inspect.getsourcelines(function)
    return next(start + i for i, line in enumerate(lines) if marker in line)


def test_the_throwing_line_comes_first():
    result = serialize_exception(caught(dive, 3))
    first, last = result["stacktrace"][0], result["stacktrace"][-1]
    assert (first["function"], first["line"]) == ("dive", line_of(dive, "# the throwing line"))
    assert last["function"] == "caught"


def test_past_100_frames_the_innermost_are_kept():
    error = caught(dive, 150)
    result = serialize_exception(error)
    frames = result["stacktrace"]
    assert len(frames) == 100
    assert frames[0]["line"] == line_of(dive, "# the throwing line")
    assert all(frame["function"] == "dive" for frame in frames)
    # raw stays the usual text of Python, oldest call first
    assert result["raw"].startswith("Traceback (most recent call last)")
    assert result["raw"].rstrip().endswith("ValueError: at the bottom")


def test_causes_run_the_same_way():
    result = serialize_exception(caught(fail_below_a_cause, 150))
    assert result["stacktrace"][0]["line"] == line_of(raise_deep, "# the outer throwing line")
    cause = result["cause"]
    assert len(cause["stacktrace"]) == 100
    assert cause["stacktrace"][0]["line"] == line_of(dive, "# the throwing line")


def test_cause_chains_stop_at_10_and_at_cycles():
    a, b = ValueError("a"), ValueError("b")
    a.__cause__, b.__cause__ = b, a
    result: Any = serialize_exception(a)
    assert result["cause"]["message"] == "b"
    assert "cause" not in result["cause"]

    error: Exception = ValueError("0")
    for i in range(1, 16):
        outer = ValueError(str(i))
        outer.__cause__ = error
        error = outer
    result, depth = serialize_exception(error), 0
    while "cause" in result:
        result, depth = result["cause"], depth + 1
    assert depth == 10


def sent_entries(write: Any, **options: Any) -> list[dict[str, Any]]:
    client = LogTideClient(
        ClientOptions(
            api_url="http://localhost:8080",
            api_key="k",
            service="svc",
            flush_interval=0,
            batch_size=1000,
            **options,
        )
    )
    bodies: list[str] = []

    def capture(entries: Any) -> int:
        bodies.extend(entry._json for entry in entries)
        return 0

    client._send_logs = capture  # type: ignore[method-assign]
    write(client)
    client.flush()
    client.close()
    return [json.loads(body) for body in bodies]


def test_the_logging_handler_sends_the_same_order():
    def write(client: LogTideClient) -> None:
        logger = logging.getLogger("stacktrace-test")
        handler = LogTideHandler(client, service="svc")
        logger.addHandler(handler)
        try:
            dive(150)
        except ValueError:
            logger.exception("deep")
        finally:
            logger.removeHandler(handler)

    frames = sent_entries(write)[0]["metadata"]["exception"]["stacktrace"]
    assert len(frames) == 100
    assert frames[0]["line"] == line_of(dive, "# the throwing line")


def test_an_entry_trimmed_for_size_keeps_the_innermost_frames():
    error = caught(fail_below_a_cause, 60)
    limits = PayloadLimitsOptions(max_log_size=6000)
    entry = sent_entries(
        lambda c: c.error("too big", {"exception": serialize_exception(error), "x": "y " * 4000}),
        payload_limits=limits,
    )[0]
    assert len(json.dumps(entry)) <= 6500
    assert entry["metadata"]["_truncated"] is True
    exception = entry["metadata"]["exception"]
    assert exception["type"] == "KeyError"
    assert "raw" not in exception
    assert exception["stacktrace"][0]["line"] == line_of(raise_deep, "# the outer throwing line")
    assert exception["cause"]["stacktrace"][0]["line"] == line_of(dive, "# the throwing line")
    assert len(exception["stacktrace"]) < 62  # the outermost ones went


def test_an_error_passed_to_error_keeps_the_order_when_trimmed():
    limits = PayloadLimitsOptions(max_log_size=3000)
    entry = sent_entries(lambda c: c.error("deep", caught(dive, 150)), payload_limits=limits)[0]
    frames = entry["metadata"]["exception"]["stacktrace"]
    assert 0 < len(frames) < 100
    assert frames[0]["line"] == line_of(dive, "# the throwing line")
