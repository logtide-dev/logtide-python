"""What reaches the wire: embedded files, host name, stdlib exceptions, big integers."""

import base64
import json
import logging
import os
import socket
from typing import Any

import pytest

from logtide_sdk import ClientOptions, LogTideClient, LogTideHandler


def make(**options: Any) -> LogTideClient:
    settings: dict[str, Any] = {
        "api_url": "http://localhost:8080",
        "api_key": "k",
        "service": "svc",
        "flush_interval": 0,
        "batch_size": 1000,
    }
    settings.update(options)
    return LogTideClient(ClientOptions(**settings))


@pytest.fixture
def sent():
    """Log through a client and return the entries of the request bodies."""
    clients: list[LogTideClient] = []

    def send(write: Any, **options: Any) -> list[dict[str, Any]]:
        client = make(**options)
        clients.append(client)
        bodies: list[str] = []

        def capture(entries: Any) -> int:
            bodies.extend(entry._json for entry in entries)
            return 0

        client._send_logs = capture  # type: ignore[method-assign]
        write(client)
        client.flush()
        return [json.loads(body) for body in bodies]

    yield send
    for client in clients:
        client.close()


def metadata(sent: Any, value: Any) -> Any:
    return sent(lambda c: c.info("m", {"v": value}))[0]["metadata"]["v"]


# ------------------------------------------------------------- embedded files


@pytest.mark.parametrize(
    "value",
    [
        "a3f9" * 40,  # a hash
        "AKIAIOSFODNN7EXAMPLE" * 8,  # an identifier
        "eyJ0eXAiOiJKV1Qi" * 20,  # a token
        "/var/lib/app/uploads/2026/customers/" * 4,
        "A" * 150,
        "data: the rows that were read " * 10,
        base64.b64encode(b"a readable note, kept as it is. " * 200).decode(),
        "0123456789abcdef" * 400,
    ],
)
def test_long_strings_that_are_not_files_are_kept(sent, value):
    assert metadata(sent, value) == value


def test_long_strings_that_are_not_files_are_trimmed_by_length(sent):
    value = "Ab3/" * 5000 + "Q"  # not a whole base64 text
    found = metadata(sent, value)
    assert found.startswith(value[:1000])
    assert found.endswith("...[TRUNCATED]")


def test_data_uris_are_removed_with_their_size(sent):
    data = base64.b64encode(os.urandom(300)).decode()
    assert metadata(sent, "data:image/png;base64," + data) == "[BASE64 DATA REMOVED: 300 bytes]"


def test_kilobytes_of_binary_base64_are_removed_with_their_size(sent):
    raw = os.urandom(6000)
    for text in (base64.b64encode(raw).decode(), base64.encodebytes(raw).decode()):
        assert metadata(sent, text) == "[BASE64 DATA REMOVED: 6000 bytes]"


# ------------------------------------------------------------------ host name


def test_the_host_name_is_sent_by_default(sent):
    entry = sent(lambda c: c.info("m"))[0]
    assert entry["hostname"] == socket.gethostname()
    assert entry["metadata"]["hostname"] == socket.gethostname()


def test_the_host_name_option_overrides_and_can_be_turned_off(sent):
    entry = sent(lambda c: c.info("m"), hostname="web-7")[0]
    assert (entry["hostname"], entry["metadata"]["hostname"]) == ("web-7", "web-7")
    entry = sent(lambda c: c.info("m"), hostname="")[0]
    assert "hostname" not in entry
    assert "hostname" not in entry["metadata"]


def test_a_host_name_given_with_the_entry_wins(sent):
    entry = sent(lambda c: c.info("m", {"hostname": "other"}))[0]
    assert entry["metadata"]["hostname"] == "other"


@pytest.mark.parametrize("given", [None, "web-7", ""])
def test_spans_carry_the_host_name_as_a_resource_attribute(given):
    pytest.importorskip("opentelemetry.sdk")
    from logtide_sdk import tracecontext
    from logtide_sdk.otel import configure_tracing

    options: dict[str, Any] = {} if given is None else {"hostname": given}
    provider = configure_tracing(
        api_url="http://localhost:8080", api_key="k", service="s", set_global=False, **options
    )
    try:
        expected = socket.gethostname() if given is None else given or None
        assert provider.resource.attributes.get("host.name") == expected
    finally:
        provider.shutdown()
        tracecontext.register_tracer(None)
        tracecontext.register_active_context_provider(None)
        tracecontext.register_server_span_starter(None)


# ---------------------------------------------------------- stdlib exceptions


def std(client: LogTideClient, formatter: str | None = None, **call: Any) -> None:
    handler = LogTideHandler(client, service="svc")
    if formatter:
        handler.setFormatter(logging.Formatter(formatter))
    logger = logging.getLogger("wire-values")
    logger.addHandler(handler)
    try:
        try:
            raise KeyError("missing")
        except KeyError:
            logger.exception("could not %s", "load", **call)
    finally:
        logger.removeHandler(handler)


def test_exception_message_as_written_and_traceback_in_the_exception(sent):
    entry = sent(std)[0]
    assert entry["message"] == "could not load"
    exception = entry["metadata"]["exception"]
    assert exception["type"] == "KeyError"
    assert "Traceback (most recent call last)" in exception["raw"]


def test_exception_message_keeps_the_formatter_without_the_traceback(sent):
    entry = sent(lambda c: std(c, "%(levelname)s %(message)s"))[0]
    assert entry["message"] == "ERROR could not load"


def test_stack_info_goes_to_the_metadata(sent):
    entry = sent(lambda c: std(c, stack_info=True))[0]
    assert entry["message"] == "could not load"
    assert entry["metadata"]["stack"].startswith("Stack (most recent call last)")


def test_the_record_is_not_changed_for_other_handlers(sent, caplog):
    with caplog.at_level(logging.ERROR, logger="wire-values"):
        sent(std)
    assert caplog.records[-1].exc_info is not None


# --------------------------------------------------------------- big integers


def test_integers_beyond_2_53_are_strings(sent):
    values = {
        "edge": 2**53,
        "over": 2**53 + 1,
        "under": -(2**53) - 1,
        "very": 2**80,
        "in_list": [2**60, 5],
        "in_tuple": (2**60,),
        "in_set": {2**60},
        "float": 1.5e308,
        "text": "12345678901234567890",
        "flag": True,
    }
    found = sent(lambda c: c.info("m", values))[0]["metadata"]
    assert found["edge"] == 2**53
    assert found["over"] == "9007199254740993"
    assert found["under"] == "-9007199254740993"
    assert found["very"] == str(2**80)
    assert found["in_list"] == [str(2**60), 5]
    assert found["in_tuple"] == [str(2**60)]
    assert found["in_set"] == [str(2**60)]
    assert found["float"] == 1.5e308
    assert found["text"] == "12345678901234567890"
    assert found["flag"] is True
