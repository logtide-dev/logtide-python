"""Retry policy per spec 002 §6 (conformance C07/C08/C09).

Retryable: network errors, 408, 429, 5xx. Permanent client errors (other
4xx) are dropped after the first attempt. A Retry-After header overrides the
computed backoff delay. Against a real server in tests/test_transport.py.
"""

from unittest.mock import Mock

import pytest
import requests

from logtide_sdk import ClientOptions, LogTideClient


def http_error(status: int, headers: dict | None = None) -> requests.HTTPError:
    response = Mock(spec=requests.Response)
    response.status_code = status
    response.headers = headers or {}
    return requests.HTTPError(f"HTTP {status}", response=response)


@pytest.fixture
def client():
    c = LogTideClient(
        ClientOptions(
            api_url="http://localhost:8080",
            api_key="lp_k",
            service="svc",
            retry_delay_ms=1,
            flush_interval=0,
        )
    )
    yield c
    c._sender.queue.clear()


def send_one(client) -> None:
    client.info("m")
    client.flush()


@pytest.mark.parametrize("status", [401, 403])
def test_no_retry_on_permanent_4xx(client, mocker, status):
    send = mocker.patch.object(client, "_send_logs", side_effect=http_error(status))
    send_one(client)
    assert send.call_count == 1, f"{status} must not be retried"
    metrics = client.get_metrics()
    assert (metrics.logs_dropped, metrics.retries) == (1, 0)


def test_retries_on_5xx_then_succeeds(client, mocker):
    send = mocker.patch.object(client, "_send_logs", side_effect=[http_error(500), 0])
    send_one(client)
    assert send.call_count == 2
    metrics = client.get_metrics()
    assert (metrics.logs_sent, metrics.retries) == (1, 1)


def test_retries_on_408_and_429(client, mocker):
    send = mocker.patch.object(
        client, "_send_logs", side_effect=[http_error(408), http_error(429), 0]
    )
    send_one(client)
    assert send.call_count == 3


def test_retries_on_network_error(client, mocker):
    send = mocker.patch.object(
        client, "_send_logs", side_effect=[requests.ConnectionError("refused"), 0]
    )
    send_one(client)
    assert send.call_count == 2


def test_retry_after_overrides_backoff(client, mocker):
    mocker.patch.object(client, "_send_logs", side_effect=http_error(429, {"Retry-After": "7"}))
    client.info("m")
    assert client.flush(timeout=1) is False
    assert 5 < client._sender.queue.delay() <= 7


@pytest.mark.asyncio
async def test_async_no_retry_on_permanent_4xx(mocker):
    import aiohttp

    from logtide_sdk.async_client import AsyncLogTideClient

    client = AsyncLogTideClient(
        ClientOptions(api_url="http://localhost:8080", api_key="lp_k", service="svc")
    )
    error = aiohttp.ClientResponseError(request_info=Mock(), history=(), status=403, headers={})
    send = mocker.patch.object(client, "_send_logs", side_effect=error)
    await client.info("m")
    await client.flush()
    assert send.call_count == 1, "403 must not be retried"
    await client.close()


@pytest.mark.asyncio
async def test_async_retry_after_overrides_backoff(mocker):
    import aiohttp

    from logtide_sdk.async_client import AsyncLogTideClient

    client = AsyncLogTideClient(
        ClientOptions(api_url="http://localhost:8080", api_key="lp_k", service="svc")
    )
    error = aiohttp.ClientResponseError(
        request_info=Mock(), history=(), status=429, headers={"Retry-After": "5"}
    )
    mocker.patch.object(client, "_send_logs", side_effect=error)
    await client.info("m")
    assert await client.flush(timeout=1) is False
    assert 3 < client._queue.delay() <= 5
    client._queue.clear()
    await client.close()
