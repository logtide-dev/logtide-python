from __future__ import annotations

from collections.abc import Generator
from typing import Any

import pytest

pytest.importorskip("opentelemetry.exporter.otlp.proto.http")
openai = pytest.importorskip("openai")
anthropic = pytest.importorskip("anthropic")

from tests.ai.fake import Fake


@pytest.fixture
def server() -> Generator[Fake]:
    """The fake server, with the SDK not initialised."""
    fake = Fake()
    yield fake
    fake.close()


@pytest.fixture
def fake(server: Fake) -> Fake:
    server.init()
    return server


class Clients:
    def __init__(self, url: str) -> None:
        self.url = url

    def openai(self, **kw: Any) -> Any:
        return openai.OpenAI(api_key="sk-test", base_url=f"{self.url}/v1", max_retries=0, **kw)

    def aopenai(self) -> Any:
        return openai.AsyncOpenAI(api_key="sk-test", base_url=f"{self.url}/v1", max_retries=0)

    def anthropic(self) -> Any:
        return anthropic.Anthropic(api_key="sk-test", base_url=self.url, max_retries=0)

    def aanthropic(self) -> Any:
        return anthropic.AsyncAnthropic(api_key="sk-test", base_url=self.url, max_retries=0)


@pytest.fixture
def clients(server: Fake) -> Clients:
    return Clients(server.url)
