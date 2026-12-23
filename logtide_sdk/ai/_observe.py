"""Watch what a provider client returns, without consuming or delaying it.

``request`` hands back one of three things: a parsed model, a ``Stream``, or a
raw response object. Models are read at once. Streams are followed through
their own iterator, raw responses through the body reads of the HTTP
response, so nothing is read that the caller did not read.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import time
import weakref
from collections.abc import AsyncIterator, Iterator
from typing import Any

from logtide_sdk.ai._call import AiCall, Snapshot, entered, safe

# the caller gave up: not a failure of the call
_ABANDONED = (asyncio.CancelledError, GeneratorExit, KeyboardInterrupt)


def record_failure(call: AiCall, error: BaseException, streaming: bool) -> None:
    """The call raised. A stream given up before the answer is not an error."""
    if not (streaming and isinstance(error, _ABANDONED)):
        safe(call.record_error, error)
    safe(call.end)


class _Watch:
    """The state of one response still being read. Holds no reference to it."""

    def __init__(self, call: AiCall, module: Any, kind: str) -> None:
        self.call = call
        self.module = module
        self.kind = kind
        self.reader: Any = None
        self.busy = 0  # reads in progress: a close during one settles with it
        self.last = time.time_ns()  # of the last thing received
        self.done = False
        call._finisher = self.abandon

    def follow(self) -> None:
        if self.reader is None:
            self.reader = safe(self.module.stream_reader, self.kind, self.call.capture_content)

    def add(self, event: Any) -> None:
        if not self.done and self.reader is not None:
            safe(self.reader.add, event)
            self.last = time.time_ns()

    def finish(self, error: BaseException | None = None, end_time: int | None = None) -> None:
        if self.done:
            return
        self.done = True
        if self.reader is not None:
            safe(self._read_stream)
        if error is not None and not isinstance(error, _ABANDONED):
            safe(self.call.record_error, error)
        safe(self.call.end, end_time)

    def _read_stream(self) -> None:
        self.module.read_response(self.call, self.kind, self.reader.result())

    def body(self, content: bytes) -> None:
        if self.done:
            return
        safe(lambda: self.module.read_response(self.call, self.kind, json.loads(content)))
        self.finish()

    def closed(self) -> None:
        if not self.busy:
            self.finish()

    def abandon(self) -> None:
        """Garbage collected while open: it ended with the last thing received."""
        self.finish(end_time=self.last)


def _follow(source: Iterator[Any], watch: _Watch) -> Iterator[Any]:
    try:
        while True:
            watch.busy += 1
            try:
                item = next(source)
            except StopIteration:
                watch.finish()
                return
            except BaseException as error:
                watch.finish(error)
                raise
            finally:
                watch.busy -= 1
            watch.add(item)
            yield item
    finally:
        close = getattr(source, "close", None)
        if close is not None and not getattr(source, "gi_running", False):
            close()


async def _follow_async(source: AsyncIterator[Any], watch: _Watch) -> AsyncIterator[Any]:
    # no closing of `source` in a `finally`: an abandoned generator is closed by
    # the event loop, and so is this one, at the same time
    while True:
        watch.busy += 1
        try:
            item = await source.__anext__()
        except StopAsyncIteration:
            watch.finish()
            return
        except BaseException as error:
            watch.finish(error)
            raise
        finally:
            watch.busy -= 1
        watch.add(item)
        yield item


def _steps(source: Iterator[Any], snapshot: Snapshot) -> Iterator[Any]:
    try:
        while True:
            with entered(snapshot):
                try:
                    item = next(source)
                except StopIteration:
                    return
            safe(run_steps_in, item, snapshot)
            yield item
    finally:
        if not getattr(source, "gi_running", False):
            with entered(snapshot):
                getattr(source, "close", lambda: None)()


async def _steps_async(source: AsyncIterator[Any], snapshot: Snapshot) -> AsyncIterator[Any]:
    while True:
        with entered(snapshot):
            try:
                item = await source.__anext__()
            except StopAsyncIteration:
                return
        safe(run_steps_in, item, snapshot)
        yield item


def _forward_close(helper: Any, source: Any, steps: Any, snapshot: Snapshot) -> None:
    """``runner.close()`` closes what it iterates: reach the client's own loop."""
    close = getattr(helper, "close", None)
    if not inspect.iscoroutinefunction(close) or not inspect.isasyncgen(source):
        return

    async def close_both() -> None:
        await close()
        # only when the runner did close: it does not from inside one of its tools
        if steps.ag_frame is None and not source.ag_running:
            with entered(snapshot):
                await source.aclose()

    helper.close = close_both


def run_steps_in(helper: Any, snapshot: Snapshot) -> None:
    """Make a tool runner, and the streams it yields, iterate in ``snapshot``.

    Its tools run during those steps, often long after the runner was made.
    """
    source = getattr(helper, "_iterator", None)
    if source is None:
        return
    if hasattr(source, "__anext__"):
        steps = _steps_async(source, snapshot)
        helper._iterator = steps
        _forward_close(helper, source, steps, snapshot)
    else:
        helper._iterator = _steps(source, snapshot)
    respond = getattr(helper, "generate_tool_call_response", None)
    if respond is None:
        return
    if inspect.iscoroutinefunction(respond):

        async def respond_async() -> Any:
            with entered(snapshot):
                return await respond()

        helper.generate_tool_call_response = respond_async
    else:

        def respond_sync() -> Any:
            with entered(snapshot):
                return respond()

        helper.generate_tool_call_response = respond_sync


def _watch_response(response: Any, watch: _Watch) -> None:
    """Learn of body reads and closes on one HTTP response."""
    # bound methods, not a weakref: the collector closes dying responses too, and
    # that close must still work (httpx responses are in a reference cycle anyway)
    send_close, send_aclose = response.close, response.aclose
    send_read, send_aread = response.read, response.aread

    def close() -> None:
        try:
            send_close()
        finally:
            watch.closed()

    async def aclose() -> None:
        try:
            await send_aclose()
        finally:
            watch.closed()

    def read() -> bytes:
        watch.busy += 1
        try:
            content: bytes = send_read()
        except BaseException as error:
            watch.finish(error)
            raise
        finally:
            watch.busy -= 1
        watch.body(content)
        return content

    async def aread() -> bytes:
        watch.busy += 1
        try:
            content: bytes = await send_aread()
        except BaseException as error:
            watch.finish(error)
            raise
        finally:
            watch.busy -= 1
        watch.body(content)
        return content

    iter_raw, aiter_raw = response.iter_raw, response.aiter_raw

    def stamped(*args: Any, **kwargs: Any) -> Iterator[bytes]:
        for data in iter_raw(*args, **kwargs):
            watch.last = time.time_ns()
            yield data

    async def astamped(*args: Any, **kwargs: Any) -> AsyncIterator[bytes]:
        async for data in aiter_raw(*args, **kwargs):
            watch.last = time.time_ns()
            yield data

    response.iter_raw = stamped
    response.aiter_raw = astamped
    response.close = close
    response.aclose = aclose
    if watch.reader is None:
        response.read = read
        response.aread = aread


def _follow_stream(stream: Any, watch: _Watch) -> None:
    watch.follow()
    if hasattr(stream, "__anext__"):
        stream._iterator = _follow_async(stream._iterator, watch)
    else:
        stream._iterator = _follow(stream._iterator, watch)


def _follow_parse(result: Any, watch: _Watch, unparsed: weakref.finalize[Any, Any]) -> None:
    """The stream of a raw response exists only once the caller parses it."""
    parse = result.parse
    seen: weakref.WeakSet[Any] = weakref.WeakSet()

    def parsed(value: Any) -> Any:
        if hasattr(type(value), "__stream__") and value not in seen:
            seen.add(value)
            unparsed.detach()
            _follow_stream(value, watch)
            weakref.finalize(value, watch.abandon)
        return value

    if inspect.iscoroutinefunction(parse):

        async def async_parse(*args: Any, **kwargs: Any) -> Any:
            value = await parse(*args, **kwargs)
            safe(parsed, value)
            return value

        result.parse = async_parse
    else:

        def sync_parse(*args: Any, **kwargs: Any) -> Any:
            value = parse(*args, **kwargs)
            safe(parsed, value)
            return value

        result.parse = sync_parse


def observe(result: Any, call: AiCall, module: Any, kind: str, streaming: bool) -> None:
    watch = _Watch(call, module, kind)

    if hasattr(type(result), "__stream__"):
        _follow_stream(result, watch)
        _watch_response(result.response, watch)
        weakref.finalize(result, watch.abandon)
        return

    response = getattr(result, "http_response", None)
    if response is None or not callable(getattr(result, "parse", None)):
        safe(module.read_response, call, kind, result)
        safe(call.end)
        return

    if streaming:
        watch.follow()
        _watch_response(response, watch)
        _follow_parse(result, watch, weakref.finalize(result, watch.abandon))
        return

    try:
        content = response.content
    except Exception:  # noqa: BLE001  # not read yet, and not ours to read
        _watch_response(response, watch)
        weakref.finalize(result, watch.abandon)
    else:
        watch.body(content)
