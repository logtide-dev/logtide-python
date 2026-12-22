"""Wrapped clients: a copy of the client that records what it sends.

Every call of both official clients, helpers included, goes through
``client.request``, so hooking it on a copy gives one span per request. The
helpers that send later (stream managers, tool runners, threads) are called on
one more copy that remembers the conversation and parent span of that moment.
The original client is never touched, and the copy is a real instance of the
same class.
"""

from __future__ import annotations

import copy
import functools
import inspect
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, TypeVar

from logtide_sdk.ai import _anthropic, _call, _observe, _openai
from logtide_sdk.ai._call import AiCall, Snapshot, safe, safe_log
from logtide_sdk.scope import Scope

ClientT = TypeVar("ClientT")

_SAVED = "_logtide_ai_saved"
_HOOKS = ("request", "copy", "with_options")
_THREAD_METHODS = ("send", "parse", "stream", "tool_runner")
_ACCESSORS = ("with_raw_response", "with_streaming_response")


@dataclass(frozen=True)
class _Options:
    capture_content: bool
    conversation_id: str | None
    provider: str | None
    scope: Scope | None


def _clone(client: ClientT) -> ClientT:
    """A copy sharing the connection pool, without hooks or cached resources."""
    clone = copy.copy(client)
    state = vars(clone)
    for name in list(state):
        if isinstance(inspect.getattr_static(type(clone), name, None), functools.cached_property):
            del state[name]
    for name, value in state.pop(_SAVED, {}).items():
        if value is None:
            state.pop(name, None)
        else:
            state[name] = value
    return clone


def _begin(
    module: Any, options: _Options, pinned: Snapshot | None, request: Any, stream: bool
) -> tuple[AiCall, str, bool] | None:
    if str(request.method).lower() != "post":
        return None
    endpoint = module.ENDPOINTS.get(str(request.url).split("?")[0])
    if endpoint is None:
        return None
    snapshot = pinned or _call.capture(options.scope)
    if snapshot is None:
        return None
    operation, kind = endpoint
    body: dict[str, Any] = {}
    for source in (request.json_data, request.extra_json):
        if isinstance(source, dict):
            body.update(source)
    system = messages = None
    if options.capture_content:
        # read now: the caller may change the request afterwards
        system, messages = safe(module.read_request, kind, body) or (None, None)
    call = _call.begin_call(
        snapshot,
        operation=operation,
        provider=options.provider or module.PROVIDER,
        model=body.get("model"),
        conversation_id=snapshot.conversation
        or options.conversation_id
        or module.conversation(kind, body),
        capture_content=options.capture_content,
        input_messages=messages,
        system_instructions=system,
    )
    if call is None:
        return None
    return call, kind, stream or bool(body.get("stream"))


def _request_hook(
    send: Callable[..., Any], module: Any, options: _Options, pinned: Snapshot | None
) -> Callable[..., Any]:
    def begin(request: Any, kwargs: dict[str, Any]) -> tuple[AiCall, str, bool] | None:
        begun: tuple[AiCall, str, bool] | None = safe(
            _begin, module, options, pinned, request, bool(kwargs.get("stream"))
        )
        return begun

    def finish(result: Any, call: AiCall, kind: str, streaming: bool) -> None:
        try:
            _observe.observe(result, call, module, kind, streaming)
        except Exception as error:  # noqa: BLE001
            safe_log(error)
            safe(call.end)

    def before_parsing(request: Any, call: AiCall, kind: str) -> Any:
        """Read the answer before a ``parse()`` helper, which may reject it."""
        parse = getattr(request, "post_parser", None)
        if not callable(parse):
            return request

        def read_and_parse(data: Any) -> Any:
            safe(module.read_response, call, kind, data)
            return parse(data)

        watched = copy.copy(request)
        watched.post_parser = read_and_parse
        return watched

    if inspect.iscoroutinefunction(send):

        async def request_async(cast_to: Any, request: Any, **kwargs: Any) -> Any:
            begun = begin(request, kwargs)
            if begun is None:
                return await send(cast_to, request, **kwargs)
            call, kind, streaming = begun
            if not streaming:
                request = safe(before_parsing, request, call, kind) or request
            try:
                result = await send(cast_to, request, **kwargs)
            except BaseException as error:
                _observe.record_failure(call, error, streaming)
                raise
            finish(result, call, kind, streaming)
            return result

        return request_async

    def request_sync(cast_to: Any, request: Any, **kwargs: Any) -> Any:
        begun = begin(request, kwargs)
        if begun is None:
            return send(cast_to, request, **kwargs)
        call, kind, streaming = begun
        if not streaming:
            request = safe(before_parsing, request, call, kind) or request
        try:
            result = send(cast_to, request, **kwargs)
        except BaseException as error:
            _observe.record_failure(call, error, streaming)
            raise
        finish(result, call, kind, streaming)
        return result

    return request_sync


def _hook(client: Any, module: Any, options: _Options, pinned: Snapshot | None) -> None:
    state = client.__dict__
    saved = {name: state.get(name) for name in _HOOKS}
    request, make_copy = client.request, client.copy

    @functools.wraps(make_copy)
    def copy_hooked(*args: Any, **kwargs: Any) -> Any:
        clone = make_copy(*args, **kwargs)
        safe(_hook, clone, module, options, pinned)
        return clone

    client.request = _request_hook(request, module, options, pinned)
    client.copy = client.with_options = copy_hooked
    state[_SAVED] = saved
    if pinned is None:
        for path in module.RESOURCES:
            safe(_pin_resource, client, module, options, path)


def _resolve(client: Any, path: str) -> Any:
    return functools.reduce(getattr, path.split("."), client)


def _pin_resource(client: Any, module: Any, options: _Options, path: str) -> None:
    """Pin the methods of one resource, also as reached through the raw accessors."""
    resource = type(_resolve(client, path))
    names = [
        name
        for name in dir(resource)
        if not name.startswith("_") and inspect.isfunction(inspect.getattr_static(resource, name))
    ]
    # the resource itself first: the accessors are built from its methods
    safe(_pin, client, module, options, path, names)
    for accessor in _ACCESSORS:
        safe(_pin, client, module, options, f"{path}.{accessor}", names)
        safe(_pin, client, module, options, f"{accessor}.{path}", names)


def _pin(client: Any, module: Any, options: _Options, path: str, names: list[str]) -> None:
    target = _resolve(client, path)
    for name in names:
        original = getattr(target, name, None)
        if not callable(original):
            continue
        if name == "thread":
            setattr(target, name, _thread_factory(original, client, module, options))
        else:
            setattr(target, name, _pinned_method(original, client, module, options, path, name))


def _pinned_method(
    original: Callable[..., Any],
    client: Any,
    module: Any,
    options: _Options,
    path: str,
    name: str,
) -> Callable[..., Any]:
    def bind(bound: Any) -> Callable[..., Any]:
        method: Callable[..., Any] = getattr(_resolve(bound, path), name)
        return method

    return _at_this_moment(original, client, module, options, name, bind)


def _at_this_moment(
    original: Callable[..., Any],
    client: Any,
    module: Any,
    options: _Options,
    name: str,
    bind: Callable[[Any], Callable[..., Any]],
) -> Callable[..., Any]:
    """Call ``bind(pinned client)``, so later requests keep what is current now."""

    def target() -> tuple[Callable[..., Any], Snapshot] | None:
        snapshot = _call.capture(options.scope)
        if snapshot is None:
            return None
        bound = _clone(client)
        _hook(bound, module, options, snapshot)
        return bind(bound), snapshot

    @functools.wraps(original)
    def method(*args: Any, **kwargs: Any) -> Any:
        found = safe(target)
        if found is None:
            return original(*args, **kwargs)
        function, snapshot = found
        result = function(*args, **kwargs)
        if name == "tool_runner":
            safe(_observe.run_steps_in, result, snapshot)
        return result

    return method


def _thread_factory(
    original: Callable[..., Any], client: Any, module: Any, options: _Options
) -> Callable[..., Any]:
    """``beta.messages.thread()``: the thread outlives the call that made it."""

    @functools.wraps(original)
    def thread(*args: Any, **kwargs: Any) -> Any:
        result = original(*args, **kwargs)
        safe(_pin_thread, result, client, module, options)
        return result

    return thread


def _pin_thread(thread: Any, client: Any, module: Any, options: _Options) -> None:
    def pinned(name: str, original: Callable[..., Any]) -> Callable[..., Any]:
        def bind(bound: Any) -> Callable[..., Any]:
            # the same conversation history, on a client that remembers this moment
            twin = copy.copy(thread)
            for method_name in (*_THREAD_METHODS, "fork"):
                twin.__dict__.pop(method_name, None)
            twin._client = bound
            method: Callable[..., Any] = getattr(twin, name)
            return method

        return _at_this_moment(original, client, module, options, name, bind)

    for name in _THREAD_METHODS:
        if hasattr(thread, name):
            setattr(thread, name, pinned(name, getattr(thread, name)))
    if hasattr(thread, "fork"):
        thread.fork = _thread_factory(thread.fork, client, module, options)


def _wrap(client: ClientT, module: Any, options: _Options) -> ClientT:
    try:
        wrapped = _clone(client)
        _hook(wrapped, module, options, None)
    except Exception as error:  # noqa: BLE001
        safe_log(error)
        return client
    return wrapped


def wrap_openai(
    client: ClientT,
    *,
    capture_content: bool = False,
    conversation_id: str | None = None,
    provider: str | None = None,
    scope: Scope | None = None,
) -> ClientT:
    """A client like ``client`` (sync or async) that records its calls.

    Chat completions, responses and embeddings, with every helper built on
    them. ``client`` itself is not changed and shares its connections with the
    result. Messages, system instructions and error messages are recorded only
    with ``capture_content``. ``provider`` names an OpenAI compatible service,
    ``scope`` makes the calls children of that scope's span.
    """
    options = _Options(capture_content is True, conversation_id, provider, scope)
    return _wrap(client, _openai, options)


def wrap_anthropic(
    client: ClientT,
    *,
    capture_content: bool = False,
    conversation_id: str | None = None,
    provider: str | None = None,
    scope: Scope | None = None,
) -> ClientT:
    """The same as :func:`wrap_openai` for an Anthropic client and its messages API."""
    options = _Options(capture_content is True, conversation_id, provider, scope)
    return _wrap(client, _anthropic, options)
