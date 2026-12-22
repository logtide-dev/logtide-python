"""Wrapped clients: a copy of the client that records what it sends.

Every call of both official clients, helpers included, goes through
``client.request``, so hooking it on a copy gives one span per request. The
helpers that send later (stream managers, tool runners, threads) are called on
one more copy that remembers the conversation and parent span of that moment.
The original client is never touched, and the copy is still an instance of its
class, through a subclass that prepares each resource when first used.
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
_OPTIONS = "_logtide_ai_options"
_BASE = "_logtide_ai_base"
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
    base = vars(type(clone)).get(_BASE)
    if base is not None:
        clone.__class__ = base
    state = vars(clone)
    state.pop(_OPTIONS, None)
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

    @functools.wraps(client.copy)
    def copy_hooked(*args: Any, **kwargs: Any) -> Any:
        # copied as the original would be: the clients look at their exact class
        clone = _clone(client).copy(*args, **kwargs)
        safe(_hook, clone, module, options, pinned)
        return clone

    client.request = _request_hook(client.request, module, options, pinned)
    client.copy = client.with_options = copy_hooked
    state[_SAVED] = saved
    if pinned is None:
        state[_OPTIONS] = (module, options)
        safe(_specialise, client, module, "")


# ----------------------------------------- resources, prepared when first used

# (class, path) -> the subclass whose methods remember where they were called
_classes: dict[tuple[type, str], type] = {}


def _specialise(target: Any, module: Any, path: str) -> None:
    """Turn a client or resource into an instance of its recording subclass.

    Still an instance of the client's own class, and building it costs nothing
    until a resource is used.
    """
    cls = type(target)
    key = (cls, path)
    if key not in _classes:
        namespace = _namespace(cls, module, path)
        namespace.update({"__module__": cls.__module__, "__qualname__": cls.__qualname__})
        namespace[_BASE] = cls
        _classes[key] = type(cls.__name__, (cls,), namespace)
    target.__class__ = _classes[key]


def _method_names(cls: type) -> list[str]:
    cls = vars(cls).get(_BASE, cls)  # in a subclass of ours they are not functions
    return [
        name
        for name in dir(cls)
        if not name.startswith("_") and inspect.isfunction(inspect.getattr_static(cls, name))
    ]


def _namespace(cls: type, module: Any, path: str) -> dict[str, Any]:
    """What the subclass of ``cls``, found at ``path`` of a client, overrides."""
    namespace: dict[str, Any] = {}
    prefix = f"{path}." if path else ""
    children = {r[len(prefix) :].split(".")[0] for r in module.RESOURCES if r.startswith(prefix)}
    for child in children:
        found = inspect.getattr_static(cls, child, None)
        if isinstance(found, functools.cached_property):
            namespace[child] = _resource_property(found, child, module, prefix + child)
    recorded = path in module.RESOURCES
    for accessor in _ACCESSORS if recorded or not path else ():
        found = inspect.getattr_static(cls, accessor, None)
        if isinstance(found, functools.cached_property):
            namespace[accessor] = _accessor_property(found, accessor, module, path)
    if recorded:
        for name in _method_names(cls):
            namespace[name] = _PinnedMethod(inspect.getattr_static(cls, name), path, name)
    return namespace


def _named(prop: functools.cached_property[Any], name: str) -> functools.cached_property[Any]:
    prop.__set_name__(object, name)
    return prop


def _resource_property(
    original: functools.cached_property[Any], name: str, module: Any, path: str
) -> functools.cached_property[Any]:
    def build(owner: Any) -> Any:
        resource = original.func(owner)
        safe(_specialise, resource, module, path)
        return resource

    return _named(functools.cached_property(build), name)


def _accessor_property(
    original: functools.cached_property[Any], accessor: str, module: Any, path: str
) -> functools.cached_property[Any]:
    """``with_raw_response`` and ``with_streaming_response``, which send later."""

    def build(owner: Any) -> Any:
        wrappers = original.func(owner)
        if path:  # of one resource
            names = _method_names(type(owner))
            safe(_pin, wrappers, owner._client, "", f"{path}.{accessor}", names)
        else:  # of the client: every recorded resource under it
            for resource in module.RESOURCES:
                safe(_pin_below, wrappers, owner, accessor, resource)
        return wrappers

    return _named(functools.cached_property(build), accessor)


def _pin_below(wrappers: Any, client: Any, accessor: str, resource: str) -> None:
    names = _method_names(type(_resolve(client, resource)))
    _pin(wrappers, client, resource, f"{accessor}.{resource}", names)


def _resolve(target: Any, path: str) -> Any:
    return functools.reduce(getattr, path.split(".") if path else [], target)


def _pin(wrappers: Any, client: Any, below: str, path: str, names: list[str]) -> None:
    """Pin the methods of an accessor object, which are its own attributes."""
    target = _resolve(wrappers, below)
    for name in names:
        original = getattr(target, name, None)
        if callable(original) and name != "thread":
            setattr(target, name, _pinned_call(original, client, path, name))


class _PinnedMethod:
    """A resource method that remembers where it was called."""

    def __init__(self, function: Any, path: str, name: str) -> None:
        self._function, self._path, self._name = function, path, name

    def __get__(self, resource: Any, owner: type | None = None) -> Any:
        if resource is None:
            return self._function
        original = self._function.__get__(resource, owner)
        client = getattr(resource, "_client", None)
        found = getattr(client, "__dict__", {}).get(_OPTIONS)
        if found is None:
            return original
        if self._name == "thread":
            return _thread_factory(original, client)
        return _pinned_call(original, client, self._path, self._name)


def _pinned_call(
    original: Callable[..., Any], client: Any, path: str, name: str
) -> Callable[..., Any]:
    def bind(bound: Any) -> Callable[..., Any]:
        method: Callable[..., Any] = getattr(_resolve(bound, path), name)
        return method

    return _at_this_moment(original, client, name, bind)


class _CoroutineFunction(functools.partial[Any]):
    """Passes for the coroutine function it stands for, and runs when called.

    ``inspect.iscoroutinefunction`` looks through a partial. An ``async def``
    wrapper would only run when awaited, too late to see where it was called.
    """

    _call: Callable[..., Any]

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._call(*args, **kwargs)


def _at_this_moment(
    original: Callable[..., Any],
    client: Any,
    name: str,
    bind: Callable[[Any], Callable[..., Any]],
    made: Snapshot | None = None,
) -> Callable[..., Any]:
    """Call ``bind(pinned client)``, so later requests keep what is current now."""
    module, options = client.__dict__[_OPTIONS]

    def target() -> tuple[Callable[..., Any], Snapshot] | None:
        snapshot = _call.capture(options.scope)
        if snapshot is None:
            return None
        if made is not None:
            snapshot = snapshot.or_made_in(made)
        bound = _clone(client)
        _hook(bound, module, options, snapshot)
        return bind(bound), snapshot

    def method(*args: Any, **kwargs: Any) -> Any:
        found = safe(target)
        if found is None:
            return original(*args, **kwargs)
        function, snapshot = found
        result = function(*args, **kwargs)
        if name == "tool_runner":
            safe(_observe.run_steps_in, result, snapshot)
        return result

    if inspect.iscoroutinefunction(original):
        coroutine = _CoroutineFunction(getattr(original, "__func__", original))
        coroutine._call = method
        return functools.update_wrapper(coroutine, original)
    return functools.update_wrapper(method, original)


def _thread_factory(original: Callable[..., Any], client: Any) -> Callable[..., Any]:
    """``beta.messages.thread()``: the thread outlives the call that made it."""

    @functools.wraps(original)
    def thread(*args: Any, **kwargs: Any) -> Any:
        result = original(*args, **kwargs)
        safe(_pin_thread, result, client)
        return result

    return thread


def _pin_thread(thread: Any, client: Any) -> None:
    made = _call.capture(client.__dict__[_OPTIONS][1].scope)

    def pinned(name: str, original: Callable[..., Any]) -> Callable[..., Any]:
        def bind(bound: Any) -> Callable[..., Any]:
            # the same conversation history, on a client that remembers this moment
            twin = copy.copy(thread)
            for method_name in (*_THREAD_METHODS, "fork"):
                twin.__dict__.pop(method_name, None)
            twin._client = bound
            method: Callable[..., Any] = getattr(twin, name)
            return method

        return _at_this_moment(original, client, name, bind, made)

    for name in _THREAD_METHODS:
        if hasattr(thread, name):
            setattr(thread, name, pinned(name, getattr(thread, name)))
    if hasattr(thread, "fork"):
        thread.fork = _thread_factory(thread.fork, client)


# ---------------------------------------------------------------- wrapping


def _without_client_spans(client: ClientT) -> ClientT:
    """``client`` without the spans it makes itself, which would count twice."""
    try:
        settings: Any = getattr(client, "open_telemetry", None)
        if settings is None or not settings["traces"]["enabled"]:
            return client
        public: Any = client
        silent: ClientT = public.with_options(open_telemetry=False)
        return silent
    except Exception as error:  # noqa: BLE001  # a subclass with its own copy
        safe_log(error)
    switch = getattr(client, "_set_open_telemetry", None)
    if switch is not None:
        safe(switch, False)
    return client


def _wrap(client: ClientT, module: Any, options: _Options, keep_client_telemetry: bool) -> ClientT:
    try:
        wrapped = _clone(client)
        if not keep_client_telemetry:
            wrapped = _without_client_spans(wrapped)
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
    keep_client_telemetry: bool = False,
) -> ClientT:
    """A client like ``client`` (sync or async) that records its calls.

    Chat completions, responses and embeddings, with every helper built on
    them. ``client`` itself is not changed and shares its connections with the
    result. Messages, system instructions and error messages are recorded only
    with ``capture_content``. ``provider`` names an OpenAI compatible service,
    ``scope`` makes the calls children of that scope's span. Spans the client
    makes itself are turned off on the result, unless ``keep_client_telemetry``.
    """
    options = _Options(capture_content is True, conversation_id, provider, scope)
    return _wrap(client, _openai, options, keep_client_telemetry)


def wrap_anthropic(
    client: ClientT,
    *,
    capture_content: bool = False,
    conversation_id: str | None = None,
    provider: str | None = None,
    scope: Scope | None = None,
    keep_client_telemetry: bool = False,
) -> ClientT:
    """The same as :func:`wrap_openai` for an Anthropic client and its messages API.

    Recent ``anthropic`` clients make their own spans: they are turned off on
    the result, its tool runner spans included, unless ``keep_client_telemetry``.
    """
    options = _Options(capture_content is True, conversation_id, provider, scope)
    return _wrap(client, _anthropic, options, keep_client_telemetry)
