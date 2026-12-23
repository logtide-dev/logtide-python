"""One AI call as one span: conversation, parent, attributes, errors."""

from __future__ import annotations

import logging
import os
import threading
import time
import traceback
from collections import OrderedDict
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar, Token
from dataclasses import dataclass
from types import TracebackType
from typing import Any

from logtide_sdk import tracecontext
from logtide_sdk.ai import _content
from logtide_sdk.scope import Scope, get_current_scope

log = logging.getLogger(__name__)



class _Entered:
    """One entry into a ``with_conversation`` block."""

    __slots__ = ("id", "open")

    def __init__(self, id: str) -> None:
        self.id, self.open = id, True


_conversation: ContextVar[_Entered | None] = ContextVar("logtide_ai_conversation", default=None)

# calls never ended (a promise nobody reads) must not pile up
MAX_OPEN_CALLS = 1000
_open: OrderedDict[AiCall, None] = OrderedDict()
# reentrant: a garbage collected stream may end its call while the lock is held
_open_lock = threading.RLock()


def _reset_after_fork() -> None:
    global _open_lock
    _open_lock = threading.RLock()
    # they belong to the parent: ending one here would export it twice
    for call in _open:
        call._ended = True
    _open.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_after_fork)  # type: ignore[attr-defined,unused-ignore]


def _opened(call: AiCall) -> None:
    with _open_lock:
        _open[call] = None
        while len(_open) > MAX_OPEN_CALLS:
            oldest, _ = _open.popitem(last=False)
            oldest._ended = True  # dropped: never exported


def end_open_calls() -> None:
    """End every open call with what it has: the SDK is closing."""
    with _open_lock:
        calls = list(_open)
    for call in calls:
        safe(call._finisher or call.end)


tracecontext.register_open_span_closer(end_open_calls)


def _closed(call: AiCall) -> None:
    with _open_lock:
        _open.pop(call, None)


_USAGE_KEYS = (
    "gen_ai.usage.input_tokens",
    "gen_ai.usage.output_tokens",
    "gen_ai.usage.cache_read.input_tokens",
    "gen_ai.usage.cache_write.input_tokens",
)


def safe(function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Run a piece of telemetry: it must never break the caller.

    Only the type of a failure is logged, its message could quote content.
    """
    try:
        return function(*args, **kwargs)
    except Exception as error:  # noqa: BLE001
        safe_log(error)
        return None


def safe_log(error: Exception) -> None:
    log.debug("AI call recording failed: %s", type(error).__name__)


class with_conversation:
    """Give ``gen_ai.conversation.id`` to every AI call made inside the block.

    Follows :mod:`contextvars`: concurrent threads and asyncio tasks keep
    their own conversation.
    """

    def __init__(self, conversation_id: str) -> None:
        self._id = conversation_id
        self._entered: list[tuple[_Entered, Token[_Entered | None]]] = []

    def __enter__(self) -> None:
        entered = _Entered(self._id)
        self._entered.append((entered, _conversation.set(entered)))

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        try:
            entered, token = self._entered.pop()
            entered.open = False
            _conversation.reset(token)
        except (ValueError, IndexError):
            # left from another context (a generator closed by another task)
            pass


@dataclass(frozen=True)
class Snapshot:
    """What a call takes from the place the application made it."""

    conversation: str | None
    parent: Any  # an OpenTelemetry context
    entered: _Entered | None = None

    def or_made_in(self, made: Snapshot) -> Snapshot:
        """For an object that sends many times: what is current at this send, or,
        when nothing is, what it was made in as far as that is still open."""
        from opentelemetry import trace

        if self.conversation or trace.get_current_span(self.parent).get_span_context().is_valid:
            return self  # even in part: never completed from elsewhere
        conversation, parent = None, self.parent
        if made.entered is not None and made.entered.open:
            conversation = made.entered.id
        if trace.get_current_span(made.parent).is_recording():
            parent = made.parent
        return Snapshot(conversation, parent, made.entered)


def _scope_parent(scope: Scope) -> Any:
    """A remote parent from the scope's span, or None when it has no span."""
    from opentelemetry import context, trace

    if not scope.trace_id or not scope.span_id:
        return None
    try:
        trace_id, span_id = int(scope.trace_id, 16), int(scope.span_id, 16)
    except ValueError:
        return None
    sampled = scope.trace_sampled is not False
    span_context = trace.SpanContext(
        trace_id=trace_id,
        span_id=span_id,
        is_remote=True,
        trace_flags=trace.TraceFlags(trace.TraceFlags.SAMPLED if sampled else 0),
        trace_state=trace.TraceState.from_header([scope.trace_state])
        if scope.trace_state
        else None,
    )
    if not span_context.is_valid:
        return None
    return trace.set_span_in_context(trace.NonRecordingSpan(span_context), context.Context())


def capture(scope: Scope | None = None) -> Snapshot | None:
    """Conversation and parent span of a call made here; None without the SDK."""
    if tracecontext.registered_tracer() is None:
        return None
    from opentelemetry import context, trace

    parent = _scope_parent(scope) if scope is not None else None
    if parent is None and trace.get_current_span().get_span_context().is_valid:
        parent = context.get_current()
    if parent is None:
        parent = _scope_parent(get_current_scope())
    # an empty context starts a new trace
    entered = _conversation.get()
    return Snapshot(
        entered.id if entered else None,
        parent if parent is not None else context.Context(),
        entered,
    )


@contextmanager
def entered(snapshot: Snapshot) -> Generator[None]:
    """Run a step of a helper where the application created it."""
    from opentelemetry import context

    conversation = _conversation.set(snapshot.entered)
    token = context.attach(snapshot.parent)
    try:
        yield
    finally:
        context.detach(token)
        _conversation.reset(conversation)


def _text(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


class AiCall:
    """Handle of one call. Every method is safe: nothing is raised to the caller.

    Also a context manager, which records an escaping exception and ends.
    """

    def __init__(
        self, span: Any = None, capture_content: bool = False, operation: str = "chat"
    ) -> None:
        self._span = span
        self._operation = operation
        # ends the call with what was received, for calls still open at close
        self._finisher: Callable[[], None] | None = None
        self.capture_content = capture_content
        self._attributes: dict[str, Any] = {}
        self._exception: dict[str, str] | None = None
        self._ended = span is None
        if span is not None:
            _opened(self)

    def record_usage(
        self,
        *,
        input_tokens: int | None = None,
        output_tokens: int | None = None,
        cache_read_input_tokens: int | None = None,
        cache_write_input_tokens: int | None = None,
    ) -> None:
        """Token counts. ``input_tokens`` is all input tokens, cached ones included."""
        values = (input_tokens, output_tokens, cache_read_input_tokens, cache_write_input_tokens)
        for key, value in zip(_USAGE_KEYS, values, strict=True):
            if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                self._attributes[key] = value

    def record_response(
        self,
        *,
        model: str | None = None,
        id: str | None = None,
        finish_reasons: Sequence[str | None] | None = None,
        output_messages: Sequence[Mapping[str, Any]] | None = None,
        tool_result: Any = None,
    ) -> None:
        """What came back. Messages and tool results need ``capture_content``."""
        safe(self._record_response, model, id, finish_reasons, output_messages, tool_result)

    def _record_response(
        self, model: Any, id: Any, finish_reasons: Any, output_messages: Any, tool_result: Any
    ) -> None:
        if _text(model):
            self._attributes["gen_ai.response.model"] = model
        if _text(id):
            self._attributes["gen_ai.response.id"] = id
        reasons = [r for r in finish_reasons or () if _text(r)]
        if reasons:
            self._attributes["gen_ai.response.finish_reasons"] = reasons
        if not self.capture_content:
            return
        if output_messages:
            self._attributes["gen_ai.output.messages"] = _content.messages_json(output_messages)
        if tool_result is not None:
            self._attributes["gen_ai.tool.call.result"] = _content.value_json(tool_result)

    def record_error(self, error: BaseException) -> None:
        """Mark the call failed. The message is recorded only with ``capture_content``."""
        safe(self._record_error, error)

    def _record_error(self, error: BaseException) -> None:
        status = getattr(error, "status_code", None)
        if isinstance(status, int):
            self._attributes["http.response.status_code"] = status
        details: dict[str, str] = {}
        # an error of an embedding can quote its input, which is never recorded
        if self.capture_content and self._operation != "embeddings":
            details["exception.message"] = _content.clamp_text(str(error))
            stack = "".join(traceback.format_exception(type(error), error, error.__traceback__))
            details["exception.stacktrace"] = _content.clamp_text(stack)
        self.fail(type(error).__name__, details)

    def fail(self, error_type: str, details: Mapping[str, str] | None = None) -> None:
        """Failed with a given type; ``details`` holds what may quote the prompt."""
        if self._ended or self._exception is not None:
            return
        self._exception = {"exception.type": error_type, **(details or {})}
        self._attributes["error.type"] = error_type

    def end(self, end_time: int | None = None) -> None:
        """Finish the span. Later calls on the handle do nothing."""
        if self._ended:
            return
        self._ended = True
        self._finisher = None
        safe(_closed, self)
        safe(self._finish, end_time)

    def _finish(self, end_time: int | None) -> None:
        from opentelemetry.trace import Status, StatusCode

        self._span.set_attributes(self._attributes)
        if self._exception is not None:
            self._span.add_event("exception", self._exception)
            message = self._exception.get("exception.message", self._exception["exception.type"])
            self._span.set_status(Status(StatusCode.ERROR, message))
        self._span.end(end_time=end_time or time.time_ns())

    def __enter__(self) -> AiCall:  # noqa: PYI034
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if exc is not None and not isinstance(exc, GeneratorExit):
            self.record_error(exc)
        self.end()


def begin_call(
    snapshot: Snapshot,
    *,
    operation: str,
    provider: str | None,
    model: str | None,
    conversation_id: str | None,
    capture_content: bool,
    tool_name: str | None = None,
    input_messages: Any = None,
    system_instructions: Any = None,
    tool_arguments: Any = None,
) -> AiCall | None:
    """Start the span of a call, or None without an initialised SDK."""
    tracer = tracecontext.registered_tracer()
    if tracer is None:
        return None
    from opentelemetry.trace import SpanKind

    is_tool = operation == "execute_tool"
    subject = _text(tool_name if is_tool else model)
    attributes: dict[str, Any] = {"gen_ai.operation.name": operation}
    for key, value in (
        ("gen_ai.provider.name", provider),
        ("gen_ai.request.model", model),
        ("gen_ai.tool.name", tool_name),
        ("gen_ai.conversation.id", conversation_id),
    ):
        if _text(value):
            attributes[key] = value
    if capture_content:
        # separately: content that cannot be serialised must not lose the call
        if system_instructions:
            text = safe(_content.parts_json, system_instructions)
            if text:
                attributes["gen_ai.system_instructions"] = text
        # the input of an embedding is not a conversation: never recorded
        if input_messages and operation != "embeddings":
            text = safe(_content.messages_json, input_messages)
            if text:
                attributes["gen_ai.input.messages"] = text
        if tool_arguments is not None:
            text = safe(_content.value_json, tool_arguments, False)
            if text:
                attributes["gen_ai.tool.call.arguments"] = text
    span = tracer.start_span(
        f"{operation} {subject}" if subject else operation,
        context=snapshot.parent,
        kind=SpanKind.INTERNAL if is_tool else SpanKind.CLIENT,
        attributes=attributes,
    )
    return AiCall(span, capture_content, operation)


def start_ai_call(
    *,
    operation: str = "chat",
    provider: str | None = None,
    model: str | None = None,
    conversation_id: str | None = None,
    tool_name: str | None = None,
    capture_content: bool = False,
    input_messages: Sequence[Mapping[str, Any]] | None = None,
    system_instructions: Sequence[Mapping[str, Any]] | None = None,
    tool_arguments: Any = None,
    scope: Scope | None = None,
) -> AiCall:
    """Record a call made without a wrapped client, or a tool your code runs.

    ``operation`` is ``chat``, ``text_completion``, ``generate_content``,
    ``embeddings`` or ``execute_tool`` (with ``tool_name``). Messages are in
    the OpenTelemetry GenAI shape and, like tool arguments, recorded only with
    ``capture_content``. Without an initialised SDK the handle does nothing.
    """
    try:
        snapshot = capture(scope)
        if snapshot is not None:
            call = begin_call(
                snapshot,
                operation=operation,
                provider=provider,
                model=model,
                conversation_id=conversation_id or snapshot.conversation,
                capture_content=capture_content is True,
                tool_name=tool_name,
                input_messages=input_messages,
                system_instructions=system_instructions,
                tool_arguments=tool_arguments,
            )
            if call is not None:
                return call
    except Exception as error:  # noqa: BLE001
        safe_log(error)
    return AiCall()
