"""Record calls to language models as spans, shown by LogTide as conversations.

    from logtide_sdk.ai import with_conversation, wrap_openai
    from logtide_sdk.otel import configure_tracing

    configure_tracing(dsn=..., service="support-bot")
    client = wrap_openai(OpenAI())
    with with_conversation(ticket_id):
        client.chat.completions.create(model="gpt-4o", messages=messages)

Spans go through the OpenTelemetry preset (``logtide-sdk[otel]``). Without
``configure_tracing`` the wrapped clients behave as if they were not wrapped.
Neither ``openai`` nor ``anthropic`` is imported by this package.
"""

from logtide_sdk.ai._call import AiCall, start_ai_call, with_conversation
from logtide_sdk.ai._wrap import wrap_anthropic, wrap_openai

__all__ = ["AiCall", "start_ai_call", "with_conversation", "wrap_anthropic", "wrap_openai"]
