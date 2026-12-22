<p align="center">
  <img src="https://raw.githubusercontent.com/logtide-dev/logtide/main/docs/images/logo.png" alt="LogTide Logo" width="400">
</p>

<h1 align="center">LogTide Python SDK</h1>

<p align="center">
  <a href="https://pypi.org/project/logtide-sdk/"><img src="https://img.shields.io/pypi/v/logtide-sdk?color=blue" alt="PyPI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/Python-3.10+-blue.svg" alt="Python"></a>
  <a href="https://github.com/logtide-dev/logtide-python/releases"><img src="https://img.shields.io/github/v/release/logtide-dev/logtide-python" alt="Release"></a>
</p>

<p align="center">
  Official Python SDK for <a href="https://logtide.dev">LogTide</a> — self-hosted log management with async client, logging integration, batching, retry, circuit breaker, and middleware.
</p>

---

## Features

- **Sync & async clients** — `LogTideClient` (requests) and `AsyncLogTideClient` (aiohttp)
- **stdlib `logging` integration** — drop-in `LogTideHandler` for existing logging setups
- **structlog integration** — `LogTideProcessor` to forward structlog events (optional, no hard dependency)
- **Automatic batching** with configurable size and interval
- **Retry logic** with exponential backoff
- **Circuit breaker** pattern for fault tolerance
- **Payload limits** — field truncation, base64 removal, field exclusion, max entry size
- **Max buffer size** with silent drop policy to prevent memory leaks
- **Query API** for searching and filtering logs
- **Live tail** with Server-Sent Events (SSE)
- **Distributed tracing** — OpenTelemetry preset exporting spans to LogTide, W3C `traceparent` propagation, logs correlated with the active span
- **AI calls** recorded as spans, with conversations, tokens and errors, for the OpenAI and Anthropic clients and any other provider
- **Global metadata** added to all logs
- **Structured exception serialization** with parsed stack frames
- **Internal metrics** (logs sent, errors, latency, circuit breaker trips)
- **Flask, Django, FastAPI & Starlette middleware** for auto-logging HTTP requests
- **Full Python 3.10+ support** with type hints

## Requirements

- Python 3.10 or higher

## Installation

```bash
pip install logtide-sdk
```

### Optional Dependencies

```bash
# Async client (AsyncLogTideClient)
pip install logtide-sdk[async]

# Flask middleware
pip install logtide-sdk[flask]

# Django middleware
pip install logtide-sdk[django]

# FastAPI middleware
pip install logtide-sdk[fastapi]

# Starlette middleware (standalone, without FastAPI)
pip install logtide-sdk[starlette]

# OpenTelemetry tracing preset (spans exported to LogTide)
pip install logtide-sdk[otel]

# AI calls (needs otel, plus the client you use)
pip install logtide-sdk[otel,openai]
pip install logtide-sdk[otel,anthropic]

# Install all extras
pip install logtide-sdk[async,flask,django,fastapi,starlette,otel,openai,anthropic]
```

## Quick Start

```python
from logtide_sdk import LogTideClient, ClientOptions

client = LogTideClient(
    ClientOptions(
        api_url='http://localhost:8080',
        api_key='lp_your_api_key_here',
    )
)

client.info('api-gateway', 'Server started', {'port': 3000})
client.error('database', 'Connection failed', Exception('Timeout'))

# Graceful shutdown (also registered automatically via atexit)
client.close()
```

---

## Configuration Options

### Basic Options

| Option           | Type  | Default      | Description                                        |
| ---------------- | ----- | ------------ | -------------------------------------------------- |
| `api_url`        | `str` | **required** | Base URL of your LogTide instance                  |
| `api_key`        | `str` | **required** | Project API key (starts with `lp_`)                |
| `batch_size`     | `int` | `100`        | Logs per request (at most 1000); a full one is sent at once |
| `flush_interval` | `int` | `5000`       | Auto-flush interval in ms                          |
| `hostname`       | `str` | system's     | Host name sent with every entry, `""` sends none   |

### Advanced Options

| Option                      | Type                   | Default    | Description                                       |
| --------------------------- | ---------------------- | ---------- | ------------------------------------------------- |
| `max_buffer_size`           | `int`                  | `20000`    | Most entries held; past it the oldest are dropped |
| `max_buffer_bytes`          | `int`                  | 16 MiB     | The same limit in bytes                           |
| `max_batch_bytes`           | `int`                  | 5 MiB      | Most bytes in one request                         |
| `max_retries`               | `int`                  | `30`       | Retries of one batch, about five minutes          |
| `retry_delay_ms`            | `int`                  | `1000`     | First retry pause, doubles up to 10 s             |
| `request_timeout_ms`        | `int`                  | `30000`    | Longest one whole request may take                |
| `flush_timeout_ms`          | `int`                  | `10000`    | Longest `flush()` and `close()` wait              |
| `circuit_breaker_threshold` | `int`                  | `5`        | Failures before pausing, `0` disables             |
| `circuit_breaker_reset_ms`  | `int`                  | `10000`    | Pause before trying again                         |
| `debug`                     | `bool`                 | `False`    | Print debug output to console                     |
| `global_metadata`           | `dict`                 | `{}`       | Metadata merged into every log entry              |
| `auto_trace_id`             | `bool`                 | `False`    | Auto-generate a W3C trace ID per log              |
| `payload_limits`            | `PayloadLimitsOptions` | see below  | Safeguards against oversized payloads             |

### Delivery

Logging never waits for the server: entries are buffered and a background thread (a task for the
async client) sends them, oldest first, one request at a time.

- While the server is unreachable, or answers `408`, `429` or `5xx`, the batch is kept and retried.
  `Retry-After` is obeyed. After an outage everything still buffered is delivered, in order.
- A request refused with `400` or `413` is split until the bad entry is alone, so it costs only itself.
  After two whole batches in a row are refused, the next ones are sent once and dropped, with one
  warning, until one is accepted.
- `401`, `403` and other `4xx` drop the batch. A refused key is warned about once, on the
  `logtide_sdk` logger.
- When the buffer is full the oldest entries go. `get_metrics().logs_dropped` counts every entry lost.
- `flush()` returns `True` when what was buffered got through, within `flush_timeout_ms`.
  `close()` flushes, then drops and counts what is left.
- Delivery is at least once: a request that timed out may already have been stored.

Scripts and workers: `close()` runs at exit, so a script can simply end; with the server down it
waits up to `flush_timeout_ms`. A client created before `fork()` (gunicorn `--preload`, Celery
prefork) works in the child, which starts with an empty buffer while the parent sends its own.
Children of `multiprocessing` are flushed when they end, and so are Celery's prefork workers, on
their `worker_process_shutdown` signal: nothing to add to your app. A process ended with
`os._exit()`, or killed, loses what is buffered: close the client first.

With the async client call `await client.close()` (or use `async with`). If you do not, what is left
is sent at exit, without the event loop.

The spans of `configure_tracing` follow the same rules (a span batch is retried, split and counted
the same way); `get_span_metrics()` in `logtide_sdk.otel` returns their counters.

### Payload Limits

`PayloadLimitsOptions` prevents 413 errors from oversized entries.

| Field               | Default               | Description                              |
| ------------------- | --------------------- | ---------------------------------------- |
| `max_field_size`    | `10 * 1024` (10 KB)   | Max length of any single string field    |
| `max_log_size`      | `100 * 1024` (100 KB) | Max total serialized entry size          |
| `exclude_fields`    | `[]`                  | Field names replaced with `"[EXCLUDED]"` |
| `truncation_marker` | `"...[TRUNCATED]"`    | Appended to truncated strings            |

```python
from logtide_sdk import LogTideClient, ClientOptions, PayloadLimitsOptions

client = LogTideClient(
    ClientOptions(
        api_url='http://localhost:8080',
        api_key='lp_your_api_key_here',
        payload_limits=PayloadLimitsOptions(
            max_field_size=5 * 1024,
            exclude_fields=['password', 'token'],
        ),
    )
)
```

Embedded files are replaced with `"[BASE64 DATA REMOVED: N bytes]"`: `data:` URIs, and base64
of 4 KiB or more that does not decode to text. Ids, hashes, tokens and paths are kept, trimmed by
length like any other string. Integers beyond 2^53 are sent as strings, so they keep their digits.

---

## Sync Client

### Logging Methods

```python
client.debug('service', 'Debug message')
client.info('service', 'Info message', {'userId': 123})
client.warn('service', 'Warning message')
client.error('service', 'Error message', {'custom': 'data'})
client.critical('service', 'Critical message')
```

### Exception Auto-Serialization

Pass an `Exception` directly to `error()` or `critical()` — it is serialized automatically:

```python
try:
    raise RuntimeError('Database timeout')
except Exception as e:
    client.error('database', 'Query failed', e)
```

Generated metadata:

```json
{
  "exception": {
    "type": "RuntimeError",
    "message": "Database timeout",
    "language": "python",
    "stacktrace": [{ "file": "app.py", "function": "run_query", "line": 42 }],
    "raw": "Traceback (most recent call last):\n  ..."
  }
}
```

`stacktrace` starts where the exception was thrown and runs outwards (at most the innermost 100
frames): LogTide groups errors by it. `raw` is the usual Python traceback.

---

## Async Client

`AsyncLogTideClient` is the async equivalent, using `aiohttp`. Best used as an async context manager.

```bash
pip install logtide-sdk[async]
```

```python
import asyncio
from logtide_sdk import AsyncLogTideClient, ClientOptions

async def main():
    async with AsyncLogTideClient(ClientOptions(
        api_url='http://localhost:8080',
        api_key='lp_your_api_key_here',
    )) as client:
        await client.info('my-service', 'Hello from async!')
        await client.error('my-service', 'Something failed', Exception('oops'))

asyncio.run(main())
```

Manual lifecycle (without context manager):

```python
client = AsyncLogTideClient(options)
await client.start()   # starts background flush loop
try:
    await client.info('svc', 'message')
finally:
    await client.close()
```

All sync logging, query, stream, and metrics methods have async equivalents.

---

## stdlib `logging` Integration

`LogTideHandler` is a standard `logging.Handler` — drop it into any existing logging setup.

```python
import logging
from logtide_sdk import LogTideClient, ClientOptions, LogTideHandler

client = LogTideClient(ClientOptions(
    api_url='http://localhost:8080',
    api_key='lp_your_api_key_here',
))

handler = LogTideHandler(client=client, service='my-service')
handler.setLevel(logging.WARNING)

logger = logging.getLogger(__name__)
logger.addHandler(handler)

# These are forwarded to LogTide automatically
logger.warning('Low disk space')
logger.error('Unhandled exception', exc_info=True)
```

Exception info is serialized with full structured stack frames when `exc_info=True` is used.

---

## structlog Integration

`LogTideProcessor` is a [structlog](https://www.structlog.org/) processor that forwards events to
LogTide. `structlog` is not a hard dependency — install it separately if you use this integration.

```python
import structlog
from logtide_sdk import LogTideClient, ClientOptions
from logtide_sdk.structlog import LogTideProcessor

client = LogTideClient(ClientOptions(
    api_url='http://localhost:8080',
    api_key='lp_your_api_key_here',
))

structlog.configure(
    processors=[
        structlog.processors.add_log_level,
        LogTideProcessor(client=client, service='my-service'),
        structlog.processors.JSONRenderer(),
    ],
)

log = structlog.get_logger()
log.info('user signed in', user_id=42, plan='pro')
log.error('payment failed', order_id='o_123', exc_info=True)
```

Non-reserved event fields (e.g. `user_id`, `plan`) are sent as metadata, the log level is mapped
to LogTide's levels, and `exc_info` is serialized into structured exception metadata. Metadata
values that aren't natively JSON-serializable (Pydantic models, dataclasses, sets, `datetime`,
`UUID`, …) are handled automatically.

---

## Tracing

### OpenTelemetry preset

`configure_tracing` sets up the official OpenTelemetry SDK to export spans to LogTide
(`/v1/otlp/traces`, `X-API-Key`), registers the global tracer provider and the W3C propagator,
and makes every log captured inside a span carry that span's `trace_id` and `span_id`.

```bash
pip install logtide-sdk[otel]
```

```python
from logtide_sdk.otel import configure_tracing

provider = configure_tracing(
    dsn='https://lp_your_api_key_here@logs.example.com',  # or api_url=... + api_key=...
    service='checkout',
    environment='production',   # deployment.environment
    release='1.4.2',            # service.version
    traces_sample_rate=0.25,    # applies to root spans only
)

# on shutdown
provider.shutdown()
```

| Parameter            | Type            | Default | Description                                                |
| -------------------- | --------------- | ------- | ---------------------------------------------------------- |
| `dsn`                | `str \| None`   | `None`  | `https://key@host`; alternative to `api_url` + `api_key`   |
| `api_url`, `api_key` | `str \| None`   | `None`  | LogTide base URL and API key                               |
| `service`            | `str`           | —       | `service.name`                                             |
| `environment`        | `str \| None`   | `None`  | `deployment.environment`                                   |
| `release`            | `str \| None`   | `None`  | `service.version`                                          |
| `traces_sample_rate` | `float`         | `1.0`   | Fraction of root traces kept, 0.0 to 1.0                   |
| `set_global`         | `bool`          | `True`  | Install the provider and the W3C propagator globally      |

Sampling happens once per trace. The rate applies only to roots and is decided by trace id;
children and requests carrying a `traceparent` follow the parent (flag `00` means the spans are
not exported, the logs still are). A kept root with a rate below 1.0 carries `tracestate: ot=th:<threshold>`
so LogTide can scale the counts, and the `tracestate` is passed on to downstream services.

Spans are created with the standard OpenTelemetry API:

```python
tracer = provider.get_tracer('checkout')

with tracer.start_as_current_span('charge-card') as span:
    span.set_attribute('order.id', 42)
    client.info('charging card')        # carries this span's trace_id and span_id
```

### Web frameworks

With the preset configured, the Flask, Django, FastAPI and Starlette middleware use the OpenTelemetry
server span of the request, so request logs and spans share one trace id:

- If the official instrumentor created the span (`opentelemetry-instrumentation-flask`, `-django`,
  `-fastapi`, `-asgi`), the middleware uses it. Instrument first, then add the LogTide middleware.
- Otherwise the middleware starts the `SERVER` span itself, named `GET /users/<int:id>` from the route
  template (just `GET` when no route matched, never the raw path), continues an inbound `traceparent`,
  records unhandled exceptions on the span and marks HTTP 5xx as errors.

Without the preset the middleware still reads the inbound `traceparent` and tags the logs with its
trace id; spans are not created.

### Outgoing calls

For `requests` and `httpx` use the official instrumentors, they create the client span and send the
`traceparent` and `tracestate` headers:

```bash
pip install opentelemetry-instrumentation-requests opentelemetry-instrumentation-httpx
```

```python
from opentelemetry.instrumentation.requests import RequestsInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXInstrumentor

RequestsInstrumentor().instrument()
HTTPXInstrumentor().instrument()
```

For any other HTTP client, `inject_traceparent` adds the headers from the active span (with its real
sampled flag and `tracestate`), or from the current scope when there is no span:

```python
from logtide_sdk.tracecontext import inject_traceparent

headers = {}
inject_traceparent(headers)
my_client.get(url, headers=headers)
```

### Trace IDs without OpenTelemetry

Trace IDs are 32 lowercase hex characters (W3C format). Set one by hand when you need to correlate
logs yourself:

```python
client.set_trace_id('4bf92f3577b34da6a3ce929d0e0e4736')

client.info('api', 'Request received')
client.info('db', 'Querying users')

client.set_trace_id(None)  # clear
```

```python
with client.with_trace_id('4bf92f3577b34da6a3ce929d0e0e4736'):
    client.info('api', 'Processing in context')
# Trace ID automatically restored after block

with client.with_new_trace_id():
    client.info('worker', 'Background job started')
```

An explicit `trace_id` wins over the active span, which wins over the scope and the client-level ID.

---

## AI calls

`logtide_sdk.ai` records calls to language models as spans, which LogTide shows as conversations
with tokens and cost. The `openai` (1.92 or newer) and `anthropic` (0.60 or newer) clients are
optional: install the one you use. Importing the SDK loads neither.

```bash
pip install logtide-sdk[otel,openai,anthropic]
```

```python
from anthropic import Anthropic
from openai import OpenAI

from logtide_sdk.ai import with_conversation, wrap_anthropic, wrap_openai
from logtide_sdk.otel import configure_tracing

configure_tracing(dsn='https://lp_your_api_key_here@logs.example.com', service='support-bot')

openai_client = wrap_openai(OpenAI())
claude = wrap_anthropic(Anthropic())

with with_conversation(ticket_id):
    with openai_client.chat.completions.stream(model='gpt-4o', messages=messages) as stream:
        print(stream.get_final_completion().choices[0].message.content)
```

The wrapped client is a copy of yours, still an instance of its class, sharing its connections. Your client is
left as it was. Sync and async clients give the same results, errors and streams as before, and
without `configure_tracing` nothing is recorded.

Recorded calls:

- OpenAI: chat completions, responses and embeddings, also through `parse`, `stream`,
  `with_raw_response` and `with_streaming_response`
- Anthropic: `messages.create` and `beta.messages.create`, also through `parse`, `stream`,
  `tool_runner`, message threads, `with_raw_response` and `with_streaming_response`

Each call is one span, retries included. Streams, tool runners and threads often send their
requests later: they keep the conversation and the parent span that were current when you called
them, and the tools of a tool runner run in that context too.

### Options

```python
wrap_openai(
    client,
    capture_content=False,     # default: no prompts, answers, tool arguments or error messages
    conversation_id='abc',     # for every call of this client; with_conversation() wins over it
    provider='groq',           # for OpenAI or Anthropic compatible providers
    scope=scope,               # parent span, from logtide_sdk.Scope
    keep_client_telemetry=False,  # see "Clients with their own spans"
)
```

Without either, the `conversation` of a Responses request is used. A call is a child of the span
of `scope`, or of the active OpenTelemetry span, or of the span of the current LogTide scope.
Otherwise it starts its own trace.

### Content

Content is off by default. With it off, a failed call records the error type and the HTTP status,
never the provider's message, which can quote the prompt.

With `capture_content=True` messages and system instructions are recorded in the OpenTelemetry
GenAI shape. Images, audio, documents and embedded MCP resources are replaced by their type and
size, and their links are left out, also inside tool results. A URL written in ordinary text or in
the arguments of a tool stays. Errors of embedding calls are recorded without their message. The input of an embedding
is never recorded. Each attribute is kept under 10 240 characters: the oldest messages are dropped
first, then long strings are shortened.

### Tokens

`gen_ai.usage.input_tokens` is always all input tokens, cached ones included, also for Anthropic,
which counts them apart. When Anthropic reports `usage.iterations`, its entries are added up. A
value the provider does not send is left out. Streaming options are never added for you: to get
token counts on OpenAI chat streams pass `stream_options={'include_usage': True}`.

### Other providers and tools

```python
from logtide_sdk.ai import start_ai_call

with start_ai_call(provider='mistral', model='mistral-large-latest') as call:
    answer = ask_mistral(question)
    call.record_response(model=answer.model, id=answer.id, finish_reasons=['stop'])
    call.record_usage(input_tokens=answer.prompt_tokens, output_tokens=answer.completion_tokens)

# a tool your code runs for the model
with start_ai_call(operation='execute_tool', tool_name='get_order',
                   capture_content=True, tool_arguments=args) as call:
    call.record_response(tool_result=get_order(**args))
```

An exception that leaves the `with` block is recorded and raised again. Without the block, use
`record_error` and `end`. `input_tokens` must include cached tokens.

### Clients with their own spans

Recent versions of the `anthropic` client create their own OpenTelemetry spans, which
`configure_tracing` would send to LogTide too, counting every call twice. `wrap_anthropic` turns
them off on the client it returns. Your own client keeps them.

This includes the spans of the client's tool runner (the run and each tool it executes): nothing is
recorded in their place. To see the tools, record them yourself with
`start_ai_call(operation='execute_tool', tool_name=...)`.

With `keep_client_telemetry=True` the client's spans stay on, for example when they go to another
backend. If they reach LogTide as well, calls are counted twice.

### Limits

- A stream span ends when the stream is read to the end, fails or is closed. A stream left with
  `break` and never closed ends when Python collects it, at the latest when `provider.shutdown()`
  is called or the process exits, with the time of the last data received. Use `with` to end it at
  once.
- A call whose coroutine is never awaited records nothing. At most 1000 calls can be open at once:
  past that the oldest one is dropped without being exported.
- A raw response body you read yourself (`iter_bytes`, `iter_lines`) gives a span without usage or
  response details.
- OpenAI's `ResponsesToolRunner` receives the client only when you `run()` or `iterate()` it and
  keeps no context of its own: its requests use the one in which they are sent. Call `run()`, or
  iterate the whole of `iterate()`, inside `with_conversation`.
- Not recorded: the legacy completions endpoint, the Assistants, Realtime and websocket APIs,
  batches, token counting and reading back a background response.

---

## Query API

### Basic Query

```python
from datetime import datetime, timedelta
from logtide_sdk import QueryOptions, LogLevel

result = client.query(
    QueryOptions(
        service='api-gateway',
        level=LogLevel.ERROR,
        from_time=datetime.now() - timedelta(hours=24),
        to_time=datetime.now(),
        limit=100,
        offset=0,
    )
)

print(f"Found {result.total} logs")
for log in result.logs:
    print(log)
```

### Full-Text Search

```python
result = client.query(QueryOptions(q='timeout', limit=50))
```

### Get Logs by Trace ID

```python
logs = client.get_by_trace_id('4bf92f3577b34da6a3ce929d0e0e4736')
```

### Aggregated Statistics

```python
from logtide_sdk import AggregatedStatsOptions

stats = client.get_aggregated_stats(
    AggregatedStatsOptions(
        from_time=datetime.now() - timedelta(days=7),
        to_time=datetime.now(),
        interval='1h',
    )
)

for service in stats.top_services:
    print(f"{service['service']}: {service['count']} logs")
```

---

## Live Streaming (SSE)

`stream()` runs in a background daemon thread and returns immediately with a stop function.

```python
def handle_log(log):
    print(f"[{log['time']}] {log['level']}: {log['message']}")

stop = client.stream(
    on_log=handle_log,
    on_error=lambda e: print(f"Stream error: {e}"),
    filters={'service': 'api-gateway', 'level': 'error'},
)

# ... later, to stop:
stop()
```

Async streaming runs as a cancellable coroutine:

```python
task = asyncio.create_task(client.stream(on_log=handle_log))
# ... later:
task.cancel()
```

---

## Metrics

```python
metrics = client.get_metrics()

print(f"Logs sent:              {metrics.logs_sent}")
print(f"Logs dropped:           {metrics.logs_dropped}")
print(f"Errors:                 {metrics.errors}")
print(f"Retries:                {metrics.retries}")
print(f"Avg latency:            {metrics.avg_latency_ms:.1f}ms")
print(f"Circuit breaker trips:  {metrics.circuit_breaker_trips}")

print(client.get_circuit_breaker_state())  # CLOSED | OPEN | HALF_OPEN

client.reset_metrics()
```

---

## Middleware Integration

### Flask

```python
from flask import Flask
from logtide_sdk import LogTideClient, ClientOptions
from logtide_sdk.middleware import LogTideFlaskMiddleware

app = Flask(__name__)
client = LogTideClient(ClientOptions(
    api_url='http://localhost:8080',
    api_key='lp_your_api_key_here',
))

LogTideFlaskMiddleware(
    app,
    client=client,
    service_name='flask-api',
    log_requests=True,
    log_responses=True,
    skip_paths=['/metrics'],
)
```

### Django

```python
# settings.py
from logtide_sdk import LogTideClient, ClientOptions

LOGTIDE_CLIENT = LogTideClient(ClientOptions(
    api_url='http://localhost:8080',
    api_key='lp_your_api_key_here',
))
LOGTIDE_SERVICE_NAME = 'django-api'

MIDDLEWARE = [
    'logtide_sdk.middleware.LogTideDjangoMiddleware',
    # ...
]
```

### FastAPI

```python
from fastapi import FastAPI
from logtide_sdk import LogTideClient, ClientOptions
from logtide_sdk.middleware import LogTideFastAPIMiddleware

app = FastAPI()
client = LogTideClient(ClientOptions(
    api_url='http://localhost:8080',
    api_key='lp_your_api_key_here',
))

app.add_middleware(LogTideFastAPIMiddleware, client=client, service_name='fastapi-api')
```

### Starlette (standalone)

```bash
pip install logtide-sdk[starlette]
```

```python
from starlette.applications import Starlette
from logtide_sdk import LogTideClient, ClientOptions
from logtide_sdk.middleware import LogTideStarletteMiddleware

app = Starlette()
client = LogTideClient(ClientOptions(
    api_url='http://localhost:8080',
    api_key='lp_your_api_key_here',
))

app.add_middleware(LogTideStarletteMiddleware, client=client, service_name='starlette-api')
```

All middleware auto-logs requests, responses (with duration and status code), and errors (with serialized exception metadata). Health check paths (`/health`, `/healthz`) are skipped by default.

Trace context comes from the inbound W3C `traceparent` header. With the [OpenTelemetry preset](#opentelemetry-preset) configured the logs carry the `trace_id` and `span_id` of the request's server span (see [Web frameworks](#web-frameworks)).

---

## Examples

See the [examples/](./examples) directory for complete working examples:

- **[basic.py](./examples/basic.py)** - Simple usage
- **[advanced.py](./examples/advanced.py)** - All advanced features

---

## Best Practices

### Use Global Metadata

```python
client = LogTideClient(ClientOptions(
    api_url='http://localhost:8080',
    api_key='lp_your_api_key_here',
    global_metadata={
        'env': os.getenv('APP_ENV', 'production'),
        'version': '2.0.0',
        'region': 'eu-west-1',
    },
))
```

### Monitor Metrics in Production

```python
import threading

def _monitor():
    while True:
        m = client.get_metrics()
        if m.logs_dropped > 0:
            print(f"WARNING: {m.logs_dropped} logs dropped")
        if m.circuit_breaker_trips > 0:
            print("ERROR: Circuit breaker tripped")
        time.sleep(60)

threading.Thread(target=_monitor, daemon=True).start()
```

---

## Contributing

Contributions are welcome! Please see [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

## License

MIT License — see [LICENSE](LICENSE) for details.

## Links

- [LogTide Website](https://logtide.dev)
- [Documentation](https://logtide.dev/docs/sdks/python/)
- [GitHub Issues](https://github.com/logtide-dev/logtide-python/issues)
