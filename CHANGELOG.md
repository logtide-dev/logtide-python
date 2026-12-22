# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.13.0] - 2026-12-21

### Fixed

- **Logs lost after a server outage.** The whole buffer went in one request, which the server refuses above 1000 entries, and everything was dropped; with the circuit breaker open each batch was dropped as well. Batches are now limited in entries and bytes, kept while the server is away and delivered in order when it returns
- A full buffer drops the oldest entries, not the newest
- `log()` no longer sends in the calling thread, so it never waits for retries. The async client no longer sends inside `await log()`
- A refused batch (`400`, `413`) is split until only the bad entry is dropped. When whole batches are refused twice in a row, the next are sent once and dropped until one is accepted
- A request is limited to `request_timeout_ms` as a whole, also against a server that answers a byte at a time
- The first `401` or `403` logs one warning
- Long ids, hashes, tokens and paths were replaced by `[BASE64 DATA REMOVED]`. Now only embedded files are (`data:` URIs, or binary base64 of 4 KiB or more), with their size
- `log.exception()` put the traceback in the message: the message is as written, the traceback is in the exception
- Integers beyond 2^53 are sent as strings
- The host name is sent with every entry and as `host.name` on spans; the `hostname` option changes it or turns it off
- An entry that cannot be serialised (cycle, `NaN`, lone surrogate) costs only itself, and capture never raises
- The async background task spun the CPU with `flush_interval=0`
- Forked and `multiprocessing` children deliver their entries; scripts that never call `close()` do too

### Changed

- Defaults: `max_buffer_size` 20000 (was 10000), `max_retries` 30 (was 3), `circuit_breaker_reset_ms` 10000 (was 30000). `circuit_breaker_threshold=0` now disables the breaker
- New options `max_buffer_bytes`, `max_batch_bytes`, `request_timeout_ms`, `flush_timeout_ms`
- `flush()` returns whether everything got through and accepts a timeout. `close()` keeps trying until `flush_timeout_ms` when the server is down
- Spans are buffered and sent with the same rules as logs, replacing the OpenTelemetry batch processor. `logtide_sdk.otel.get_span_metrics()` returns their counters
- A circular reference is written as `[circular]`
- Log bodies are never compressed; a large backlog is split into requests of at most `max_batch_bytes`. Span bodies over 1 MiB are compressed
- Errors are grouped by where they were thrown: stack frames now run from the throwing line outwards, at most the innermost 100. Existing error groups are made anew once after the upgrade
- An entry over its size keeps its exception, without the raw text and losing the outermost frames first. Cause chains stop at 10

### Added

- **AI calls** (`logtide_sdk.ai`): `wrap_openai` and `wrap_anthropic` return a copy of a sync or async client that records its calls as GenAI spans (model, tokens, finish reasons, errors), including streams, stream managers, tool runners, message threads and raw responses. `with_conversation` groups calls into a conversation and `start_ai_call` records any other provider or a tool your code runs
- Prompts, answers, tool arguments and error messages are recorded only with `capture_content=True`
- Extras `openai` (`>=1.92.0`) and `anthropic` (`>=0.60.0`). The spans need the `otel` extra and `configure_tracing`; without it the wrapped clients record nothing
- `tracecontext.register_tracer()` and `registered_tracer()`

- Recent `anthropic` clients create their own spans: the wrapped client has them turned off, tool runner spans included, so calls are not counted twice. `keep_client_telemetry=True` leaves them on
- Calls still open when `provider.shutdown()` runs or the process exits are exported with what was received

## [0.12.0] - 2026-12-17

### Added

- **Server spans from the middleware**: with `configure_tracing` set up, the Flask, Django and Starlette/FastAPI middleware use the active OpenTelemetry server span (official instrumentors) or start the `SERVER` span themselves. The span is named `{METHOD} {route template}` (`GET /api/users/<int:uid>`), just `{METHOD}` when no route matched, and carries `http.route`, `http.method`, `http.target` and `http.status_code`. An inbound `traceparent` (and `tracestate`) is the parent; all-zero ids are ignored
- Unhandled exceptions are recorded on the span (`exception` event with type, message and stacktrace, status ERROR); HTTP 5xx marks the span as ERROR. An exception answered with a 4xx (a Django `Http404`) keeps its event but is not an error. The span always ends, also when the client disconnects
- `logtide_sdk.otel.LogTideSampler`: parent-based sampler. The rate applies to roots only and is decided by trace id (keep when the last 56 bits are at or above `ceil((1 - rate) * 2^56)`); a kept root with a rate below 1.0 carries `tracestate: ot=th:<threshold>` so LogTide can scale counts, and children keep it
- `configure_tracing` also registers the W3C trace context and baggage propagator globally (when `set_global` is true)
- Spans created by the SDK use the instrumentation scope `logtide-python` with the SDK version
- `Scope.set_trace_context` accepts `sampled` and `trace_state`
- `tracecontext.active_trace_details()`, `register_server_span_starter()` and `start_server_span()`

### Security

- The `otel` extra now requires `opentelemetry-sdk` and `opentelemetry-exporter-otlp-proto-http` `>=1.45.2` (was `>=1.20.0`). The middleware passes the inbound `traceparent`/`tracestate` headers to the OpenTelemetry propagator, and `opentelemetry-api` before 1.45.1 and 1.45.2 had two regular expression denial of service flaws in parsing those headers (CVE-2026-114603, CVE-2026-126360), so a request from anyone could burn CPU. Upgrade the extra if you pinned an older version
- `uv.lock` (used by development and CI only, it is not shipped) is updated to patched versions of aiohttp, django, starlette, urllib3, werkzeug, sqlparse, multidict, certifi, anyio and opentelemetry. None of those advisories reach users through the SDK dependencies

### Changed

- `configure_tracing` uses `LogTideSampler` instead of `TraceIdRatioBased`. Which traces are kept for a given rate can differ from 0.11
- With the preset configured the middleware no longer generates its own trace id: request logs carry the trace and span id of the server span. Before, they had a separate generated trace id and no span id, so logs and spans did not correlate. The legacy `X-Trace-ID` header is ignored in that case
- `inject_traceparent` sends the real sampled flag (it always sent `01`) and forwards `tracestate`. Without a span, the flag and `tracestate` of the inbound request are used
- README documents the preset, the middleware behaviour and the official `requests`/`httpx` instrumentors, and no longer uses made up trace ids

## [0.11.0] - 2026-11-10

### Fixed

- **Fork safety for `LogTideClient`**: a client created before `fork()` (prefork servers such as Odoo with `workers > 0`, gunicorn `--preload`, uWSGI, Celery prefork, `multiprocessing` with the fork start method) now keeps working in the child. An `os.register_at_fork` hook recreates the buffer lock, metrics lock, circuit breaker, HTTP session and flush timer in the child, with a pid check in `log()`/`flush()` as a fallback. Previously the child inherited a dead flush timer (logs only left on a full batch or were lost on worker recycle), a shared connection pool and possibly a lock held by a thread that no longer exists (deadlock on first log). Entries still buffered at fork time stay with the parent and are not sent twice

## [0.10.0] - 2026-07-17

### Added

- **`ClientOptions.local_mode`**: turns the client into a no-op — `log()` returns before buffering, so nothing is retained or sent. Accepts `True` (always off) or `"if_unset_api_key"` (off only when no `api_key` is resolved), which lets the same code run unchanged in dev/test environments without credentials. Honoured by both `LogTideClient` and `AsyncLogTideClient`
- `api_url` and `api_key` are optional when `local_mode` is enabled: `ClientOptions(local_mode=True)` needs no endpoint, since the client never reaches the network

### Changed

- **BREAKING — `ClientOptions` field order changed**: `dsn` moved to 3rd position and `local_mode` was inserted 4th. Construction using positional arguments beyond `api_url`/`api_key` now binds to different fields — `ClientOptions(url, key, 200)` previously set `batch_size`, and now raises `DsnParseError`. Keyword arguments are unaffected
- `api_url` and `api_key` now default to `None` instead of `""`
- A missing `api_url` and a missing `api_key` now raise separate, specific `ValueError` messages instead of a single combined "Either dsn or api_url + api_key" error

### Internal

- Shared client logic extracted into `BaseClient`, removing the duplication between the sync and async clients
- Payload limiting moved to `logtide_sdk.payload_limits` (`apply_payload_limits`) and exception serialization to `logtide_sdk.serialization`, so `async_client` no longer imports private helpers from `client`

## [0.9.8] - 2026-06-11

### Added

- `inject_traceparent(headers)`: injects the W3C `traceparent` header for outbound HTTP calls (active span → scope trace context; no-op when neither is set or the header already exists). Works with any mutable headers mapping (`requests`, `httpx`, ...)

## [0.9.7] - 2026-06-11

### Added

- **OpenTelemetry tracing preset** (`logtide_sdk.otel.configure_tracing`, extra `[otel]`): one call configures the official OTel SDK to export spans to LogTide (`/v1/otlp/traces`, `X-API-Key`), with `service.name`/`deployment.environment`/`service.version` resource identity and a parent-based `traces_sample_rate` sampler
- **Active-span log correlation**: entries captured inside an active OTel span automatically carry its `trace_id`/`span_id` (resolution order: explicit → active span → scope → client context)

## [0.9.6] - 2026-06-11

### Added

- `ClientOptions.before_send`: hook called before buffering — mutate the entry or return `None` to drop it. A raising hook never loses the entry
- `ClientOptions.sample_rate` (0.0–1.0, default 1.0): per-entry sampling applied after `before_send`

## [0.9.5] - 2026-06-11

### Changed

- **Permanent client errors (4xx except 408/429) are no longer retried** (sync and async): the batch is dropped after the first attempt instead of burning the full retry budget
- A `Retry-After` header on `429`/`503` responses now overrides the computed backoff delay

## [0.9.4] - 2026-06-11

### Added

- **Scope API** (`logtide_sdk.scope`, exported from the package root): per-request/per-task context built on `contextvars` — `push_scope()`, `get_current_scope()`, `set_tag`, `set_extra`, `set_user`, `set_session_id`, `add_breadcrumb`. Scope state (tags, user, breadcrumbs, session, trace context) is merged into every captured entry; entry-level values win
- **Breadcrumbs**: ring buffer (default 100, oldest evicted), attached as `metadata.breadcrumbs`
- **User context** (`User`) attached as `metadata.user`; `session_id` sent as a top-level field (`LogEntry.session_id`)
- **Per-request scope isolation in all middleware** (Flask, Django, Starlette/FastAPI): breadcrumbs/user/tags set inside a handler stay local to that request, and handler logs inherit the request's trace context

### Changed

- Trace-id resolution order in `log()` now follows the spec: explicit value → scope trace context → client context/auto-generation

## [0.9.3] - 2026-06-11

### Added

- DSN support: `ClientOptions(dsn="https://lp_key@host[/path]")` (plus `parse_dsn` / `DsnParseError` exported from the package root). Explicit `api_url` + `api_key` keep working; a malformed DSN raises at init time
- `ClientOptions.service`: configure the service once and call log methods with just the message — `client.info("user logged in")`, `client.error("boom", exc)`. The legacy `(service, message)` form keeps working
- Every entry now carries `metadata.sdk = {"name": "logtide-python", "version": ...}` (caller-provided `sdk` key wins)

### Fixed

- `logtide_sdk.__version__` was stale (0.9.1); version now has a single runtime source (`logtide_sdk._version`)

## [0.9.2] - 2026-06-11

### Added

- W3C Trace Context support (`logtide_sdk.tracecontext`): `parse_traceparent`, `format_traceparent`, `generate_trace_id`, `generate_span_id`, `resolve_trace_id` — all exported from the package root
- All log methods (sync and async) accept keyword-only `trace_id` and `span_id`, sent as top-level fields
- `LogEntry.span_id` field, serialized as top-level `span_id`

### Changed

- **Middleware (Flask, Django, Starlette/FastAPI) now resolve the inbound trace context per the W3C spec**: `traceparent` header first, legacy `X-Trace-ID` as deprecated fallback, otherwise a new W3C trace ID is generated. The resolved trace ID is sent as the top-level `trace_id` field instead of `metadata["trace_id"]`, so trace correlation in the platform UI now works for middleware logs
- Auto-generated trace IDs (`auto_trace_id`, `with_new_trace_id`) are now 32-char lowercase-hex W3C IDs instead of UUIDs

## [0.9.1] - 2026-05-29

### Fixed

- `LogTideFastAPIMiddleware` import failed because `middleware/fastapi.py` imported
  `LogTideStarletteMiddleware` from the wrong path (`logtide_sdk.starlette` instead of
  `logtide_sdk.middleware.starlette`) — the FastAPI middleware now imports correctly

### Added

- Import tests covering all four framework middlewares (`tests/middleware/test_imports.py`)

### Contributors

- [@apelsynca](https://github.com/apelsynca) — [#6](https://github.com/logtide-dev/logtide-python/pull/6)

## [0.9.0] - 2026-05-26

### Added

- `LogTideProcessor` — a [structlog](https://www.structlog.org/) processor for forwarding
  structlog events to LogTide (`from logtide_sdk.structlog import LogTideProcessor`). It maps
  log levels, extracts non-reserved event fields into metadata, and serializes exceptions from
  `exc_info`. `structlog` is **not** a hard dependency — it is only required if you use the processor
- Robust JSON encoder (`logtide_json_dumps`) used for both payload-size calculation and the actual
  request body. Metadata containing non-JSON-serializable values no longer raises at flush time —
  Pydantic models, dataclasses, attrs classes, sets, `datetime`/`date`/`time`, `Decimal`, `UUID`,
  `bytes`, IP addresses, `Path`, enums, generators, and `pandas`/`numpy` objects are all handled,
  with circular references and unknown types degrading gracefully to `repr()`

### Changed

- **BREAKING** Dropped support for Python 3.8 and 3.9 (both EOL). Minimum supported version is now
  **Python 3.10**
- Internal imports converted from relative to absolute throughout the package

### Contributors

- [@apelsynca](https://github.com/apelsynca) — [#5](https://github.com/logtide-dev/logtide-python/pull/5)

## [0.8.5] - 2026-04-06

### Fixed

- Use `Z` suffix for UTC timestamps instead of `+00:00` to match server schema requirements
- Normalize caller-supplied `+00:00` offsets to `Z` in `LogEntry.__post_init__`
- Omit `trace_id` from `to_dict()` when `None` — server rejects null values

### Contributors

- [@TomatoInOil](https://github.com/TomatoInOil) — [#4](https://github.com/logtide-dev/logtide-python/pull/4)

## [0.8.4] - 2026-03-21

### Added

- `AsyncLogTideClient`: full async client using `aiohttp` with the same API as the
  sync client — supports `async with`, `await client.start()`, and all logging,
  flush, query, and stream methods as coroutines (`pip install logtide-sdk[async]`)
- `LogTideHandler`: standard `logging.Handler` for drop-in integration with Python's
  built-in logging module — forwards records to LogTide with structured exception
  metadata when `exc_info=True` is used
- `PayloadLimitsOptions`: configurable safeguards against 413 errors — per-field size
  cap, total entry size cap, named field exclusion, and automatic base64 removal
- `LogTideStarletteMiddleware`: standalone Starlette ASGI middleware independent of
  FastAPI (`pip install logtide-sdk[starlette]`)
- `serialize_exception()` exported at top level for use in custom integrations
- `payload_limits` field on `ClientOptions`

### Changed

- **BREAKING** API paths updated to match v1 server contract:
  - `POST /api/logs` → `POST /api/v1/ingest`
  - `GET /api/logs` → `GET /api/v1/logs`
  - `GET /api/logs/trace/{id}` → `GET /api/v1/logs/trace/{id}`
  - `GET /api/logs/stats` → `GET /api/v1/logs/aggregated`
  - `GET /api/logs/stream` → `GET /api/v1/logs/stream`
- **BREAKING** Auth header changed from `Authorization: Bearer <key>` to `X-API-Key: <key>`
- **BREAKING** Error metadata key changed from `"error"` to `"exception"`; value is now a
  structured object with `type`, `message`, `language`, `stacktrace` (array of
  `{file, function, line}` frames), and `raw`
- **BREAKING** `stream()` no longer blocks — it runs in a background daemon thread and
  returns a `Callable[[], None]` stop function immediately
- **BREAKING** Buffer overflow no longer raises `BufferFullError`; logs are silently
  dropped and `logs_dropped` is incremented (`BufferFullError` class is kept for
  backwards-compatible catch blocks)
- `requests.Session` is now created once and reused across all HTTP calls for
  connection reuse and reduced TCP overhead
- `datetime.utcnow()` replaced with `datetime.now(timezone.utc)` throughout;
  `LogEntry.time` now includes `+00:00` timezone suffix (ISO 8601 compliant)
- Middleware `__init__.py` now uses per-framework `try/except` guards — importing
  `logtide_sdk.middleware` no longer fails if only a subset of frameworks are installed

### Fixed

- Flask, Django, and FastAPI middleware `_log_error` methods were passing raw
  `Exception` objects into the metadata dict instead of serializing them — exceptions
  are now serialized via `serialize_exception()`
- `log()` triggered `flush()` while holding `_buffer_lock`, causing a potential
  deadlock under concurrent access — flush is now triggered outside the lock
- `__version__` in `__init__.py` was incorrectly set to `"0.1.0"` despite the
  package being at `0.1.2`

## [0.1.0] - 2026-01-13

### Added

- Initial release of LogTide Python SDK
- Automatic batching with configurable size and interval
- Retry logic with exponential backoff
- Circuit breaker pattern for fault tolerance
- Max buffer size with drop policy
- Query API for searching and filtering logs
- Live tail with Server-Sent Events (SSE)
- Trace ID context for distributed tracing
- Global metadata support
- Structured error serialization
- Internal metrics tracking
- Logging methods: debug, info, warn, error, critical
- Thread-safe operations
- Graceful shutdown with atexit hook
- Flask middleware for auto-logging HTTP requests
- Django middleware for auto-logging HTTP requests
- FastAPI middleware for auto-logging HTTP requests
- Full type hints support for Python 3.10+

[0.9.1]: https://github.com/logtide-dev/logtide-python/compare/v0.9.0...v0.9.1
[0.9.0]: https://github.com/logtide-dev/logtide-python/compare/v0.8.5...v0.9.0
[0.8.5]: https://github.com/logtide-dev/logtide-python/compare/v0.8.4...v0.8.5
[0.8.4]: https://github.com/logtide-dev/logtide-python/compare/v0.1.0...v0.8.4
[0.1.0]: https://github.com/logtide-dev/logtide-python/releases/tag/v0.1.0
