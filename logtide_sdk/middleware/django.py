"""Django middleware for LogTide SDK."""

import time
from collections.abc import Callable

try:
    from django.conf import settings
    from django.http import HttpRequest, HttpResponse
except ImportError:
    raise ImportError(
        "Django is required for LogTideDjangoMiddleware. "
        "Install it with: pip install logtide-sdk[django]"
    )

from logtide_sdk.client import LogTideClient
from logtide_sdk.middleware._trace import RequestTrace, begin_request_trace
from logtide_sdk.scope import push_scope
from logtide_sdk.serialization import serialize_exception


class LogTideDjangoMiddleware:
    """
    Django middleware for automatic request/response logging.

    Usage:
        # settings.py
        MIDDLEWARE = [
            'logtide_sdk.middleware.LogTideDjangoMiddleware',
        ]

        # Create client and configure
        LOGTIDE_CLIENT = LogTideClient(ClientOptions(...))
        LOGTIDE_SERVICE_NAME = 'django-api'
        LOGTIDE_LOG_REQUESTS = True
        LOGTIDE_LOG_RESPONSES = True
        LOGTIDE_SKIP_PATHS = ['/admin/']
    """

    def __init__(self, get_response: Callable[[HttpRequest], HttpResponse]) -> None:
        """
        Initialize Django middleware.

        Args:
            get_response: Django get_response callable
        """
        self.get_response = get_response

        # Get configuration from settings
        self.client: LogTideClient = getattr(settings, "LOGTIDE_CLIENT", None)
        if not self.client:
            raise ValueError("LOGTIDE_CLIENT must be configured in Django settings")

        self.service_name: str = getattr(settings, "LOGTIDE_SERVICE_NAME", "django-app")
        self.log_requests: bool = getattr(settings, "LOGTIDE_LOG_REQUESTS", True)
        self.log_responses: bool = getattr(settings, "LOGTIDE_LOG_RESPONSES", True)
        self.log_errors: bool = getattr(settings, "LOGTIDE_LOG_ERRORS", True)
        self.include_headers: bool = getattr(settings, "LOGTIDE_INCLUDE_HEADERS", False)
        self.skip_health_check: bool = getattr(settings, "LOGTIDE_SKIP_HEALTH_CHECK", True)
        self.skip_paths: list = list(getattr(settings, "LOGTIDE_SKIP_PATHS", []))

        if self.skip_health_check:
            self.skip_paths.extend(["/health", "/health/", "/healthz", "/healthz/"])

    def __call__(self, request: HttpRequest) -> HttpResponse:
        """Process request."""
        # Check if should skip
        if self._should_skip(request.path):
            return self.get_response(request)

        # Per-request scope isolation: breadcrumbs/user/tags set inside the
        # view stay local to this request.
        with push_scope() as scope:
            # Reuses the active OpenTelemetry span (official Django
            # instrumentor), or opens the SERVER span when the preset is
            # configured; otherwise the trace id comes from the inbound
            # traceparent -> legacy X-Trace-ID -> generated.
            trace = begin_request_trace(
                scope,
                method=request.method or "",
                path=request.path,
                headers=request.headers,
            )
            self._set_trace(request, trace)

            # Log request
            start_time = time.time()
            try:
                if self.log_requests:
                    self._log_request(request, trace.trace_id)

                # Process request
                try:
                    response = self.get_response(request)
                except Exception as e:
                    trace.record_exception(e)
                    # Log error
                    if self.log_errors:
                        duration_ms = (time.time() - start_time) * 1000
                        self._log_error(request, e, duration_ms, trace.trace_id)
                    raise

                match = getattr(request, "resolver_match", None)
                trace.set_route(("/" + match.route.lstrip("/")) if match and match.route else None)
                trace.set_status_code(response.status_code)

                # Log response
                if self.log_responses:
                    duration_ms = (time.time() - start_time) * 1000
                    self._log_response(request, response, duration_ms, trace.trace_id)

                return response
            finally:
                trace.end()

    @staticmethod
    def _set_trace(request: HttpRequest, trace: RequestTrace) -> None:
        request._logtide_trace = trace  # type: ignore[attr-defined]

    def process_exception(self, request: HttpRequest, exception: Exception) -> None:
        """Record view exceptions (Django turns them into a 500 response)."""
        trace = getattr(request, "_logtide_trace", None)
        if trace is not None:
            trace.record_exception(exception)

    def _should_skip(self, path: str) -> bool:
        """Check if path should be skipped."""
        return path in self.skip_paths

    def _log_request(self, request: HttpRequest, trace_id: str | None = None) -> None:
        """Log incoming request."""
        metadata = {
            "method": request.method,
            "path": request.path,
            "ip": self._get_client_ip(request),
        }
        if self.include_headers:
            metadata["headers"] = dict(request.headers)

        self.client.info(
            self.service_name,
            f"{request.method} {request.path}",
            metadata,
            trace_id=trace_id,
        )

    def _log_response(
        self,
        request: HttpRequest,
        response: HttpResponse,
        duration_ms: float,
        trace_id: str | None = None,
    ) -> None:
        """Log response."""
        metadata = {
            "method": request.method,
            "path": request.path,
            "status": response.status_code,
            "duration_ms": round(duration_ms, 2),
        }
        if self.include_headers:
            metadata["response_headers"] = dict(response.items())

        message = f"{request.method} {request.path} {response.status_code} ({duration_ms:.0f}ms)"

        if response.status_code >= 500:
            self.client.error(self.service_name, message, metadata, trace_id=trace_id)
        elif response.status_code >= 400:
            self.client.warn(self.service_name, message, metadata, trace_id=trace_id)
        else:
            self.client.info(self.service_name, message, metadata, trace_id=trace_id)

    def _log_error(
        self,
        request: HttpRequest,
        error: Exception,
        duration_ms: float,
        trace_id: str | None = None,
    ) -> None:
        """Log error."""
        metadata = {
            "method": request.method,
            "path": request.path,
            "duration_ms": round(duration_ms, 2),
            "exception": serialize_exception(error),
        }
        self.client.error(
            self.service_name,
            f"Request error: {request.method} {request.path} - {str(error)}",
            metadata,
            trace_id=trace_id,
        )

    def _get_client_ip(self, request: HttpRequest) -> str | None:
        """Get client IP address."""
        x_forwarded_for = request.META.get("HTTP_X_FORWARDED_FOR")
        if x_forwarded_for:
            return x_forwarded_for.split(",")[0].strip()
        return request.META.get("REMOTE_ADDR")
