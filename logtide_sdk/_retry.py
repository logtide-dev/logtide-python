"""Failure classification for the transport retry loops (spec 002 §6).

Retryable: network errors, 408, 429, 5xx. Permanent client errors (other
4xx) must be dropped after the first attempt. A Retry-After header
(delta-seconds form) overrides the computed backoff delay.
"""

from __future__ import annotations

import logging
import time
from email.utils import parsedate_to_datetime
from typing import Any

log = logging.getLogger(__name__)

__all__ = ["classify_failure", "failure_of"]


def _status_and_headers(exc: Exception) -> tuple[int | None, Any]:
    # requests.HTTPError carries .response with .status_code/.headers
    response = getattr(exc, "response", None)
    if response is not None:
        status = getattr(response, "status_code", None)
        if status is not None:
            return status, getattr(response, "headers", None)
    # aiohttp.ClientResponseError carries .status/.headers directly
    status = getattr(exc, "status", None)
    if isinstance(status, int):
        return status, getattr(exc, "headers", None)
    return None, None


def _seconds(raw: Any) -> float | None:
    """Delta seconds, or an HTTP date turned into them."""
    try:
        seconds = float(raw)
    except (TypeError, ValueError):
        try:
            seconds = max(0.0, parsedate_to_datetime(str(raw)).timestamp() - time.time())
        except (TypeError, ValueError):
            return None
    return seconds if seconds >= 0 else None


def failure_of(exc: Exception) -> tuple[str, float | None]:
    """``(kind, retry_after)``: ``retry``, ``split`` (400, 413) or ``drop``."""
    retryable, retry_after = classify_failure(exc)
    if retryable:
        return "retry", retry_after
    status, _ = _status_and_headers(exc)
    if status in (401, 403):
        log.debug("LogTide refused the API key (%s)", status)
    return ("split" if status in (400, 413) else "drop"), None


def classify_failure(exc: Exception) -> tuple[bool, float | None]:
    """Return ``(retryable, retry_after_seconds)`` for a send failure."""
    status, headers = _status_and_headers(exc)

    if status is None:
        return True, None  # network/timeout errors: retry with backoff

    retryable = status in (408, 429) or status >= 500

    retry_after: float | None = None
    if headers is not None:
        try:
            raw = headers.get("Retry-After")
        except AttributeError:
            raw = None
        if raw is not None:
            retry_after = _seconds(raw)

    return retryable, retry_after
