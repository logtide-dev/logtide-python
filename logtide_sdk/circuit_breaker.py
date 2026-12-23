"""Circuit breaker implementation for fault tolerance."""

import time
from collections.abc import Callable
from threading import Lock
from typing import TypeVar

from logtide_sdk.enums import CircuitState
from logtide_sdk.exceptions import CircuitBreakerOpenError

T = TypeVar("T")


class CircuitBreaker:
    """
    Circuit breaker pattern implementation.

    Protects against cascading failures by tracking errors and opening
    the circuit when threshold is reached.
    """

    def __init__(
        self,
        threshold: int = 5,
        reset_timeout_ms: int = 30000,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """
        Initialize circuit breaker.

        Args:
            threshold: Number of consecutive failures before opening circuit
            reset_timeout_ms: Time in ms before attempting to close circuit
        """
        self.threshold = threshold  # 0 disables the breaker
        self._clock = clock
        self.reset_timeout_ms = reset_timeout_ms
        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._last_failure_time: float = 0
        self._lock = Lock()

    @property
    def state(self) -> CircuitState:
        """Get current circuit state."""
        with self._lock:
            self._check_half_open()
            return self._state

    def record_success(self) -> None:
        """Record a successful operation."""
        with self._lock:
            self._failure_count = 0
            # also when open: an attempt forced by flush() got through
            self._state = CircuitState.CLOSED

    def record_failure(self) -> None:
        """Record a failed operation."""
        with self._lock:
            self._failure_count += 1
            self._last_failure_time = self._clock()
            if self.threshold <= 0:
                return

            # A single failure in HALF_OPEN immediately re-opens the circuit.
            # In CLOSED state, only open once the threshold is reached.
            if self._state == CircuitState.HALF_OPEN or self._failure_count >= self.threshold:
                self._state = CircuitState.OPEN

    def call(self, func: Callable[[], T]) -> T:
        """
        Execute function with circuit breaker protection.

        Args:
            func: Function to execute

        Returns:
            Result of function execution

        Raises:
            CircuitBreakerOpenError: If circuit is open
        """
        with self._lock:
            self._check_half_open()

            if self._state == CircuitState.OPEN:
                raise CircuitBreakerOpenError("Circuit breaker is open")

        try:
            result = func()
            self.record_success()
            return result
        except Exception as e:
            self.record_failure()
            raise e

    def _check_half_open(self) -> None:
        """Check if circuit should transition to half-open state."""
        if self._state == CircuitState.OPEN:
            time_since_failure = (self._clock() - self._last_failure_time) * 1000
            if time_since_failure >= self.reset_timeout_ms:
                self._state = CircuitState.HALF_OPEN
                self._failure_count = 0

    def remaining(self) -> float:
        """Seconds until an open breaker lets one request through."""
        with self._lock:
            if self._state != CircuitState.OPEN:
                return 0.0
            waited = self._clock() - self._last_failure_time
            return max(0.0, self.reset_timeout_ms / 1000 - waited)

    def reset(self) -> None:
        """Reset circuit breaker to closed state."""
        with self._lock:
            self._state = CircuitState.CLOSED
            self._failure_count = 0
            self._last_failure_time = 0
