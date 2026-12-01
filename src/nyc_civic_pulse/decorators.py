"""Reusable decorators for resilience and observability."""

from __future__ import annotations

import functools
import logging
import time
from collections.abc import Callable
from typing import ParamSpec, TypeVar

logger = logging.getLogger(__name__)

P = ParamSpec("P")
R = TypeVar("R")


class RetryableRequestError(Exception):
    """Raised when an external request fails with a transient error."""


def retry_with_backoff(
    max_retries: int = 3,
    base_delay: float = 1.0,
    exceptions: tuple[type[Exception], ...] = (RetryableRequestError,),
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """Retry a callable using exponential backoff on transient failures.

    Args:
        max_retries: Maximum number of attempts before propagating the error.
        base_delay: Initial wait in seconds; doubles on each retry attempt.
        exceptions: Exception types that trigger a retry.

    Returns:
        Decorated callable with automatic exponential backoff retries.
    """

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            last_exc: Exception | None = None
            for attempt in range(max_retries):
                try:
                    return func(*args, **kwargs)
                except exceptions as exc:
                    last_exc = exc
                    if attempt + 1 >= max_retries:
                        break
                    delay = base_delay * (2**attempt)
                    logger.warning(
                        "Transient failure in %s (attempt %d/%d): %s. Retrying in %.1fs.",
                        func.__name__,
                        attempt + 1,
                        max_retries,
                        exc,
                        delay,
                    )
                    time.sleep(delay)
            raise RetryableRequestError(
                f"{func.__name__} failed after {max_retries} attempts"
            ) from last_exc

        return wrapper

    return decorator
