"""Shared fault-tolerant HTTP utilities with timeouts and exponential backoff."""

from __future__ import annotations

import logging
import time
from typing import Any

import httpx

logger = logging.getLogger(__name__)

DEFAULT_USER_AGENT = "FirstWaveAlert/1.0 (FlashFloodEarlyWarning; +https://github.com/first-wave-alert)"
RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


def build_http_client(timeout: float = 15.0) -> httpx.Client:
    """Create a configured httpx.Client with default headers and timeouts."""
    return httpx.Client(
        timeout=httpx.Timeout(timeout),
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
    )


def request_with_retry(
    client: httpx.Client,
    method: str,
    url: str,
    *,
    max_retries: int = 3,
    backoff_base: float = 0.5,
    retry_statuses: frozenset[int] = RETRYABLE_STATUS_CODES,
    **kwargs: Any,
) -> httpx.Response:
    """Execute an HTTP request with exponential backoff on transient failures."""
    attempts = max(1, max_retries)
    last_exc: Exception | None = None

    for attempt in range(1, attempts + 1):
        try:
            response = client.request(method, url, **kwargs)
            if response.status_code in retry_statuses and attempt < attempts:
                delay = backoff_base * (2 ** (attempt - 1))
                logger.warning(
                    "HTTP %s %s returned %s (attempt %d/%d); retrying in %.1fs",
                    method,
                    url,
                    response.status_code,
                    attempt,
                    attempts,
                    delay,
                )
                time.sleep(delay)
                continue
            return response
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            last_exc = exc
            if attempt < attempts:
                delay = backoff_base * (2 ** (attempt - 1))
                logger.warning(
                    "HTTP %s %s failed with %s (attempt %d/%d); retrying in %.1fs",
                    method,
                    url,
                    type(exc).__name__,
                    attempt,
                    attempts,
                    delay,
                )
                time.sleep(delay)
            else:
                raise

    assert last_exc is not None
    raise last_exc
