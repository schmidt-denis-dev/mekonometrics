"""Resilient HTTP client for Mekonometrics connectors.

Wraps `httpx.Client` with production defaults:
- Strict connect/read/write/pool timeouts so dead servers never hang a run.
- Exponential backoff with jitter (plus `Retry-After` support) on transient
  429 / 5xx responses and network/timeout errors.
- Clean default headers and automatic redirect/encoding handling.
"""

from __future__ import annotations

import logging
import random
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

logger = logging.getLogger(__name__)

DEFAULT_USER_AGENT = "MekonometricsBot/0.1 (+https://github.com/mekonometrics)"
RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
TRANSIENT_EXCEPTIONS = (
    httpx.TimeoutException,
    httpx.NetworkError,
    httpx.RemoteProtocolError,
)


@dataclass(frozen=True)
class HttpConfig:
    """Configuration for `HttpClient` timeouts, retries, and default headers."""

    connect_timeout: float = 10.0
    read_timeout: float = 20.0
    write_timeout: float = 10.0
    pool_timeout: float = 10.0
    max_retries: int = 3
    backoff_base: float = 1.0
    backoff_max: float = 30.0
    jitter_ratio: float = 0.25
    user_agent: str = DEFAULT_USER_AGENT
    accept_language: str = "en-US,en;q=0.9"
    extra_headers: dict[str, str] = field(default_factory=dict)
    follow_redirects: bool = True
    retry_statuses: frozenset[int] = RETRYABLE_STATUS_CODES


def _parse_retry_after(value: str | None) -> float | None:
    """Parse an HTTP `Retry-After` header (seconds or HTTP-date) into seconds."""
    if not value:
        return None
    stripped = value.strip()
    try:
        return max(0.0, float(stripped))
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(stripped)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        delay = (dt - datetime.now(timezone.utc)).total_seconds()
        return max(0.0, delay)
    except (TypeError, ValueError):
        return None


class HttpClient:
    """Shared synchronous HTTP client with timeouts, retries, and standard headers."""

    def __init__(self, config: HttpConfig | None = None) -> None:
        self.config = config or HttpConfig()
        headers = {
            "User-Agent": self.config.user_agent,
            "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
            "Accept-Language": self.config.accept_language,
            **self.config.extra_headers,
        }
        timeout = httpx.Timeout(
            connect=self.config.connect_timeout,
            read=self.config.read_timeout,
            write=self.config.write_timeout,
            pool=self.config.pool_timeout,
        )
        self._client = httpx.Client(
            headers=headers,
            timeout=timeout,
            follow_redirects=self.config.follow_redirects,
        )

    def __enter__(self) -> HttpClient:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def _compute_delay(self, attempt: int, retry_after: str | None = None) -> float:
        parsed_retry_after = _parse_retry_after(retry_after)
        if parsed_retry_after is not None:
            return min(self.config.backoff_max, parsed_retry_after)

        base = min(self.config.backoff_max, self.config.backoff_base * (2**attempt))
        jitter = random.uniform(0.0, base * self.config.jitter_ratio)
        return min(self.config.backoff_max, base + jitter)

    def request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        """Send an HTTP request with automatic retries on transient failures."""
        max_attempts = self.config.max_retries + 1

        for attempt in range(max_attempts):
            try:
                response = self._client.request(method, url, **kwargs)
            except TRANSIENT_EXCEPTIONS as exc:
                if attempt >= self.config.max_retries:
                    logger.error(
                        "HTTP %s %s failed after %d attempts: %s",
                        method,
                        url,
                        max_attempts,
                        exc,
                    )
                    raise
                delay = self._compute_delay(attempt)
                logger.warning(
                    "HTTP %s %s transient error (%s). Retrying in %.2fs (attempt %d/%d).",
                    method,
                    url,
                    type(exc).__name__,
                    delay,
                    attempt + 1,
                    self.config.max_retries,
                )
                time.sleep(delay)
                continue

            if response.status_code in self.config.retry_statuses:
                if attempt >= self.config.max_retries:
                    logger.error(
                        "HTTP %s %s returned %d after %d attempts.",
                        method,
                        url,
                        response.status_code,
                        max_attempts,
                    )
                    response.raise_for_status()
                delay = self._compute_delay(attempt, response.headers.get("Retry-After"))
                logger.warning(
                    "HTTP %s %s returned %d. Retrying in %.2fs (attempt %d/%d).",
                    method,
                    url,
                    response.status_code,
                    delay,
                    attempt + 1,
                    self.config.max_retries,
                )
                time.sleep(delay)
                continue

            response.raise_for_status()
            return response

        raise RuntimeError(f"Unreachable retry loop exit for {method} {url}")

    def get(self, url: str, **kwargs: Any) -> httpx.Response:
        return self.request("GET", url, **kwargs)

    def post(self, url: str, **kwargs: Any) -> httpx.Response:
        return self.request("POST", url, **kwargs)

    def get_text(self, url: str, **kwargs: Any) -> str:
        return self.get(url, **kwargs).text

    def get_json(self, url: str, **kwargs: Any) -> Any:
        return self.get(url, **kwargs).json()
