"""GET with retries, shared by the HTTP sources (helpdesk API, FX rates).

- HTTP 429: wait for the server's Retry-After, as asked.
- 5xx and network errors: exponential backoff with jitter (1s, 2s, 4s... capped at 30s),
  so many clients recovering at once don't retry in lockstep.
- Other 4xx (bad token, bad request): a bug on our side, so fail immediately.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable
from dataclasses import dataclass, field

import httpx

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class HttpSourceError(RuntimeError):
    pass


@dataclass
class RetryingGetter:
    client: httpx.Client
    max_attempts: int = 6
    sleep: Callable[[float], None] = time.sleep
    jitter: Callable[[], float] = field(default=random.random)

    def backoff(self, attempt: int) -> float:
        return min(30.0, 2.0 ** (attempt - 1)) * (0.5 + self.jitter())

    def get_json(self, url: str, params: dict | None = None) -> dict:
        for attempt in range(1, self.max_attempts + 1):
            try:
                resp = self.client.get(url, params=params)
            except httpx.TransportError as exc:  # refused, timeout, reset...
                if attempt == self.max_attempts:
                    raise HttpSourceError(f"network error after {attempt} attempts: {exc}") from exc
                self.sleep(self.backoff(attempt))
                continue

            if resp.status_code == 200:
                return resp.json()
            if resp.status_code not in RETRYABLE_STATUS or attempt == self.max_attempts:
                raise HttpSourceError(f"GET {url} -> HTTP {resp.status_code}: {resp.text[:200]}")
            retry_after = resp.headers.get("Retry-After") if resp.status_code == 429 else None
            self.sleep(float(retry_after) if retry_after else self.backoff(attempt))
        raise AssertionError("unreachable")
