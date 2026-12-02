"""Small OpenAQ v3 client with API-key auth, rate-limit awareness and retries.

Free tier limits (Dec 2026): 60 requests/min and 2,000 requests/hour per key.
The client reads the x-ratelimit-* headers and sleeps before the limit is hit.
"""
from __future__ import annotations

import logging
import os
import time
from typing import Any, Iterator

import requests

BASE_URL = "https://api.openaq.org/v3"
log = logging.getLogger(__name__)


class OpenAQError(RuntimeError):
    pass


class OpenAQClient:
    def __init__(self, api_key: str | None = None, base_url: str = BASE_URL,
                 max_retries: int = 5, timeout: int = 30):
        self.api_key = api_key or os.environ.get("OPENAQ_API_KEY")
        if not self.api_key:
            raise OpenAQError("OPENAQ_API_KEY is not set. Get a free key at explore.openaq.org/register")
        self.base_url = base_url.rstrip("/")
        self.max_retries = max_retries
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update({"X-API-Key": self.api_key, "Accept": "application/json"})

    def get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        url = f"{self.base_url}/{path.lstrip('/')}"
        for attempt in range(1, self.max_retries + 1):
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout)
            except requests.RequestException as exc:
                wait = min(2 ** attempt, 60)
                log.warning("Network error on %s (%s), retry in %ss", url, exc, wait)
                time.sleep(wait)
                continue

            if resp.status_code == 429 or resp.status_code >= 500:
                wait = self._reset_seconds(resp) or min(2 ** attempt, 60)
                log.warning("HTTP %s on %s, retry %d in %ss", resp.status_code, url, attempt, wait)
                time.sleep(wait)
                continue
            if resp.status_code in (401, 403):
                raise OpenAQError(f"HTTP {resp.status_code}: check OPENAQ_API_KEY")
            resp.raise_for_status()
            self._throttle(resp)
            return resp.json()
        raise OpenAQError(f"Gave up on {url} after {self.max_retries} attempts")

    def paginate(self, path: str, params: dict[str, Any] | None = None,
                 limit: int = 1000, max_pages: int = 50) -> Iterator[dict[str, Any]]:
        params = dict(params or {})
        params["limit"] = limit
        for page in range(1, max_pages + 1):
            params["page"] = page
            results = self.get(path, params).get("results", [])
            yield from results
            if len(results) < limit:
                return

    @staticmethod
    def _reset_seconds(resp: requests.Response) -> int | None:
        value = resp.headers.get("x-ratelimit-reset")
        try:
            return max(int(float(value)), 1) if value else None
        except ValueError:
            return None

    def _throttle(self, resp: requests.Response) -> None:
        """Sleep until reset when the window is nearly used up."""
        try:
            remaining = int(resp.headers.get("x-ratelimit-remaining", "100"))
        except ValueError:
            return
        if remaining <= 2:
            wait = self._reset_seconds(resp) or 60
            log.info("Rate-limit window nearly used, sleeping %ss", wait)
            time.sleep(wait)
