"""Client for the sales API: pagination, rate-limit handling and retries with backoff."""
from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from typing import Callable

import requests

from common.logging_utils import get_logger, kv

log = get_logger("sales_api_client")


class ApiExhaustedError(RuntimeError):
    """Raised when a page could not be fetched after all retries."""


@dataclass
class FetchResult:
    documents: list[dict] = field(default_factory=list)
    pages: list[int] = field(default_factory=list)       # page number for each document
    api_calls: int = 0
    rate_limited: int = 0
    retries: int = 0


class SalesApiClient:
    def __init__(self, base_url: str, page_size: int | None = None, max_retries: int = 5, backoff_base: float = 0.5,
                 timeout: float = 30, on_failure: Callable[[int, str, dict], None] | None = None,
                 session: requests.Session | None = None):
        self.base_url = base_url.rstrip("/")
        page_size = page_size or int(os.getenv("SALES_API_PAGE_SIZE", "1000"))
        self.page_size, self.max_retries, self.backoff_base, self.timeout = page_size, max_retries, backoff_base, timeout
        self.on_failure = on_failure or (lambda attempt, err, ctx: None)
        self.session = session or requests.Session()

    def health(self) -> dict:
        r = self.session.get(f"{self.base_url}/health", timeout=self.timeout)
        r.raise_for_status()
        return r.json()

    def _get_page(self, params: dict, result: FetchResult) -> dict:
        attempt = 0
        while True:
            attempt += 1
            result.api_calls += 1
            try:
                r = self.session.get(f"{self.base_url}/orders", params=params, timeout=self.timeout)
            except requests.RequestException as e:
                err, status, wait = f"{type(e).__name__}: {e}", None, self.backoff_base * 2 ** (attempt - 1)
            else:
                if r.status_code == 200:
                    return r.json()
                status = r.status_code
                if status == 429:                       # rate limited: wait what the server asks, does not use a retry
                    result.rate_limited += 1
                    time.sleep(float(r.headers.get("Retry-After", "1")))
                    attempt -= 1
                    continue
                if 400 <= status < 500:                 # client errors are not retryable
                    raise ApiExhaustedError(f"HTTP {status}: {r.text[:200]}")
                err, wait = f"HTTP {status}", self.backoff_base * 2 ** (attempt - 1)
            ctx = {"params": params, "status": status}
            self.on_failure(attempt, err, ctx)
            if attempt > self.max_retries:
                raise ApiExhaustedError(f"page {params.get('page')} failed after {self.max_retries} retries: {err}")
            result.retries += 1
            log.warning("retrying %s", kv(page=params.get("page"), attempt=attempt, error=err, sleep_s=round(wait, 2)))
            time.sleep(wait)

    def fetch_updated_since(self, updated_since: str) -> FetchResult:
        """Fetch every page of orders updated after `updated_since`."""
        result, page = FetchResult(), 1
        while True:
            body = self._get_page({"updated_since": updated_since, "page": page, "page_size": self.page_size}, result)
            result.documents.extend(body["data"])
            result.pages.extend([page] * len(body["data"]))
            if not body["has_more"]:
                break
            page += 1
        return result
