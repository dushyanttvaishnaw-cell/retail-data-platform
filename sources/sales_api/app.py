"""SIMULATED e-commerce sales API (Flask).

Serves order documents from a JSONL store that `sources.publish` appends to, so the
API behaves like a live system that keeps receiving new and updated orders.

Endpoints
  GET /health
  GET /orders?updated_since=<ISO-8601>&page=<n>&page_size=<n>
      Orders whose updated_at is strictly after updated_since, oldest first,
      paginated. Response: {data, page, page_size, total, total_pages, has_more}

Realistic failure behaviour
  * Rate limit: token bucket of SALES_API_RATE_LIMIT_PER_SEC requests/second.
    Excess requests get HTTP 429 with a Retry-After header.
  * Random server errors: SALES_API_FAILURE_RATE (0..1) of requests get HTTP 500.
  * Max page size 1000.

    python -m sources.sales_api.app --port 5050
"""
from __future__ import annotations

import argparse
import json
import os
import random
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from flask import Flask, jsonify, request

from common.config import settings

MAX_PAGE_SIZE = 1000


def parse_ts(value: str) -> datetime:
    value = value.strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(value)
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


class OrderStore:
    """Reloads the JSONL file when it changes; keeps documents sorted by (updated_at, seq)."""

    def __init__(self, path: Path):
        self.path = path
        self._mtime = None
        self._docs: list[tuple[datetime, int, dict]] = []
        self._lock = threading.Lock()

    def docs(self):
        with self._lock:
            mtime = self.path.stat().st_mtime if self.path.exists() else None
            if mtime != self._mtime:
                docs = []
                if mtime is not None:
                    with open(self.path) as f:
                        for seq, line in enumerate(f):
                            d = json.loads(line)
                            docs.append((parse_ts(d["updated_at"]), seq, d))
                docs.sort(key=lambda x: (x[0], x[1]))
                self._docs, self._mtime = docs, mtime
            return self._docs


class TokenBucket:
    def __init__(self, rate: float):
        self.rate, self.capacity = rate, max(1.0, rate)
        self.tokens, self.updated = self.capacity, time.monotonic()
        self.lock = threading.Lock()

    def take(self) -> float:
        """Return 0 if allowed, else seconds to wait."""
        with self.lock:
            now = time.monotonic()
            self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rate)
            self.updated = now
            if self.tokens >= 1:
                self.tokens -= 1
                return 0.0
            return (1 - self.tokens) / self.rate


def create_app(store_path: Path | None = None, rate_limit: float | None = None,
               failure_rate: float | None = None, seed: int | None = None) -> Flask:
    app = Flask(__name__)
    store = OrderStore(store_path or settings.data_dir / "api_store" / "orders.jsonl")
    bucket = TokenBucket(rate_limit if rate_limit is not None else float(os.getenv("SALES_API_RATE_LIMIT_PER_SEC", "20")))
    fail = failure_rate if failure_rate is not None else float(os.getenv("SALES_API_FAILURE_RATE", "0"))
    rng = random.Random(seed)
    app.config["stats"] = {"requests": 0, "rate_limited": 0, "errors_injected": 0}

    @app.get("/health")
    def health():
        return jsonify(status="ok", documents=len(store.docs()))

    @app.get("/orders")
    def orders():
        stats = app.config["stats"]
        stats["requests"] += 1
        wait = bucket.take()
        if wait > 0:
            stats["rate_limited"] += 1
            resp = jsonify(error="rate limit exceeded")
            resp.status_code = 429
            resp.headers["Retry-After"] = f"{wait:.2f}"
            return resp
        if fail and rng.random() < fail:
            stats["errors_injected"] += 1
            return jsonify(error="internal server error (simulated)"), 500
        try:
            since = parse_ts(request.args.get("updated_since", "1970-01-01T00:00:00Z"))
            page = int(request.args.get("page", 1))
            size = int(request.args.get("page_size", 500))
        except ValueError as e:
            return jsonify(error=f"bad parameter: {e}"), 400
        if page < 1 or size < 1 or size > MAX_PAGE_SIZE:
            return jsonify(error=f"page must be >= 1 and 1 <= page_size <= {MAX_PAGE_SIZE}"), 400
        matching = [d for ts, _, d in store.docs() if ts > since]
        total = len(matching)
        chunk = matching[(page - 1) * size: page * size]
        pages = (total + size - 1) // size
        return jsonify(data=chunk, page=page, page_size=size, total=total, total_pages=pages, has_more=page < pages)

    @app.get("/stats")
    def stats():
        return jsonify(app.config["stats"])

    return app


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=5050)
    a = ap.parse_args()
    create_app().run(host=a.host, port=a.port, threaded=True)


if __name__ == "__main__":
    main()


class BackgroundServer:
    """Run the API in a background thread (used by tests, the recovery demo and benchmarks)."""

    def __init__(self, port: int, **app_kwargs):
        from werkzeug.serving import make_server
        self.app = create_app(**app_kwargs)
        self.server = make_server("127.0.0.1", port, self.app, threaded=True)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.server.shutdown()
        self.thread.join(timeout=5)

    @property
    def stats(self) -> dict:
        return self.app.config["stats"]
