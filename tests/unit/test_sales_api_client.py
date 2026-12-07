"""Client behaviour against the real Flask API running in a background thread."""
import json
import socket

import pytest

from extraction.sales_api_client import ApiExhaustedError, SalesApiClient
from sources.sales_api.app import BackgroundServer


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def store(tmp_path):
    p = tmp_path / "orders.jsonl"
    with open(p, "w") as f:
        for i in range(1, 251):
            f.write(json.dumps({"order_id": f"SO-{i:07d}", "updated_at": f"2026-01-01T00:{i // 60:02d}:{i % 60:02d}Z"}) + "\n")
    return p


def test_paginates_through_all_documents(store):
    port = free_port()
    with BackgroundServer(port, store_path=store, rate_limit=1000, failure_rate=0):
        res = SalesApiClient(f"http://127.0.0.1:{port}", page_size=40).fetch_updated_since("1970-01-01T00:00:00Z")
    assert len(res.documents) == 250
    assert len({d["order_id"] for d in res.documents}) == 250
    assert max(res.pages) == 7          # ceil(250 / 40)


def test_incremental_filter_is_strictly_after_watermark(store):
    port = free_port()
    with BackgroundServer(port, store_path=store, rate_limit=1000, failure_rate=0):
        res = SalesApiClient(f"http://127.0.0.1:{port}", page_size=100).fetch_updated_since("2026-01-01T00:04:00Z")
    assert [d["order_id"] for d in res.documents][:1] == ["SO-0000241"]
    assert len(res.documents) == 10


def test_waits_on_rate_limit_and_still_gets_everything(store):
    port = free_port()
    with BackgroundServer(port, store_path=store, rate_limit=5, failure_rate=0) as srv:
        res = SalesApiClient(f"http://127.0.0.1:{port}", page_size=10).fetch_updated_since("1970-01-01T00:00:00Z")
        assert srv.stats["rate_limited"] > 0
    assert len(res.documents) == 250
    assert res.rate_limited > 0


def test_retries_server_errors_and_logs_each_failure(store):
    port = free_port()
    failures = []
    with BackgroundServer(port, store_path=store, rate_limit=1000, failure_rate=0.4, seed=3) as srv:
        client = SalesApiClient(f"http://127.0.0.1:{port}", page_size=25, backoff_base=0.01, max_retries=8,
                                on_failure=lambda a, e, c: failures.append((a, e)))
        res = client.fetch_updated_since("1970-01-01T00:00:00Z")
        assert srv.stats["errors_injected"] > 0
    assert len(res.documents) == 250
    assert res.retries == len(failures) > 0
    assert all(e == "HTTP 500" for _, e in failures)


def test_gives_up_after_max_retries():
    port = free_port()
    client = SalesApiClient(f"http://127.0.0.1:{port}", backoff_base=0.01, max_retries=2, timeout=1)
    with pytest.raises(ApiExhaustedError):
        client.fetch_updated_since("1970-01-01T00:00:00Z")    # nothing is listening on the port


def test_client_errors_are_not_retried(store):
    port = free_port()
    with BackgroundServer(port, store_path=store, rate_limit=1000, failure_rate=0):
        client = SalesApiClient(f"http://127.0.0.1:{port}", page_size=5000)   # above API max of 1000
        with pytest.raises(ApiExhaustedError, match="HTTP 400"):
            client.fetch_updated_since("1970-01-01T00:00:00Z")
