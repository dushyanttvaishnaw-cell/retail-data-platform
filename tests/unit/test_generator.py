"""The simulated data must meet the required volumes, be relationally consistent and be reproducible."""
import hashlib
import json

import pytest

from sources.generator.generate import TARGETS, Generator


@pytest.fixture(scope="module")
def gen(tmp_path_factory):
    g = Generator(tmp_path_factory.mktemp("gen"))
    for step in (g.suppliers, g.products, g.customers, g.orders, g.shipments, g.inventory, g.purchase_orders):
        step()
    g.manifest = g.write()
    return g


def test_meets_minimum_volumes(gen):
    c = gen.manifest["counts"]
    assert c["sales_lines"] >= 50_000
    assert c["customers"] >= 10_000
    assert c["products"] >= 5_000
    assert c["inventory_rows"] >= 20_000
    assert c["purchase_orders"] >= 5_000
    assert c["shipments"] >= 10_000


def test_orders_reference_real_products_and_customers(gen):
    skus = {p["sku"] for p in gen.products_list}
    bad_skus = sum(1 for o in gen.orders_list for l in o["lines"] if l["sku"] not in skus)
    assert bad_skus == gen.issues["sales_unknown_sku_lines"]          # only the deliberately injected ones
    emails = {c["email"] for c in gen.customer_list}
    resolvable = sum(1 for o in gen.orders_list if o["customer_email"] and o["customer_email"].strip().lower() in emails)
    assert resolvable > 0.9 * len(gen.orders_list)


def test_shipments_reference_orders(gen):
    order_ids = {o["order_id"] for o in gen.orders_list}
    orphans = [s for s in gen.shipment_list if s["order_id"] not in order_ids]
    assert len(orphans) == gen.issues["shipments_orphan_order_reference"]


def test_every_injected_issue_is_counted(gen):
    issues = gen.manifest["deliberate_data_quality_issues"]
    for key in ("sales_missing_order_id", "sales_duplicate_documents", "inventory_negative_quantity",
                "sales_late_arriving_orders", "crm_scd2_changes_june", "products_price_changes_june_scd2"):
        assert issues[key] > 0


def test_generation_is_deterministic(tmp_path):
    def digest(path):
        h = hashlib.sha256()
        for f in sorted(path.rglob("*.jsonl")) + sorted(path.rglob("*.csv")) + sorted(path.rglob("*.json")):
            h.update(f.read_bytes())
        return h.hexdigest()
    outs = []
    for i in range(2):
        g = Generator(tmp_path / str(i))
        for step in (g.suppliers, g.products, g.customers, g.orders, g.shipments, g.inventory, g.purchase_orders):
            step()
        g.write()
        outs.append(digest(tmp_path / str(i)))
    assert outs[0] == outs[1]
