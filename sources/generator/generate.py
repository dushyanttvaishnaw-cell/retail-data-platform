"""Generate the SIMULATED source data for every source system.

All data produced here is synthetic (seeded random numbers). It is relationally
consistent (orders reference real customers and products, shipments reference real
orders, and so on) and deliberately includes the data quality problems a real
pipeline has to handle. Every deliberate problem is counted in the manifest.

Data is produced as two "drops" so incremental loading can be demonstrated:
  drop_1  history from 2025-01-01 to 2026-05-31 (the initial load)
  drop_2  June 2026, plus late-arriving May records, status updates to old orders,
          customer changes (SCD2), product price changes (SCD2) and new suppliers

    python -m sources.generator.generate           # writes data/generated/drop_1 and drop_2
"""
from __future__ import annotations

import csv
import itertools
import json
import random
import zlib
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from openpyxl import Workbook

from common.config import settings

SEED = 42
START = datetime(2025, 1, 1)
CUTOFF = datetime(2026, 6, 1)          # drop_1 contains events before this moment
END = datetime(2026, 6, 30, 23, 59)
TARGETS = dict(customers=10_000, products=5_000, suppliers=200, sales_lines=50_000,
               inventory_rows=20_000, purchase_orders=5_000, shipments=10_000)

REGIONS = {
    "Northeast": [("New York", "NY"), ("Boston", "MA"), ("Philadelphia", "PA"), ("Newark", "NJ")],
    "Southeast": [("Atlanta", "GA"), ("Miami", "FL"), ("Charlotte", "NC"), ("Nashville", "TN")],
    "Midwest": [("Chicago", "IL"), ("Detroit", "MI"), ("Columbus", "OH"), ("Minneapolis", "MN")],
    "South": [("Dallas", "TX"), ("Houston", "TX"), ("Austin", "TX"), ("Phoenix", "AZ")],
    "West": [("Los Angeles", "CA"), ("San Diego", "CA"), ("Seattle", "WA"), ("Denver", "CO")],
}
WAREHOUSES = [  # code, name, city, state, region, date format used in that warehouse's CSV exports
    ("WH01", "Atlanta DC", "Atlanta", "GA", "Southeast", "%Y-%m-%d"),
    ("WH02", "Dallas DC", "Dallas", "TX", "South", "%m/%d/%Y"),
    ("WH03", "Chicago DC", "Chicago", "IL", "Midwest", "%d-%b-%Y"),
    ("WH04", "Newark DC", "Newark", "NJ", "Northeast", "%Y%m%d"),
    ("WH05", "Ontario DC", "Ontario", "CA", "West", "%Y-%m-%d"),
    ("WH06", "Kent DC", "Kent", "WA", "West", "%m/%d/%Y"),
]
CATEGORIES = {
    "Electronics": ("EL", ["Headphones", "Chargers", "Smart Home", "Cameras"]),
    "Home & Kitchen": ("HK", ["Cookware", "Storage", "Small Appliances", "Bedding"]),
    "Sports & Outdoors": ("SO", ["Fitness", "Camping", "Cycling", "Team Sports"]),
    "Beauty": ("BE", ["Skincare", "Makeup", "Hair Care", "Fragrance"]),
    "Toys": ("TY", ["Building Sets", "Puzzles", "Outdoor Play", "Dolls"]),
    "Office": ("OF", ["Paper", "Desk Accessories", "Furniture", "Printing"]),
}
BRANDS = ["Northpeak", "Vela", "Kinetic", "Harbor & Co", "Lumina", "Brightside", "Atlas", "Pinecrest",
          "Nova", "Summit", "Evergreen", "Orbit", "Cascade", "Meridian", "Willow", "Ironwood"]
FIRST = ["James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael", "Linda", "David", "Elizabeth",
         "William", "Barbara", "Richard", "Susan", "Joseph", "Jessica", "Thomas", "Sarah", "Carlos", "Karen",
         "Priya", "Wei", "Aisha", "Diego", "Mei", "Omar", "Sofia", "Raj", "Hana", "Luis"]
LAST = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Rodriguez", "Martinez",
        "Hernandez", "Lopez", "Gonzalez", "Wilson", "Anderson", "Thomas", "Taylor", "Moore", "Jackson", "Martin",
        "Lee", "Patel", "Nguyen", "Kim", "Chen", "Singh", "Khan", "Shah", "Wong", "Clark"]
SEGMENTS = ["Consumer", "Small Business", "Corporate"]
FX_TO_USD = {"USD": 1.0, "CAD": 0.73, "EUR": 1.08, "CNY": 0.14}   # simulated, see dbt seed fx_rates
CARRIERS = {"UPS": "iso", "FedEx": "us_text", "USPS": "epoch"}     # each carrier formats dates differently


@dataclass
class Manifest:
    counts: dict
    issues: dict


def rnd_dt(rng: random.Random, start: datetime, end: datetime) -> datetime:
    return start + timedelta(seconds=rng.randint(0, int((end - start).total_seconds())))


def write_csv(path: Path, header: list[str], rows: list[list]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def write_xlsx(path: Path, sheet: str, header: list[str], rows: list[list]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    wb = Workbook(write_only=True)
    ws = wb.create_sheet(sheet)
    ws.append(header)
    for r in rows:
        ws.append(r)
    wb.save(path)


class Generator:
    def __init__(self, out: Path, seed: int = SEED):
        self.rng = random.Random(seed)
        self.out = out
        self.issues: dict[str, int] = defaultdict(int)
        self.counts: dict[str, int] = {}

    # ------------------------------------------------------------------ suppliers
    def suppliers(self):
        r = self.rng
        words = ["Global", "Pacific", "United", "Prime", "Eastern", "Allied", "Pioneer", "Golden", "Liberty", "Apex"]
        kinds = ["Trading", "Manufacturing", "Imports", "Goods", "Industries", "Supply", "Products", "Sourcing"]
        countries = ["USA", "China", "Mexico", "Vietnam", "Germany", "India", "Canada", "Taiwan"]
        self.supplier_rows = []
        for i in range(1, TARGETS["suppliers"] + 6):           # +5 suppliers arrive in drop_2
            self.supplier_rows.append({
                "supplier_id": f"SUP{i:04d}",
                "supplier_name": f"{r.choice(words)} {r.choice(kinds)} {r.choice(['LLC', 'Inc.', 'Co.', 'Ltd.'])}",
                "country": r.choice(countries),
                "lead_time_days": r.randint(5, 60),
                "payment_terms": r.choice(["Net 30", "Net 45", "Net 60", "2/10 Net 30"]),
                "rating": round(r.uniform(2.5, 5.0), 1),
                "drop": 1 if i <= TARGETS["suppliers"] else 2,
            })

    # ------------------------------------------------------------------ products and price history
    def products(self):
        r = self.rng
        self.products_list = []
        cats = list(CATEGORIES.items())
        for i in range(1, TARGETS["products"] + 1):
            cat, (code, subs) = cats[(i - 1) % len(cats)]
            cost = round(r.lognormvariate(3.0, 0.7), 2)
            created = START - timedelta(days=r.randint(30, 900)) if i <= 4_960 else rnd_dt(r, CUTOFF, END)
            self.products_list.append({
                "product_id": f"P{i:05d}", "sku": f"{code}-{i:05d}", "category": cat,
                "subcategory": r.choice(subs), "brand": r.choice(BRANDS),
                "product_name": f"{r.choice(BRANDS)} {r.choice(subs)[:-1] if r.random() < .5 else r.choice(subs)} {r.choice(['Pro', 'Lite', 'Max', 'Mini', 'Plus', 'Classic', 'X'])} {i % 97}",
                "supplier_id": f"SUP{r.randint(1, TARGETS['suppliers']):04d}",
                "unit_cost": cost, "list_price": round(cost * r.uniform(1.35, 2.4), 2),
                "created_at": created,
                "price_history": [],               # (effective datetime, list_price, unit_cost)
            })
        self.by_sku = {p["sku"]: p for p in self.products_list}
        # In-period price changes: some during drop_1 (already reflected in the catalog extract),
        # and 600 effective in June 2026 delivered as an Excel price-update file in drop_2 (SCD2).
        for p in r.sample(self.products_list[:4_960], 900):
            eff = rnd_dt(r, START + timedelta(days=60), CUTOFF - timedelta(days=5))
            p["price_history"].append((eff, round(p["list_price"] * r.uniform(1.03, 1.12), 2), p["unit_cost"]))
        self.june_price_changes = []
        for p in r.sample(self.products_list[:4_960], 600):
            eff = datetime(2026, 6, r.randint(2, 20))
            last_price = p["price_history"][-1][1] if p["price_history"] else p["list_price"]
            new_price = round(last_price * r.uniform(0.85, 1.15), 2)
            new_cost = round(p["unit_cost"] * r.uniform(0.95, 1.08), 2)
            p["price_history"].append((eff, new_price, new_cost))
            self.june_price_changes.append((p, eff, new_price, new_cost))

    def price_at(self, p: dict, when: datetime) -> float:
        price = p["list_price"]
        for eff, lp, _ in sorted(p["price_history"]):
            if eff <= when:
                price = lp
        return price

    # ------------------------------------------------------------------ customers (CRM)
    def customers(self):
        r = self.rng
        self.customer_list = []
        for i in range(1, TARGETS["customers"] + 1):
            region = r.choices(list(REGIONS), [0.26, 0.22, 0.17, 0.15, 0.20])[0]
            city, state = r.choice(REGIONS[region])
            first, last = r.choice(FIRST), r.choice(LAST)
            created = (rnd_dt(r, START - timedelta(days=700), CUTOFF - timedelta(days=1)) if i <= 9_500
                       else rnd_dt(r, CUTOFF, END - timedelta(days=2)))
            email = f"{first}.{last}{i}@example.com".lower()
            c = {"customer_id": f"C{i:06d}", "first_name": first, "last_name": last, "email": email,
                 "phone": f"({r.randint(200, 989)}) {r.randint(200, 999)}-{r.randint(1000, 9999)}",
                 "city": city, "state": state, "region": region, "segment": r.choice(SEGMENTS),
                 "created_at": created, "updated_at": created}
            if r.random() < 0.02:
                c["phone"] = None
                self.issues["crm_missing_phone"] += 1
            self.customer_list.append(c)
        # CRM duplicates: same person entered twice under a new customer id (identity resolution needed)
        dupes = []
        for c in r.sample(self.customer_list[:9_000], 40):
            d = dict(c)
            d["customer_id"] = f"C{9_000_000 + len(dupes) + 1:07d}"
            d["email"] = "  " + c["email"].upper() + " "
            d["created_at"] = d["updated_at"] = c["created_at"] + timedelta(days=r.randint(5, 200))
            dupes.append(d)
        self.customer_list.extend(dupes)
        self.issues["crm_duplicate_person"] = len(dupes)
        # June changes (SCD2): customers move city/region or change segment
        self.customer_changes = []
        for c in r.sample(self.customer_list[:9_500], 800):
            new = dict(c)
            region = r.choice(list(REGIONS))
            new["city"], new["state"] = r.choice(REGIONS[region])
            new["region"] = region
            if r.random() < 0.4:
                new["segment"] = r.choice([s for s in SEGMENTS if s != c["segment"]])
            new["updated_at"] = rnd_dt(r, CUTOFF, END - timedelta(days=1))
            self.customer_changes.append(new)
        self.issues["crm_scd2_changes_june"] = len(self.customer_changes)

    # ------------------------------------------------------------------ sales orders (API)
    def orders(self):
        r = self.rng
        real_customers = [c for c in self.customer_list if not c["customer_id"].startswith("C9")]
        active_skus = [p["sku"] for p in self.products_list]
        cat_weight = {"Electronics": 2.2, "Home & Kitchen": 1.6, "Sports & Outdoors": 1.2, "Beauty": 1.0, "Toys": 0.8, "Office": 0.6}
        sku_weights = [cat_weight[p["category"]] for p in self.products_list]
        cum_w = list(itertools.accumulate(sku_weights))
        self.orders_list = []
        lines_total, n = 0, 0
        span = (END - START).total_seconds()
        while lines_total < TARGETS["sales_lines"]:
            n += 1
            # demand grows over time and peaks in Nov/Dec
            while True:
                ts = START + timedelta(seconds=r.random() * span)
                w = (0.75 + 0.5 * (ts - START).total_seconds() / span) * (1.6 if ts.month in (11, 12) else 1.0)
                if r.random() < w / 2.0:
                    break
            cust = r.choice(real_customers)
            while cust["created_at"] > ts:
                cust = r.choice(real_customers)
            currency = r.choices(["USD", "CAD", "EUR"], [0.85, 0.10, 0.05])[0]
            fulfillment = r.choices(["ship", "pickup", "marketplace"], [0.55, 0.27, 0.18])[0]
            n_lines = min(r.choices([1, 2, 3, 4, 5], [0.25, 0.30, 0.25, 0.12, 0.08])[0], TARGETS["sales_lines"] - lines_total)
            lines = []
            for ln in range(1, n_lines + 1):
                p = self.by_sku[r.choices(active_skus, cum_weights=cum_w)[0]]
                while p["created_at"] > ts:
                    p = self.by_sku[r.choices(active_skus, cum_weights=cum_w)[0]]
                price_usd = self.price_at(p, ts)
                lines.append({"line_no": ln, "sku": p["sku"], "quantity": r.choices([1, 2, 3, 4, 5], [.55, .25, .1, .06, .04])[0],
                              "unit_price": round(price_usd / FX_TO_USD[currency], 2),
                              "discount_pct": r.choices([0, 5, 10, 15, 20], [.6, .15, .12, .08, .05])[0]})
            lines_total += len(lines)
            status = r.choices(["completed", "cancelled", "returned"], [0.9, 0.06, 0.04])[0]
            if ts > END - timedelta(days=10) and status == "completed" and fulfillment == "ship":
                status = "shipped"
            created = ts + timedelta(seconds=r.randint(1, 120))
            o = {"order_id": f"SO-{n:07d}", "order_ts": ts, "customer_email": cust["email"],
                 "ecommerce_customer_id": f"ECOM-{int(cust['customer_id'][1:]):06d}",
                 "channel": r.choices(["web", "mobile_app", "marketplace"], [0.55, 0.3, 0.15])[0],
                 "currency": currency, "fulfillment_type": fulfillment,
                 "ship_from_warehouse": r.choice(WAREHOUSES)[0] if fulfillment == "ship" else None,
                 "status": status, "lines": lines, "created_at": created, "updated_at": created}
            self.orders_list.append(o)
        self.counts["sales_orders"] = len(self.orders_list)
        self.counts["sales_lines"] = lines_total

        # ---- deliberate problems ------------------------------------------------
        o_all = self.orders_list
        drop1 = [o for o in o_all if o["updated_at"] < CUTOFF]
        # inconsistent categorical formats
        for o in r.sample(o_all, 2_000):
            o["channel"] = r.choice({"web": ["Web", "WEB ", " web"], "mobile_app": ["Mobile", "mobile-app", "MOBILE_APP"],
                                     "marketplace": ["Marketplace", "MARKETPLACE"]}[o["channel"]])
            self.issues["sales_channel_inconsistent_case"] += 1
        for o in r.sample(o_all, 600):
            o["currency"] = o["currency"].lower()
            self.issues["sales_currency_lowercase"] += 1
        # guest checkouts (email not in CRM) and missing customer email
        for o in r.sample(o_all, 500):
            o["customer_email"] = f"guest{r.randint(10_000, 99_999)}@mail.test"
            o["ecommerce_customer_id"] = None
            self.issues["sales_guest_customer_not_in_crm"] += 1
        for o in r.sample(o_all, 60):
            o["customer_email"] = None
            self.issues["sales_missing_customer_email"] += 1
        # emails typed with different case/spacing than the CRM record (still resolvable)
        for o in r.sample(o_all, 1_500):
            if o["customer_email"]:
                o["customer_email"] = f" {o['customer_email'].title()} "
                self.issues["sales_email_needs_normalizing"] += 1
        # invalid lines: unknown SKU, non-positive quantity
        for o in r.sample(o_all, 60):
            o["lines"][0]["sku"] = f"ZZ-{r.randint(90000, 99999)}"
            self.issues["sales_unknown_sku_lines"] += 1
        for o in r.sample(o_all, 40):
            o["lines"][-1]["quantity"] = r.choice([0, -1, -2])
            self.issues["sales_non_positive_quantity_lines"] += 1
        # impossible dates (in the future)
        for o in r.sample(drop1, 30):
            o["order_ts"] = o["order_ts"].replace(year=2027)
            self.issues["sales_future_order_date"] += 1
        # missing primary key (must be quarantined at ingestion)
        for o in r.sample(drop1, 25):
            o["order_id"] = None
            self.issues["sales_missing_order_id"] += 1
        # late-arriving: May orders that only reach the API in June
        may = [o for o in o_all if datetime(2026, 5, 1) <= o["order_ts"] < CUTOFF and o["order_id"]]
        for o in r.sample(may, 250):
            o["created_at"] = o["updated_at"] = rnd_dt(r, CUTOFF, CUTOFF + timedelta(days=10))
            self.issues["sales_late_arriving_orders"] += 1
        # status updates: an order changes after it was first loaded (new version in drop_2)
        self.order_updates = []
        candidates = [o for o in o_all if o["updated_at"] < CUTOFF and o["status"] == "completed" and o["order_id"]]
        for o in r.sample(candidates, 400):
            v2 = json.loads(json.dumps(o, default=str))
            v2["status"] = "returned"
            v2["updated_at"] = rnd_dt(r, CUTOFF, END - timedelta(days=1))
            self.order_updates.append(v2)
        self.issues["sales_status_updates_in_june"] = len(self.order_updates)
        # exact duplicate documents (the API returns some records twice)
        self.api_duplicates = r.sample([o for o in o_all if o["order_id"]], 300)
        self.issues["sales_duplicate_documents"] = len(self.api_duplicates)

    # ------------------------------------------------------------------ shipments (JSON)
    def shipments(self):
        r = self.rng
        self.shipment_list = []
        shippable = [o for o in self.orders_list if o["fulfillment_type"] == "ship" and o["order_id"]
                     and o["status"] in ("completed", "shipped", "returned") and o["order_ts"].year < 2027]
        r.shuffle(shippable)
        missing = shippable[:150]                                 # orders that never got a shipment record
        self.issues["shipments_missing_for_shipped_orders"] = len(missing)
        for o in shippable[150:]:
            carrier = r.choices(list(CARRIERS), [0.45, 0.35, 0.2])[0]
            shipped = o["order_ts"] + timedelta(hours=r.randint(6, 72))
            promised = (shipped + timedelta(days=r.choice([2, 3, 5]))).date()
            transit = r.choices([1, 2, 3, 4, 5, 6, 8], [.2, .35, .22, .1, .06, .04, .03])[0]
            delivered = shipped + timedelta(days=transit, hours=r.randint(0, 10))
            status = "delivered"
            if delivered > END:
                delivered, status = None, "in_transit"
            region = r.choice(list(REGIONS))
            city, state = r.choice(REGIONS[region])
            self.shipment_list.append({
                "tracking_number": f"{carrier[:2].upper()}{r.randint(10**9, 10**10 - 1)}",
                "carrier": carrier, "order_id": o["order_id"], "origin_warehouse": o["ship_from_warehouse"],
                "shipped_at": shipped, "promised_date": promised, "delivered_at": delivered, "status": status,
                "destination": {"city": city, "state": state},
                "cost": {"amount": round(r.uniform(4.5, 38.0), 2), "currency": "USD"},
                "weight_kg": round(r.uniform(0.2, 22.0), 2),
            })
        # orphan shipments: reference orders that do not exist
        for _ in range(50):
            s = dict(r.choice(self.shipment_list))
            s["tracking_number"] = f"OR{r.randint(10**9, 10**10 - 1)}"
            s["order_id"] = f"SO-{r.randint(9_000_000, 9_999_999)}"
            self.shipment_list.append(s)
        self.issues["shipments_orphan_order_reference"] = 50
        for s in r.sample([s for s in self.shipment_list if s["delivered_at"]], 30):
            s["delivered_at"] = s["shipped_at"] - timedelta(hours=r.randint(2, 30))
            self.issues["shipments_delivered_before_shipped"] += 1
        self.counts["shipments"] = len(self.shipment_list)

    # ------------------------------------------------------------------ inventory snapshots (CSV)
    def inventory(self):
        r = self.rng
        months = []
        d = date(2025, 1, 31)
        while d <= END.date():
            months.append(d)
            nxt = date(d.year + (d.month // 12), d.month % 12 + 1, 1)
            d = date(nxt.year + (nxt.month // 12), nxt.month % 12 + 1, 1) - timedelta(days=1)
        per_file = TARGETS["inventory_rows"] // (len(months) * len(WAREHOUSES)) + 1
        self.inventory_files = []           # (snapshot_date, warehouse, rows)
        total = 0
        for wh in WAREHOUSES:
            tracked = r.sample(self.products_list[:4_960], per_file)
            qty = {p["sku"]: r.randint(20, 400) for p in tracked}
            for snap in months:
                rows = []
                for p in tracked:
                    if total >= TARGETS["inventory_rows"]:
                        break
                    qty[p["sku"]] = max(0, qty[p["sku"]] + r.randint(-80, 90))
                    q = qty[p["sku"]]
                    rows.append([snap.strftime(wh[5]), wh[0], p["sku"], q, min(q, r.randint(0, 25)),
                                 r.choice([25, 40, 60, 80]), p["unit_cost"]])
                    total += 1
                self.inventory_files.append((snap, wh, rows))
        flat = [row for _, _, rows in self.inventory_files for row in rows]
        for row in r.sample(flat, 180):
            row[3] = -r.randint(1, 40)
            self.issues["inventory_negative_quantity"] += 1
        for row in r.sample(flat, 60):
            row[2] = ""
            self.issues["inventory_blank_sku"] += 1
        for row in r.sample(flat, 400):
            row[1] = row[1].lower()
            self.issues["inventory_lowercase_warehouse_code"] += 1
        for snap, wh, rows in r.sample(self.inventory_files, 25):          # duplicated lines in an export
            dup = r.sample(rows, min(8, len(rows)))
            rows.extend([list(x) for x in dup])
            self.issues["inventory_duplicate_rows"] += len(dup)
        self.counts["inventory_rows"] = sum(len(x[2]) for x in self.inventory_files)

    # ------------------------------------------------------------------ purchase orders (Excel)
    def purchase_orders(self):
        r = self.rng
        self.po_list = []
        for i in range(1, TARGETS["purchase_orders"] + 1):
            p = r.choice(self.products_list[:4_960])
            od = rnd_dt(r, START, END - timedelta(days=1))
            lead = next(s["lead_time_days"] for s in self.supplier_rows if s["supplier_id"] == p["supplier_id"])
            expected = od + timedelta(days=lead)
            received = od + timedelta(days=max(1, int(lead * r.uniform(0.7, 1.5))))
            qty = r.choice([50, 100, 150, 200, 300, 500])
            cur = r.choices(["USD", "EUR", "CNY"], [0.8, 0.1, 0.1])[0]
            status, qty_rec = "Received", qty
            if received > END:
                status, qty_rec, received = "Open", 0, None
            elif r.random() < 0.08:
                status, qty_rec = "Partially Received", int(qty * r.uniform(0.4, 0.9))
            elif r.random() < 0.04:
                status, qty_rec, received = "Cancelled", 0, None
            last_mod = max(od, received) if received else od
            self.po_list.append({
                "po_number": f"PO-{i:06d}", "supplier_id": p["supplier_id"],
                "item_code": p["sku"].replace("-", "").lower(),           # ERP stores SKUs in its own format
                "order_date": od, "expected_date": expected.date(), "received_date": received.date() if received else None,
                "qty_ordered": qty, "qty_received": qty_rec, "unit_cost": round(p["unit_cost"] / FX_TO_USD[cur], 2),
                "currency": cur, "status": status, "last_modified": last_mod})
        for po in r.sample(self.po_list, 500):
            po["supplier_id"] = po["supplier_id"].lower().replace("sup", "sup-")
            self.issues["po_supplier_id_inconsistent_format"] += 1
        for po in r.sample(self.po_list, 400):
            po["status"] = po["status"].upper()
            self.issues["po_status_inconsistent_case"] += 1
        for po in r.sample(self.po_list, 15):
            po["item_code"] = f"xx{r.randint(10000, 99999)}"
            self.issues["po_unknown_item_code"] += 1
        self.counts["purchase_orders"] = len(self.po_list)

    # ------------------------------------------------------------------ writers
    def write(self):
        for drop in (1, 2):
            (self.out / f"drop_{drop}").mkdir(parents=True, exist_ok=True)
        self._write_api()
        self._write_crm()
        self._write_products()
        self._write_suppliers_and_pos()
        self._write_inventory()
        self._write_shipments()
        self._write_seeds()
        manifest = {"seed": SEED, "simulated": True, "period": [START.isoformat(), END.isoformat()],
                    "drop_cutoff": CUTOFF.isoformat(), "counts": self.counts,
                    "deliberate_data_quality_issues": dict(sorted(self.issues.items()))}
        (self.out / "manifest.json").write_text(json.dumps(manifest, indent=2))
        return manifest

    @staticmethod
    def _api_doc(o: dict) -> dict:
        ts = o["order_ts"]
        # The API is inconsistent: most timestamps are ISO-8601 UTC, some are "YYYY-MM-DD HH:MM:SS".
        if isinstance(ts, datetime):
            ts = ts.strftime("%Y-%m-%dT%H:%M:%SZ") if zlib.crc32((o["order_id"] or "").encode()) % 10 else ts.strftime("%Y-%m-%d %H:%M:%S")
        upd = o["updated_at"]
        upd = upd.strftime("%Y-%m-%dT%H:%M:%SZ") if isinstance(upd, datetime) else upd.replace(" ", "T") + ("Z" if not str(upd).endswith("Z") else "")
        return {"order_id": o["order_id"], "order_ts": ts if isinstance(ts, str) else str(ts),
                "customer": {"email": o["customer_email"], "ecommerce_customer_id": o["ecommerce_customer_id"]},
                "channel": o["channel"], "currency": o["currency"], "fulfillment_type": o["fulfillment_type"],
                "ship_from_warehouse": o["ship_from_warehouse"], "status": o["status"],
                "lines": o["lines"], "updated_at": upd}

    def _write_api(self):
        drops = {1: [], 2: []}
        for o in self.orders_list:
            drops[1 if o["updated_at"] < CUTOFF else 2].append(self._api_doc(o))
        for v2 in self.order_updates:
            drops[2].append(self._api_doc({**v2, "order_ts": v2["order_ts"]}))
        for o in self.api_duplicates:
            drops[1 if o["updated_at"] < CUTOFF else 2].append(self._api_doc(o))
        for d, docs in drops.items():
            p = self.out / f"drop_{d}" / "sales_api" / "orders.jsonl"
            p.parent.mkdir(parents=True, exist_ok=True)
            with open(p, "w") as f:
                for doc in docs:
                    f.write(json.dumps(doc) + "\n")
            self.counts[f"api_documents_drop_{d}"] = len(docs)

    def _write_crm(self):
        cols = ["customer_id", "first_name", "last_name", "email", "phone", "city", "state", "region", "segment", "created_at", "updated_at"]
        d1 = [c for c in self.customer_list if c["updated_at"] < CUTOFF]
        d2 = [c for c in self.customer_list if c["updated_at"] >= CUTOFF] + self.customer_changes
        for d, rows in ((1, d1), (2, d2)):
            write_csv(self.out / f"drop_{d}" / "crm" / "customers.csv", cols, [[c[k] for k in cols] for c in rows])
        self.counts["customers"] = len(self.customer_list)

    def _write_products(self):
        r = self.rng
        hdr = ["product_id", "sku", "product_name", "category", "subcategory", "brand", "supplier_id", "unit_cost", "list_price", "currency", "updated_at"]

        def row(p, as_of):
            price = self.price_at(p, as_of)
            if as_of < CUTOFF:   # the June changes are not in the drop_1 extract
                price = self.price_at(p, CUTOFF - timedelta(seconds=1))
            return [p["product_id"], p["sku"], p["product_name"], p["category"], p["subcategory"], p["brand"],
                    p["supplier_id"], p["unit_cost"], price, "USD", (max([p["created_at"]] + [e for e, _, _ in p["price_history"] if e < as_of])).strftime("%Y-%m-%d %H:%M:%S")]

        d1 = [row(p, CUTOFF - timedelta(seconds=1)) for p in self.products_list if p["created_at"] < CUTOFF]
        for rw in r.sample(d1, 300):
            rw[3] = r.choice([rw[3].lower(), rw[3].upper(), rw[3] + " "])
            self.issues["products_category_inconsistent_case"] += 1
        for rw in r.sample(d1, 25):
            rw[3] = ""
            self.issues["products_missing_category"] += 1
        d1 += [list(x) for x in r.sample(d1, 20)]
        self.issues["products_duplicate_rows"] = 20
        write_csv(self.out / "drop_1" / "products" / "product_catalog_2026-05-31.csv", hdr, d1)
        new = [row(p, END) for p in self.products_list if p["created_at"] >= CUTOFF]
        write_csv(self.out / "drop_2" / "products" / "product_catalog_new_2026-06.csv", hdr, new)
        self.issues["products_new_in_june"] = len(new)
        upd = [[p["sku"], np_, nc, eff.strftime("%m/%d/%Y"), r.choice(["Supplier cost change", "Promotion ended", "Market adjustment", "Promotion"])]
               for p, eff, np_, nc in self.june_price_changes]
        write_xlsx(self.out / "drop_2" / "products" / "price_updates_2026-06.xlsx", "PriceUpdates",
                   ["sku", "new_list_price", "new_unit_cost", "effective_date", "reason"], upd)
        self.issues["products_price_changes_june_scd2"] = len(upd)
        self.counts["products"] = len(self.products_list)

    def _write_suppliers_and_pos(self):
        hdr = ["supplier_id", "supplier_name", "country", "lead_time_days", "payment_terms", "rating"]
        for d in (1, 2):
            rows = [[s[k] for k in hdr] for s in self.supplier_rows if s["drop"] <= d]
            write_xlsx(self.out / f"drop_{d}" / "erp" / "suppliers.xlsx", "Suppliers", hdr, rows)
        self.counts["suppliers"] = len(self.supplier_rows)
        po_hdr = ["po_number", "supplier_id", "item_code", "order_date", "expected_date", "received_date",
                  "qty_ordered", "qty_received", "unit_cost", "currency", "status", "last_modified"]
        r = self.rng
        by_month = defaultdict(list)
        for po in self.po_list:
            by_month[po["order_date"].strftime("%Y-%m")].append(po)

        def as_row(po, as_of):
            p = dict(po)
            if p["received_date"] and datetime.combine(p["received_date"], datetime.min.time()) >= as_of:
                p["received_date"], p["qty_received"], p["status"] = None, 0, "Open"
                p["last_modified"] = p["order_date"]
            # ERP exports dates as real Excel dates, except one clerk who types text dates
            od = p["order_date"] if r.random() > 0.05 else p["order_date"].strftime("%Y/%m/%d")
            if not isinstance(od, str):
                self.issues  # noqa: B018
            return [p["po_number"], p["supplier_id"], p["item_code"], od, p["expected_date"], p["received_date"],
                    p["qty_ordered"], p["qty_received"], p["unit_cost"], p["currency"], p["status"], p["last_modified"]]

        for month, pos in sorted(by_month.items()):
            first_of = datetime.strptime(month + "-01", "%Y-%m-%d")
            if first_of < CUTOFF:
                write_xlsx(self.out / "drop_1" / "erp" / f"purchase_orders_{month}.xlsx", "PurchaseOrders", po_hdr,
                           [as_row(po, CUTOFF) for po in pos])
            # ERP re-exports the last two months in June because receipts changed them -> new file hash
            if first_of >= datetime(2026, 4, 1):
                write_xlsx(self.out / "drop_2" / "erp" / f"purchase_orders_{month}.xlsx", "PurchaseOrders", po_hdr,
                           [as_row(po, END + timedelta(days=1)) for po in pos])

    def _write_inventory(self):
        hdr = ["snapshot_date", "warehouse_code", "sku", "qty_on_hand", "qty_reserved", "reorder_point", "unit_cost"]
        for snap, wh, rows in self.inventory_files:
            d = 1 if datetime.combine(snap, datetime.min.time()) < CUTOFF else 2
            write_csv(self.out / f"drop_{d}" / "inventory" / wh[0] / f"inventory_{wh[0]}_{snap:%Y-%m-%d}.csv", hdr, rows)

    def _write_shipments(self):
        def fmt(dt, style):
            if dt is None:
                return None
            if style == "iso":
                return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
            if style == "us_text":
                return dt.strftime("%m/%d/%Y %H:%M")
            return int(dt.replace(tzinfo=timezone.utc).timestamp())

        groups = defaultdict(list)
        for s in self.shipment_list:
            # a shipment shows up in the carrier file for the month it was last updated (delivered or shipped)
            last = s["delivered_at"] or s["shipped_at"]
            last = max(last, s["shipped_at"])
            groups[(s["carrier"], last.strftime("%Y-%m"))].append(s)
        r = self.rng
        dup_count = 0
        for (carrier, month), ships in sorted(groups.items()):
            style = CARRIERS[carrier]
            recs = [{"tracking_number": s["tracking_number"], "order_id": s["order_id"],
                     "origin_warehouse": s["origin_warehouse"], "shipped_at": fmt(s["shipped_at"], style),
                     "promised_date": s["promised_date"].isoformat(), "delivered_at": fmt(s["delivered_at"], style),
                     "status": s["status"], "destination": s["destination"], "cost": s["cost"], "weight_kg": s["weight_kg"]}
                    for s in ships]
            if dup_count < 80 and len(recs) > 10:
                extra = r.sample(recs, 4)
                recs.extend(extra)
                dup_count += len(extra)
            first_of = datetime.strptime(month + "-01", "%Y-%m-%d")
            d = 1 if first_of < CUTOFF else 2
            path = self.out / f"drop_{d}" / "logistics" / carrier / f"shipments_{carrier}_{month}.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps({"carrier": carrier, "exported_at": f"{month}-28T23:00:00Z",
                                        "date_format": style, "shipments": recs}, indent=1))
        self.issues["shipments_duplicate_records"] = dup_count

    def _write_seeds(self):
        """Reference data the warehouse needs: warehouses and monthly FX rates (both simulated)."""
        seeds = settings.dbt_dir / "seeds"
        write_csv(seeds / "warehouses.csv", ["warehouse_code", "warehouse_name", "city", "state", "region"],
                  [list(w[:5]) for w in WAREHOUSES])
        rows, d = [], date(2025, 1, 1)
        r = random.Random(7)
        while d <= date(2026, 6, 1):
            for cur, base in FX_TO_USD.items():
                rate = 1.0 if cur == "USD" else round(base * r.uniform(0.97, 1.03), 4)
                rows.append([d.isoformat(), cur, rate])
            d = date(d.year + (d.month // 12), d.month % 12 + 1, 1)
        write_csv(seeds / "fx_rates.csv", ["rate_month", "currency", "usd_per_unit"], rows)


def main() -> None:
    out = settings.data_dir / "generated"
    g = Generator(out)
    g.suppliers()
    g.products()
    g.customers()
    g.orders()
    g.shipments()
    g.inventory()
    g.purchase_orders()
    m = g.write()
    print(json.dumps(m, indent=2))


if __name__ == "__main__":
    main()
