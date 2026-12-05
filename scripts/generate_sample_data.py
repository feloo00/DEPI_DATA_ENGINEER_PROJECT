"""Generate deterministic, intentionally "dirty" sample datasets.

Produces:
  data/incoming/customers/customers_batch_00N.csv   (CSV, changing records across batches)
  data/incoming/orders/orders_batch_00N.csv         (CSV, order lines)
  data/incoming/transactions/transactions_batch_00N.json  (nested JSON payments)
  mock_api/data/products.json                       (served by the mock REST API)
  mock_api/site/catalog_page_N.html                 (served by the mock product website)

The data deliberately contains duplicates, missing values, inconsistent formats,
invalid rows and changed records so that every cleaning rule in the pipeline is
exercised. Re-running with the same seed produces identical files.

Usage:  python scripts/generate_sample_data.py
"""
from __future__ import annotations

import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

SEED = 42
ROOT = Path(__file__).resolve().parents[1]
INCOMING = ROOT / "data" / "incoming"
API_DATA = ROOT / "mock_api" / "data"
SITE = ROOT / "mock_api" / "site"

rng = random.Random(SEED)

FIRST = ["Ahmed", "Mona", "Omar", "Sara", "Youssef", "Nour", "Karim", "Laila", "Hassan", "Mariam",
         "John", "Emma", "Liam", "Olivia", "Noah", "Ava", "Lucas", "Mia", "Adam", "Hana"]
LAST = ["Hassan", "Ali", "Ibrahim", "Mahmoud", "Saleh", "Farouk", "Smith", "Brown", "Wilson",
        "Taylor", "Adel", "Mostafa", "Kamal", "Nabil", "Johnson", "Lee"]
# (canonical country, list of messy spellings, cities)
COUNTRIES = [
    ("Egypt", ["Egypt", "EG", "egypt", " EGY "], ["Cairo", "Alexandria", "Giza", "Mansoura"]),
    ("Saudi Arabia", ["Saudi Arabia", "KSA", "SA", "saudi arabia"], ["Riyadh", "Jeddah", "Dammam"]),
    ("United Arab Emirates", ["UAE", "United Arab Emirates", "AE"], ["Dubai", "Abu Dhabi", "Sharjah"]),
    ("United States", ["USA", "US", "United States"], ["New York", "Austin", "Seattle"]),
    ("United Kingdom", ["UK", "GB", "United Kingdom"], ["London", "Manchester"]),
]
SEGMENTS = ["Consumer", "Corporate", "Small Business"]
CATEGORIES = {
    "Electronics": ["Wireless Earbuds", "Smart Watch", "Bluetooth Speaker", "USB-C Charger",
                    "Power Bank", "Mechanical Keyboard", "Gaming Mouse", "4K Monitor", "Webcam HD"],
    "Home & Kitchen": ["Coffee Maker", "Air Fryer", "Blender Pro", "Chef Knife Set", "Non-stick Pan",
                       "Electric Kettle", "Vacuum Robot"],
    "Fashion": ["Leather Wallet", "Running Shoes", "Denim Jacket", "Sunglasses", "Backpack",
                "Cotton T-Shirt", "Wool Scarf"],
    "Books": ["Data Engineering 101", "Python Cookbook", "SQL Mastery", "Clean Pipelines",
              "Statistics Primer"],
    "Sports": ["Yoga Mat", "Dumbbell Pair", "Jump Rope", "Water Bottle", "Cycling Helmet",
               "Tennis Racket"],
}
BRANDS = ["Nova", "Apex", "Lumen", "Orbit", "Vertex", "Zenith", "Pulse"]
PAYMENT_METHODS = ["credit_card", "Credit Card", "paypal", "PayPal", "cash_on_delivery", "COD",
                   "wallet", "debit_card"]
ORDER_STATUSES = ["delivered", "Delivered", "DELIVERED ", "shipped", "Shipped", "processing",
                  "cancelled", "Canceled", "returned"]


def messy_date(d: date | datetime) -> str:
    """Render a date in one of several unambiguous but inconsistent formats."""
    fmt = rng.choice(["%Y-%m-%d", "%Y-%m-%d", "%Y/%m/%d", "%d-%b-%Y", "%b %d %Y"])
    return d.strftime(fmt)


def messy_phone() -> str:
    n = "".join(str(rng.randint(0, 9)) for _ in range(9))
    return rng.choice([f"+201{n}", f"01{n}", f"(01) {n[:3]}-{n[3:]}", f"00201{n}", ""])


# --------------------------------------------------------------------------- products
def build_products() -> list[dict]:
    products, pid = [], 1000
    for cat, names in CATEGORIES.items():
        for name in names:
            pid += 1
            base = {"Electronics": 80, "Home & Kitchen": 60, "Fashion": 40, "Books": 25,
                    "Sports": 30}[cat]
            price = round(rng.uniform(base * 0.3, base * 3), 2)
            products.append({
                "id": pid,
                "title": name if rng.random() > 0.1 else f"  {name.upper()} ",
                "category": rng.choice([cat, cat.lower(), cat.upper()]),
                "brand": rng.choice(BRANDS) if rng.random() > 0.08 else None,
                "price": price if rng.random() > 0.15 else f"${price}",
                "currency": "USD",
                "description": f"{name} by a trusted brand.",
                "updated_at": "2026-03-01T08:00:00Z",
            })
    # a duplicate product record coming back from the API
    products.append(dict(products[3]))
    # a product with a missing price (must be handled, not crash)
    products[7]["price"] = None
    return products


def write_api_and_site(products: list[dict]) -> None:
    API_DATA.mkdir(parents=True, exist_ok=True)
    SITE.mkdir(parents=True, exist_ok=True)
    (API_DATA / "products.json").write_text(json.dumps(products, indent=2), encoding="utf-8", newline="\n")

    unique = {p["id"]: p for p in products}.values()
    cards = []
    for p in unique:
        rating = round(rng.uniform(2.5, 5.0), 1)
        reviews = rng.randint(0, 900)
        stock = rng.choice(["In stock", "In stock", "In stock", "Out of stock",
                            f"Only {rng.randint(1, 5)} left"])
        cards.append(
            f'<div class="product-card" data-product-id="{p["id"]}">\n'
            f'  <h2 class="product-name">{str(p["title"]).strip()}</h2>\n'
            f'  <span class="rating">{rating} out of 5</span>\n'
            f'  <span class="reviews">({reviews} reviews)</span>\n'
            f'  <span class="stock">{stock}</span>\n'
            f'</div>'
        )
    per_page = 12
    pages = [cards[i:i + per_page] for i in range(0, len(cards), per_page)]
    for i, chunk in enumerate(pages, start=1):
        nxt = (f'<a class="next" href="/catalog/page/{i + 1}">Next</a>'
               if i < len(pages) else "")
        html = (
            "<!DOCTYPE html>\n<html><head><meta charset='utf-8'><title>ShopLite Catalog - page "
            f"{i}</title></head>\n<body>\n<h1>ShopLite Catalog</h1>\n<div class='grid'>\n"
            + "\n".join(chunk) + f"\n</div>\n<nav>{nxt}</nav>\n</body></html>\n"
        )
        (SITE / f"catalog_page_{i}.html").write_text(html, encoding="utf-8", newline="\n")


# --------------------------------------------------------------------------- customers
def build_customer(cid: int, signup: date) -> dict:
    first, last = rng.choice(FIRST), rng.choice(LAST)
    country, spellings, cities = rng.choice(COUNTRIES)
    email = f"{first}.{last}{cid}@example.com".lower()
    return {
        "customer_id": f"C{cid:05d}",
        "first_name": first if rng.random() > 0.05 else f" {first.lower()} ",
        "last_name": last,
        "email": email if rng.random() > 0.15 else email.upper(),
        "phone": messy_phone(),
        "city": rng.choice(cities) if rng.random() > 0.06 else "",
        "country": rng.choice(spellings),
        "segment": rng.choice(SEGMENTS),
        "signup_date": messy_date(signup),
        "updated_at": signup.isoformat() + " 09:00:00",
        "_country": country,
        "_cities": cities,
    }


def write_csv(path: Path, rows: list[dict], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore", lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


CUSTOMER_FIELDS = ["customer_id", "first_name", "last_name", "email", "phone", "city",
                   "country", "segment", "signup_date", "updated_at"]
ORDER_FIELDS = ["order_id", "line_number", "customer_id", "product_id", "order_date",
                "quantity", "unit_price", "discount_pct", "order_status", "shipping_city"]

BATCHES = [  # (batch number, first order date, last order date)
    (1, date(2026, 1, 1), date(2026, 1, 31)),
    (2, date(2026, 2, 1), date(2026, 2, 28)),
    (3, date(2026, 3, 1), date(2026, 3, 31)),
]


def main() -> None:
    products = build_products()
    write_api_and_site(products)
    product_ids = sorted({p["id"] for p in products})
    price_of = {}
    for p in products:
        raw = p["price"]
        if raw is not None:
            price_of[p["id"]] = float(str(raw).lstrip("$"))

    customers: dict[str, dict] = {}
    next_cid = 1
    order_seq = 50000
    txn_seq = 900000
    order_lines_by_batch: dict[int, list[dict]] = {}

    for batch, start, end in BATCHES:
        batch_customers: list[dict] = []
        # new customers this batch
        n_new = 120 if batch == 1 else 35
        for _ in range(n_new):
            signup = start - timedelta(days=rng.randint(0 if batch > 1 else 30,
                                                         60 if batch == 1 else 20))
            c = build_customer(next_cid, signup)
            next_cid += 1
            customers[c["customer_id"]] = c
            batch_customers.append(c)

        # changed records: existing customers who moved city / changed segment
        if batch > 1:
            movers = rng.sample(sorted(k for k in customers if k not in
                                       {c["customer_id"] for c in batch_customers}), 12)
            for cid in movers:
                c = dict(customers[cid])
                if rng.random() < 0.6:
                    c["city"] = rng.choice([x for x in c["_cities"] if x != c["city"]] or c["_cities"])
                else:
                    c["segment"] = rng.choice([s for s in SEGMENTS if s != c["segment"]])
                c["updated_at"] = (start + timedelta(days=rng.randint(0, 5))).isoformat() + " 10:30:00"
                customers[cid] = c
                batch_customers.append(c)

        # data-quality problems
        dirty = list(batch_customers)
        dirty += [dict(r) for r in rng.sample(batch_customers, 5)]          # exact duplicates
        dup = dict(rng.choice(batch_customers)); dup["email"] = dup["email"].upper()
        dirty.append(dup)                                                   # near-duplicate
        bad = build_customer(99000 + batch, start); bad["customer_id"] = ""  # missing key
        dirty.append(bad)
        bad2 = build_customer(99100 + batch, start); bad2["email"] = "not-an-email"
        dirty.append(bad2)                                                  # invalid email -> nulled
        rng.shuffle(dirty)
        write_csv(INCOMING / "customers" / f"customers_batch_{batch:03d}.csv", dirty, CUSTOMER_FIELDS)

        # orders ---------------------------------------------------------------
        known = sorted(customers)
        lines: list[dict] = []
        n_orders = 260 + rng.randint(0, 40)
        for _ in range(n_orders):
            order_seq += 1
            cid = rng.choice(known)
            odate = start + timedelta(days=rng.randint(0, (end - start).days))
            status = rng.choice(ORDER_STATUSES)
            for ln in range(1, rng.randint(1, 4) + 1):
                pid = rng.choice(product_ids)
                price = price_of.get(pid, 19.99)
                lines.append({
                    "order_id": f"ORD-{order_seq}",
                    "line_number": ln,
                    "customer_id": cid,
                    "product_id": pid,
                    "order_date": messy_date(odate),
                    "quantity": rng.choice([1, 1, 1, 2, 2, 3, 4]),
                    "unit_price": rng.choice([f"{price:.2f}", f"${price:.2f}", f"{price}"]),
                    "discount_pct": rng.choice(["0", "0", "0", "5", "10", "15%", ""]),
                    "order_status": status,
                    "shipping_city": customers[cid]["city"],
                })
        dirty_lines = list(lines)
        dirty_lines += [dict(r) for r in rng.sample(lines, 8)]              # duplicate lines
        bad_lines = [dict(r) for r in rng.sample(lines, 6)]
        bad_lines[0]["quantity"] = -2                                       # negative quantity
        bad_lines[1]["customer_id"] = ""                                    # missing customer
        bad_lines[2]["product_id"] = 777777                                 # unknown product
        bad_lines[3]["order_date"] = "not a date"                           # unparsable date
        bad_lines[4]["unit_price"] = "abc"                                  # bad price
        bad_lines[5]["quantity"] = ""                                       # missing quantity
        for i, r in enumerate(bad_lines):
            r["line_number"] = 90 + i
        dirty_lines += bad_lines
        rng.shuffle(dirty_lines)
        write_csv(INCOMING / "orders" / f"orders_batch_{batch:03d}.csv", dirty_lines, ORDER_FIELDS)
        order_lines_by_batch[batch] = lines

        # status updates for previous batch's orders (changing records)
        if batch > 1:
            prev = [r for r in order_lines_by_batch[batch - 1]
                    if r["order_status"].strip().lower() in ("shipped", "processing")]
            updates = []
            for r in rng.sample(prev, min(15, len(prev))):
                u = dict(r)
                u["order_status"] = rng.choice(["delivered", "returned"])
                updates.append(u)
            with (INCOMING / "orders" / f"orders_batch_{batch:03d}.csv").open(
                    "a", newline="", encoding="utf-8") as f:
                csv.DictWriter(f, fieldnames=ORDER_FIELDS, extrasaction="ignore",
                           lineterminator="\n").writerows(updates)

        # transactions (nested JSON) ----------------------------------------------
        totals: dict[str, float] = {}
        odates: dict[str, str] = {}
        for r in lines:
            disc = r["discount_pct"].rstrip("%") or "0"
            amt = float(str(r["unit_price"]).lstrip("$")) * int(r["quantity"]) * (1 - float(disc) / 100)
            totals[r["order_id"]] = totals.get(r["order_id"], 0) + amt
            odates[r["order_id"]] = r["order_date"]
        txns = []
        for oid, amt in totals.items():
            method = rng.choice(PAYMENT_METHODS)
            ts = datetime.combine(start, datetime.min.time()) + timedelta(
                days=rng.randint(0, (end - start).days), hours=rng.randint(0, 23))
            if rng.random() < 0.08:  # a failed attempt followed by a success
                txn_seq += 1
                txns.append({"transaction_id": f"TXN-{txn_seq}", "order_id": oid,
                             "status": "FAILED", "processed_at": ts.isoformat() + "Z",
                             "payment": {"method": method, "amount": round(amt, 2),
                                         "currency": "USD"}})
                ts += timedelta(minutes=7)
            txn_seq += 1
            txns.append({"transaction_id": f"TXN-{txn_seq}", "order_id": oid,
                         "status": rng.choice(["SUCCESS", "success", "Success"]),
                         "processed_at": ts.isoformat() + "Z",
                         "payment": {"method": method, "amount": round(amt, 2),
                                     "currency": rng.choice(["USD", "usd"])}})
        txns += [json.loads(json.dumps(t)) for t in rng.sample(txns, 6)]    # duplicate deliveries
        txns.append({"transaction_id": None, "order_id": "ORD-1", "status": "SUCCESS",
                     "processed_at": "2026-01-01T00:00:00Z",
                     "payment": {"method": "wallet", "amount": -5, "currency": "USD"}})
        doc = {"source": "payment-gateway", "batch_id": f"txn_batch_{batch:03d}",
               "exported_at": (end + timedelta(days=1)).isoformat() + "T02:00:00Z",
               "transactions": txns}
        out = INCOMING / "transactions" / f"transactions_batch_{batch:03d}.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(doc, indent=2), encoding="utf-8", newline="\n")

    print(f"Generated {len(products)} product records, {len(customers)} customers, "
          f"{len(BATCHES)} batches -> {INCOMING}")


if __name__ == "__main__":
    main()
