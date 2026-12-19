#!/usr/bin/env python3
"""
Deterministic synthetic e-commerce batch generator (Bronze-layer source).

Usage:
  python generate_data.py --run-date 2026-12-14
  python generate_data.py --start-date 2026-12-01 --end-date 2026-12-20   # backfill history

Output layout (matches the OneLake Files/ partitioning in the roadmap):
  <out>/raw/orders/dt=YYYY-MM-DD/orders.csv
  <out>/raw/order_items/dt=YYYY-MM-DD/order_items.json     (NDJSON: one JSON object per line)
  <out>/raw/customers/dt=YYYY-MM-DD/customers.csv
  <out>/raw/products/dt=YYYY-MM-DD/products.csv
  <out>/raw/refunds/dt=YYYY-MM-DD/refunds.csv

Idempotency: every random choice is derived from (seed, entity, date) via a stable
hash, so re-running the same --run-date produces byte-identical files.

Injected data flaws (what your staging/Silver layer must handle):
  * duplicate order / order_item / refund rows within a batch
  * late-arriving order status updates (orders from 1-3 days ago re-sent with newer updated_at)
  * late refunds (1-14 days after the order) and partial refunds
  * null customer emails, mixed-case emails
  * mixed timestamp formats ('YYYY-MM-DD HH:MM:SS' vs ISO 'YYYY-MM-DDTHH:MM:SSZ')
  * mixed currencies (INR and USD)
  * customer tier/city changes and product price/category changes over time (SCD2 fodder)
"""
import argparse
import csv
import hashlib
import json
import random
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from pathlib import Path

BASE_DATE = date(2026, 12, 1)   # universe "starts" here; backfill from this date
N_CUSTOMERS = 1000
N_PRODUCTS = 120
USD_RATE = 83.0
TIERS = ["Bronze", "Bronze", "Bronze", "Silver", "Silver", "Gold"]
CITIES = ["Lucknow", "Delhi", "Mumbai", "Bengaluru", "Pune", "Hyderabad", "Chennai", "Kolkata"]
CATEGORIES = ["Electronics", "Fashion", "Home", "Beauty", "Sports", "Books", "Toys", "Grocery"]


def H(*parts) -> int:
    """Stable hash -> int (python's hash() is salted per process, so don't use it)."""
    return int(hashlib.md5("|".join(map(str, parts)).encode()).hexdigest()[:12], 16)


def day_ts(d: date, seed_int: int) -> datetime:
    return datetime.combine(d, time(0)) + timedelta(seconds=seed_int % 86400)


def fmt_ts(dt: datetime, messy: bool) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ") if messy else dt.strftime("%Y-%m-%d %H:%M:%S")


# ---------------------------------------------------------------- customers
def signup_date(cid: int) -> date:
    return BASE_DATE + timedelta(days=(cid * 37) % 45)


def customer_row(seed, cid, d):
    k = (d.toordinal() - cid % 14) // 14           # tier changes every 14 days (per-customer phase)
    r = H(seed, "em", cid, k) % 100
    email = None if r < 4 else f"user{cid}@example.com"
    if 4 <= r < 7 and email is None:
        email = None
    elif 4 <= r < 7:
        email = f"User{cid}@Example.COM"
    return {
        "customer_id": f"C{cid:05d}",
        "full_name": f"Customer {cid}",
        "email": email,
        "tier": TIERS[H(seed, "tier", cid, k) % len(TIERS)],
        "city": CITIES[H(seed, "city", cid, k // 4) % len(CITIES)],   # city changes ~every 56 days
        "signup_date": signup_date(cid).isoformat(),
        "updated_at": fmt_ts(day_ts(d, H(seed, "cts", cid, d.toordinal())), False),
    }


def customers_for_day(seed, d):
    rows = []
    for cid in range(1, N_CUSTOMERS + 1):
        s = signup_date(cid)
        if d == s or (d > s and (d.toordinal() - cid % 14) % 14 == 0):
            rows.append(customer_row(seed, cid, d))
    return rows


# ----------------------------------------------------------------- products
def intro_date(pid: int) -> date:
    return BASE_DATE + timedelta(days=(pid * 13) % 20)


def price_on(seed, pid, d):
    base = 199 + H(seed, "bp", pid) % 4800
    k = (d.toordinal() - pid % 10) // 10            # price changes every 10 days (per-product phase)
    return round(base * (1 + 0.05 * ((H(seed, "pr", pid, k) % 5) - 2)), 0)


def category_on(seed, pid, d):
    k = (d.toordinal() - pid % 10) // 10 // 3       # category re-mapped occasionally
    base, alt = CATEGORIES[pid % len(CATEGORIES)], CATEGORIES[(pid + 3) % len(CATEGORIES)]
    return alt if H(seed, "cat", pid, k) % 5 == 0 else base


def products_for_day(seed, d):
    rows = []
    for pid in range(1, N_PRODUCTS + 1):
        s = intro_date(pid)
        if d == s or (d > s and (d.toordinal() - pid % 10) % 10 == 0):
            rows.append({
                "product_id": f"P{pid:04d}",
                "product_name": f"Product {pid}",
                "category": category_on(seed, pid, d),
                "list_price_inr": price_on(seed, pid, d),
                "updated_at": fmt_ts(day_ts(d, H(seed, "pts", pid, d.toordinal())), False),
            })
    return rows


# ------------------------------------------------------------------- orders
@lru_cache(maxsize=64)
def gen_orders(seed: int, d: date):
    """Canonical (clean) orders + items for a date. Pure function of (seed, d)."""
    rng = random.Random(H(seed, "orders", d.isoformat()))
    active_c = [c for c in range(1, N_CUSTOMERS + 1) if signup_date(c) <= d]
    active_p = [p for p in range(1, N_PRODUCTS + 1) if intro_date(p) <= d]
    if not active_c or not active_p:
        return (), ()
    n = max(3, int(len(active_c) * 0.15 * (0.8 + 0.4 * rng.random())))
    orders, items = [], []
    for i in range(1, n + 1):
        oid = f"O{d:%Y%m%d}{i:05d}"
        ts = datetime.combine(d, time(0)) + timedelta(seconds=rng.randint(0, 86399))
        cur = "USD" if rng.random() < 0.05 else "INR"
        orders.append({"order_id": oid, "customer_id": f"C{rng.choice(active_c):05d}",
                       "order_ts": ts, "status": "placed", "currency": cur, "updated_at": ts})
        for ln in range(1, rng.randint(1, 4) + 1):
            pid = rng.choice(active_p)
            price = price_on(seed, pid, d)
            price = round(price / USD_RATE, 2) if cur == "USD" else price
            items.append({"order_item_id": f"{oid}-{ln}", "order_id": oid,
                          "product_id": f"P{pid:04d}", "quantity": rng.randint(1, 3),
                          "unit_price": price, "discount_pct": rng.choice([0, 0, 0, 5, 10]),
                          "_currency": cur})
    return tuple(orders), tuple(items)


def line_total(it):
    return round(it["quantity"] * it["unit_price"] * (1 - it["discount_pct"] / 100), 2)


def build_orders_and_items(seed, d):
    rng = random.Random(H(seed, "batch", d.isoformat()))
    orders, items = gen_orders(seed, d)
    order_rows = [dict(o) for o in orders]
    item_rows = [dict(i) for i in items]

    # late-arriving status updates for orders placed 1-3 days ago
    for lag in (1, 2, 3):
        for o in gen_orders(seed, d - timedelta(days=lag))[0]:
            if rng.random() < 0.06:
                u = dict(o)
                u["status"] = rng.choice(["shipped", "delivered", "cancelled"])
                u["updated_at"] = day_ts(d, rng.randint(0, 86399))
                order_rows.append(u)

    # exact duplicates (~2% orders, ~1.5% items)
    order_rows += [dict(r) for r in order_rows if rng.random() < 0.02]
    item_rows += [dict(r) for r in item_rows if rng.random() < 0.015]

    out_o = []
    for r in order_rows:
        messy = rng.random() < 0.05
        out_o.append({"order_id": r["order_id"], "customer_id": r["customer_id"],
                      "order_ts": fmt_ts(r["order_ts"], messy), "status": r["status"],
                      "currency": r["currency"], "updated_at": fmt_ts(r["updated_at"], messy)})
    out_i = [{k: v for k, v in r.items() if not k.startswith("_")} for r in item_rows]
    return out_o, out_i


# ------------------------------------------------------------------ refunds
def refunds_for_day(seed, d):
    """~4% of items get a (possibly partial) refund 1-14 days after the order date."""
    rng = random.Random(H(seed, "refdup", d.isoformat()))
    rows = []
    for lag in range(1, 15):
        od = d - timedelta(days=lag)
        orders, items = gen_orders(seed, od)
        for it in items:
            iid = it["order_item_id"]
            if H(seed, "refund", iid) % 100 < 4 and 1 + H(seed, "rlag", iid) % 14 == lag:
                frac = [1.0, 1.0, 0.5, 0.25][H(seed, "rfrac", iid) % 4]
                rows.append({
                    "refund_id": f"R-{iid}", "order_item_id": iid, "order_id": it["order_id"],
                    "refund_amount": round(line_total(it) * frac, 2), "currency": it["_currency"],
                    "reason": ["damaged", "not_as_described", "late_delivery", "changed_mind"][H(seed, "rr", iid) % 4],
                    "refund_date": d.isoformat(),
                    "updated_at": fmt_ts(day_ts(d, H(seed, "rts", iid)), False),
                })
    rows += [dict(r) for r in rows if rng.random() < 0.01]   # duplicate refund events
    return rows


# ---------------------------------------------------------------------- IO
def write_csv(path: Path, rows, fields):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if r[k] is None else r[k]) for k in fields})


def write_ndjson(path: Path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, sort_keys=True) + "\n")


def run_day(seed, d, out: Path):
    dt = f"dt={d.isoformat()}"
    orders, items = build_orders_and_items(seed, d)
    customers, products, refunds = customers_for_day(seed, d), products_for_day(seed, d), refunds_for_day(seed, d)
    write_csv(out / "raw/orders" / dt / "orders.csv", orders,
              ["order_id", "customer_id", "order_ts", "status", "currency", "updated_at"])
    write_ndjson(out / "raw/order_items" / dt / "order_items.json", items)
    write_csv(out / "raw/customers" / dt / "customers.csv", customers,
              ["customer_id", "full_name", "email", "tier", "city", "signup_date", "updated_at"])
    write_csv(out / "raw/products" / dt / "products.csv", products,
              ["product_id", "product_name", "category", "list_price_inr", "updated_at"])
    write_csv(out / "raw/refunds" / dt / "refunds.csv", refunds,
              ["refund_id", "order_item_id", "order_id", "refund_amount", "currency",
               "reason", "refund_date", "updated_at"])
    print(f"{d}: orders={len(orders)} items={len(items)} customers={len(customers)} "
          f"products={len(products)} refunds={len(refunds)}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run-date", help="single batch date YYYY-MM-DD")
    p.add_argument("--start-date", help="backfill start YYYY-MM-DD")
    p.add_argument("--end-date", help="backfill end YYYY-MM-DD (inclusive)")
    p.add_argument("--out-dir", default="./output")
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    parse = lambda s: datetime.strptime(s, "%Y-%m-%d").date()
    if a.run_date:
        days = [parse(a.run_date)]
    elif a.start_date and a.end_date:
        s, e = parse(a.start_date), parse(a.end_date)
        days = [s + timedelta(days=i) for i in range((e - s).days + 1)]
    else:
        p.error("provide --run-date, or --start-date and --end-date")
    for d in days:
        run_day(a.seed, d, Path(a.out_dir))


if __name__ == "__main__":
    main()
