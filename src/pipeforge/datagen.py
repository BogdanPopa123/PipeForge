"""Synthetic (deliberately dirty) datasets so every demo works offline.

Datasets: ecommerce.customers | ecommerce.products | ecommerce.orders | clickstream.events
"""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

COUNTRIES = ["RO", "DE", "FR", "IT", "ES", "NL", "PL", "UK", "US", "SE"]
CATEGORIES = ["electronics", "books", "fashion", "home", "sports", "toys", "grocery", "beauty"]
STATUSES = ["completed", "completed", "completed", "shipped", "pending", "cancelled", "returned"]
PAYMENTS = ["card", "paypal", "cash_on_delivery", "bank_transfer"]
PAGES = ["/", "/search", "/product", "/cart", "/checkout", "/account", "/help"]
ACTIONS = ["view", "view", "view", "click", "add_to_cart", "purchase"]
DEVICES = ["mobile", "desktop", "tablet"]
N_CUSTOMERS_DEFAULT, N_PRODUCTS_DEFAULT = 2000, 300


def customers(rows: int = N_CUSTOMERS_DEFAULT, seed: int = 42, dirty: bool = True) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    ids = np.arange(1, rows + 1)
    country = rng.choice(COUNTRIES, rows, p=[.3, .15, .1, .1, .08, .07, .07, .05, .05, .03]).astype(object)
    email = np.array([f"user{i}@example.com" for i in ids], dtype=object)
    signup = pd.Timestamp("2022-01-01") + pd.to_timedelta(rng.integers(0, 1400, rows), unit="D")
    df = pd.DataFrame({
        "Customer ID": ids,
        "Full Name": [f"Customer {i}" for i in ids],
        "Email": email,
        "Country": country,
        "Signup Date": signup.strftime("%Y-%m-%d"),
        "Segment": rng.choice(["consumer", "business", "vip"], rows, p=[.75, .2, .05]),
        "Age": rng.integers(18, 80, rows),
    })
    if dirty:
        idx = rng.choice(rows, max(1, rows // 50), replace=False)
        df.loc[idx, "Email"] = "not-an-email"                       # invalid emails
        idx = rng.choice(rows, max(1, rows // 30), replace=False)
        df.loc[idx, "Country"] = df.loc[idx, "Country"].str.lower() + " "   # case / whitespace noise
        idx = rng.choice(rows, max(1, rows // 100), replace=False)
        df.loc[idx, "Age"] = -1                                     # impossible values
        df = pd.concat([df, df.sample(max(1, rows // 100), random_state=seed)], ignore_index=True)  # duplicates
    return df


def products(rows: int = N_PRODUCTS_DEFAULT, seed: int = 42, dirty: bool = True) -> pd.DataFrame:
    rng = np.random.default_rng(seed + 1)
    ids = np.arange(1, rows + 1)
    cat = rng.choice(CATEGORIES, rows)
    return pd.DataFrame({
        "product_id": ids,
        "product_name": [f"{c}-item-{i}" for i, c in zip(ids, cat)],
        "category": cat,
        "price": np.round(rng.lognormal(3.2, 0.9, rows), 2),
        "in_stock": rng.random(rows) > 0.1,
    })


def orders(rows: int = 50_000, seed: int = 42, dirty: bool = True, n_customers: int = N_CUSTOMERS_DEFAULT,
           n_products: int = N_PRODUCTS_DEFAULT, start: str = "2025-01-01", days: int = 365) -> pd.DataFrame:
    rng = np.random.default_rng(seed + 2)
    prod = products(n_products, seed)
    prices, cats = prod["price"].to_numpy(), prod["category"].to_numpy()
    pid = rng.integers(1, n_products + 1, rows)
    # zipf-like popularity: a few customers buy a lot (creates data skew, like real life)
    cust = np.minimum(rng.zipf(1.5, rows), n_customers)
    cust = ((cust * 7919) % n_customers) + 1
    ts = pd.Timestamp(start) + pd.to_timedelta(np.sort(rng.integers(0, days * 86400, rows)), unit="s")
    quantity = rng.integers(1, 6, rows)
    payment = rng.choice(PAYMENTS, rows)
    # returns are not random: fashion, cash on delivery and bulk orders come back more often
    # (this is the signal the demo ML model learns)
    p_ret = 0.04 + 0.22 * (cats[pid - 1] == "fashion") + 0.15 * (payment == "cash_on_delivery") + 0.10 * (quantity >= 4)
    status = rng.choice(["completed", "completed", "completed", "shipped", "pending", "cancelled"], rows).astype(object)
    status[rng.random(rows) < p_ret] = "returned"
    df = pd.DataFrame({
        "order_id": np.arange(1, rows + 1),
        "customer_id": cust.astype("float"),
        "product_id": pid,
        "quantity": quantity,
        "unit_price": prices[pid - 1],
        "status": status,
        "payment_method": payment,
        "order_ts": ts.strftime("%Y-%m-%d %H:%M:%S"),
    })
    if dirty:
        n = max(1, rows // 200)
        df.loc[rng.choice(rows, n, replace=False), "customer_id"] = np.nan      # orphan orders
        df.loc[rng.choice(rows, n, replace=False), "quantity"] = -1             # negative quantity
        idx = rng.choice(rows, n * 4, replace=False)
        df.loc[idx, "status"] = df.loc[idx, "status"].str.upper() + "  "        # inconsistent categories
        df = pd.concat([df, df.sample(n, random_state=seed)], ignore_index=True)  # duplicate rows
    return df


def click_event(rng: np.random.Generator, i: int, now_ms: int, dirty: bool = True) -> dict:
    """One clickstream event. ~3% arrive late / out of order, ~1% are malformed."""
    ts = now_ms
    r = rng.random()
    if dirty and r < 0.03:
        ts -= int(rng.integers(5_000, 120_000))     # late event
    action = str(rng.choice(ACTIONS))
    ev = {
        "event_id": f"e{now_ms}-{i}",
        "user_id": int(rng.integers(1, 500)),
        "page": str(rng.choice(PAGES)),
        "action": action,
        "device": str(rng.choice(DEVICES)),
        "amount": round(float(rng.lognormal(3, 1)), 2) if action == "purchase" else 0.0,
        "ts": pd.Timestamp(ts, unit="ms").strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
    }
    if dirty and r > 0.99:
        ev["user_id"] = None                        # malformed -> dead letter queue
    return ev


def events(rows: int = 10_000, seed: int = 42, dirty: bool = True, start: str = "2025-06-01", rate: float = 50.0) -> pd.DataFrame:
    rng = np.random.default_rng(seed + 3)
    t0 = int(pd.Timestamp(start).timestamp() * 1000)
    step = 1000.0 / rate
    return pd.DataFrame([click_event(rng, i, int(t0 + i * step), dirty) for i in range(rows)])


DATASETS = {
    "ecommerce.customers": customers,
    "ecommerce.products": products,
    "ecommerce.orders": orders,
    "clickstream.events": events,
}


def generate(dataset: str, **kwargs) -> pd.DataFrame:
    if dataset not in DATASETS:
        raise ValueError(f"Unknown dataset '{dataset}'. Available: {', '.join(DATASETS)}")
    return DATASETS[dataset](**kwargs)


def write_ecommerce(out_dir: str | Path, rows: int = 50_000, seed: int = 42) -> dict[str, str]:
    """Write the demo dataset in three formats on purpose (the 'Variety' V)."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    n_cust = max(200, rows // 25)
    files = {"orders": out / "orders.csv", "customers": out / "customers.json", "products": out / "products.parquet"}
    orders(rows, seed, n_customers=n_cust).to_csv(files["orders"], index=False)
    customers(n_cust, seed).to_json(files["customers"], orient="records", lines=True)
    products(seed=seed).to_parquet(files["products"], index=False)
    return {k: str(v) for k, v in files.items()}
