"""Pure pandas metric functions used by the dashboard (unit-tested, no Streamlit, no DB).

Conventions (same as the SQL views):
* revenue = item price of orders that are not canceled / unavailable (``is_revenue``)
* order-level fields (review score, payment type) repeat on every item of an order, so they
  are averaged over DISTINCT orders, never over items
"""
from __future__ import annotations

from dataclasses import dataclass

import pandas as pd

WEEKDAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
DELIVERY_BUCKETS = [(0, 7, "≤ 7 days"), (7, 14, "8-14 days"), (14, 21, "15-21 days"),
                    (21, 30, "22-30 days"), (30, 10_000, "> 30 days")]


@dataclass(frozen=True)
class Kpis:
    revenue: float
    orders: int
    items: int
    customers: int
    aov: float
    avg_review: float
    late_pct: float


def months_between(all_months: list[str], start: str, end: str) -> list[str]:
    return [m for m in sorted(all_months) if start <= m <= end]


def filter_sales(df: pd.DataFrame, start: str, end: str, regions: list[str] | None = None,
                 categories: list[str] | None = None) -> pd.DataFrame:
    mask = df["year_month"].between(start, end)
    if regions:
        mask &= df["customer_region"].isin(regions)
    if categories:
        mask &= df["category"].isin(categories)
    return df[mask]


def previous_window(all_months: list[str], start: str, end: str) -> tuple[str, str] | None:
    """The equally long window right before [start, end], or None if there is no history."""
    months = sorted(all_months)
    window = months_between(months, start, end)
    if not window:
        return None
    first = months.index(window[0])
    if first < len(window):
        return None
    prev = months[first - len(window):first]
    return prev[0], prev[-1]


def orders_level(df: pd.DataFrame) -> pd.DataFrame:
    return df.drop_duplicates("order_id")


def kpis(df: pd.DataFrame) -> Kpis:
    rev = df[df["is_revenue"]]
    orders = orders_level(rev)
    delivered = orders[orders["is_delivered"]]
    revenue = float(rev["price"].sum())
    n_orders = int(orders["order_id"].nunique())
    return Kpis(
        revenue=revenue,
        orders=n_orders,
        items=int(len(rev)),
        customers=int(rev["customer_unique_id"].nunique()),
        aov=revenue / n_orders if n_orders else 0.0,
        avg_review=float(orders["review_score"].mean()) if len(orders) else float("nan"),
        late_pct=float(100 * delivered["is_late"].astype(float).mean()) if len(delivered) else float("nan"),
    )


def pct_change(current: float, previous: float | None) -> float | None:
    if previous is None or previous == 0 or pd.isna(previous):
        return None
    return 100.0 * (current - previous) / previous


def monthly(df: pd.DataFrame) -> pd.DataFrame:
    rev = df[df["is_revenue"]]
    out = (rev.groupby("year_month")
              .agg(revenue=("price", "sum"), orders=("order_id", "nunique"),
                   customers=("customer_unique_id", "nunique"))
              .reset_index())
    out["aov"] = out["revenue"] / out["orders"]
    return out


def by_state(df: pd.DataFrame, states: pd.DataFrame) -> pd.DataFrame:
    rev = df[df["is_revenue"]]
    agg = (rev.groupby("customer_state")
              .agg(revenue=("price", "sum"), orders=("order_id", "nunique"),
                   customers=("customer_unique_id", "nunique"))
              .reset_index().rename(columns={"customer_state": "state_code"}))
    out = states.merge(agg, on="state_code", how="left").fillna({"revenue": 0, "orders": 0, "customers": 0})
    out["revenue_per_1000"] = out["revenue"] * 1000 / out["population"]
    return out.sort_values("revenue", ascending=False).reset_index(drop=True)


def by_category(df: pd.DataFrame, top: int = 15) -> pd.DataFrame:
    rev = df[df["is_revenue"]]
    items = rev.groupby("category").agg(revenue=("price", "sum"), items=("price", "size"),
                                        avg_price=("price", "mean"))
    orders = orders_level(rev)
    per_order = orders.groupby("category").agg(orders=("order_id", "nunique"),
                                               avg_review=("review_score", "mean"))
    delivered = orders[orders["is_delivered"]]
    late = delivered.groupby("category")["is_late"].apply(lambda s: 100 * s.astype(float).mean()).rename("late_pct")
    out = items.join(per_order).join(late).reset_index()
    return out.sort_values("revenue", ascending=False).head(top).reset_index(drop=True)


def top_sellers(df: pd.DataFrame, top: int = 10) -> pd.DataFrame:
    rev = df[df["is_revenue"]]
    out = (rev.groupby(["seller_id", "seller_state"])
              .agg(revenue=("price", "sum"), orders=("order_id", "nunique"))
              .reset_index().sort_values("revenue", ascending=False).head(top))
    out["seller"] = out["seller_id"].str[:8] + "… (" + out["seller_state"] + ")"
    return out.reset_index(drop=True)


def delivery_vs_review(df: pd.DataFrame) -> pd.DataFrame:
    """Average review score of delivered orders by delivery time - the satisfaction cliff."""
    orders = orders_level(df[df["is_delivered"] & df["delivery_days"].notna()])
    rows = []
    for low, high, label in DELIVERY_BUCKETS:
        sel = orders[(orders["delivery_days"] > low if low else orders["delivery_days"] >= 0)
                     & (orders["delivery_days"] <= high)]
        rows.append({"bucket": label, "orders": len(sel), "avg_review": sel["review_score"].mean()})
    return pd.DataFrame(rows)


def late_vs_on_time(df: pd.DataFrame) -> pd.DataFrame:
    orders = orders_level(df[df["is_delivered"] & df["is_late"].notna()])
    out = (orders.assign(delivery=orders["is_late"].map({True: "Late", False: "On time"}))
                 .groupby("delivery").agg(orders=("order_id", "size"), avg_review=("review_score", "mean"))
                 .reindex(["On time", "Late"]).reset_index())
    return out


def payment_mix(df: pd.DataFrame) -> pd.DataFrame:
    orders = orders_level(df[df["is_revenue"]])
    out = orders.groupby("payment_type").agg(orders=("order_id", "size"),
                                             avg_installments=("payment_installments", "mean")).reset_index()
    out["share_pct"] = 100 * out["orders"] / out["orders"].sum()
    return out.sort_values("orders", ascending=False).reset_index(drop=True)


def weekday_pattern(df: pd.DataFrame) -> pd.DataFrame:
    orders = orders_level(df[df["is_revenue"]])
    out = orders.groupby("day_name").agg(orders=("order_id", "size")).reindex(WEEKDAYS).fillna(0)
    return out.reset_index().rename(columns={"index": "day_name"})


def repeat_rate(df: pd.DataFrame) -> float:
    orders = orders_level(df[df["is_revenue"]])
    per_customer = orders.groupby("customer_unique_id")["order_id"].nunique()
    return float(100 * (per_customer > 1).mean()) if len(per_customer) else float("nan")
