"""E-commerce analytics dashboard (Streamlit + Plotly) on the SQL Server warehouse.

Run:  streamlit run dashboard/app.py      (or: docker compose up -d dashboard -> http://localhost:8501)
Reads WAREHOUSE_DB_URL; only SELECTs from the dw.vw_* / etl.* views.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dashboard import data  # noqa: E402
from dashboard import metrics as m  # noqa: E402

# ---------------------------------------------------------------- palette (validated reference palette)
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
SEQ_BLUE = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
GOOD, CRITICAL = "#0aac23", "#dc3c3d"
TEXT_2, GRID = "#666666", "#ececec"
DEFAULT_START, DEFAULT_END = "2017-01", "2018-08"   # Olist's first / last months are partial

st.set_page_config(page_title="E-Commerce Analytics", page_icon="📊", layout="wide")


# ---------------------------------------------------------------- helpers
def brl(x: float, prefix: str = "R$ ") -> str:
    if pd.isna(x):
        return "–"
    for div, suffix in ((1e6, "M"), (1e3, "k")):
        if abs(x) >= div:
            return f"{prefix}{x / div:,.2f}{suffix}"
    return f"{prefix}{x:,.2f}"


def style(fig: go.Figure, height: int = 340, legend: bool = False) -> go.Figure:
    fig.update_layout(
        template="plotly_white", height=height, margin=dict(l=8, r=8, t=36, b=8),
        font=dict(family="Inter, Segoe UI, sans-serif", size=13), title_font=dict(size=15),
        showlegend=legend, barcornerradius=4, bargap=0.25, hoverlabel=dict(bgcolor="white"),
        legend=dict(orientation="h", yanchor="top", y=-0.12, xanchor="left", x=0, title=None),
    )
    fig.update_xaxes(showgrid=False, title=None, color=TEXT_2)
    fig.update_yaxes(gridcolor=GRID, zeroline=False, title=None, color=TEXT_2)
    return fig


def delta(cur: float, prev: float | None, suffix: str = "%") -> str | None:
    change = m.pct_change(cur, prev)
    return None if change is None else f"{change:+.1f}{suffix}"


# ---------------------------------------------------------------- cached data
@st.cache_data(ttl=600, show_spinner="Loading sales from SQL Server…")
def sales() -> pd.DataFrame:
    return data.load_sales()


@st.cache_data(ttl=600, show_spinner=False)
def warehouse_extras() -> dict[str, pd.DataFrame]:
    return {"states": data.load_states(), "benchmark": data.load_rating_benchmark(),
            "amazon_top": data.load_amazon_top(), "amazon_year": data.load_amazon_by_year(),
            "runs": data.load_runs(), "dq": data.load_latest_dq(), "rejects": data.load_rejects()}


try:
    df_all = sales()
    extra = warehouse_extras()
except Exception as exc:  # noqa: BLE001 - show a helpful message instead of a stack trace
    st.error("Cannot read the warehouse. Is SQL Server running and has the pipeline loaded data?")
    st.code("docker compose up -d warehouse-db\n"
            "docker compose exec airflow-scheduler airflow dags trigger ecommerce_etl_pipeline")
    st.caption(f"{type(exc).__name__}: {exc}")
    st.stop()

if df_all.empty:
    st.warning("The warehouse is empty - trigger the `ecommerce_etl_pipeline` DAG first.")
    st.stop()

all_months = sorted(df_all["year_month"].unique())

# ---------------------------------------------------------------- sidebar filters
with st.sidebar:
    st.header("Filters")
    start_default = DEFAULT_START if DEFAULT_START in all_months else all_months[0]
    end_default = DEFAULT_END if DEFAULT_END in all_months else all_months[-1]
    start, end = st.select_slider("Order month", options=all_months, value=(start_default, end_default))
    regions = st.multiselect("Customer region", sorted(df_all["customer_region"].dropna().unique()),
                             placeholder="All regions")
    categories = st.multiselect("Product category", sorted(df_all["category"].dropna().unique()),
                                placeholder="All categories")
    st.caption("Sep 2016 – Dec 2016 and Sep/Oct 2018 hold only a handful of orders, "
               "so the default range is Jan 2017 – Aug 2018.")
    if st.button("Reload data", width="stretch"):
        st.cache_data.clear()
        st.rerun()

    runs = extra["runs"]
    ok = runs[runs["status"] == "success"]
    if not ok.empty:
        st.divider()
        st.caption(f"Last successful load: **{pd.to_datetime(ok['finished_at']).max():%Y-%m-%d %H:%M} UTC**  \n"
                   f"Data up to **{df_all['order_date'].max():%Y-%m-%d}**")

df = m.filter_sales(df_all, start, end, regions, categories)
prev_range = m.previous_window(all_months, start, end)
df_prev = m.filter_sales(df_all, *prev_range, regions, categories) if prev_range else None

# ---------------------------------------------------------------- header
st.title("E-Commerce Analytics")
st.caption("Real Olist marketplace orders (Brazil) · Amazon Reviews 2023 benchmark · "
           "state data scraped from Wikipedia · served from the SQL Server star schema")

if df.empty:
    st.info("No orders match the filters.")
    st.stop()

tabs = st.tabs(["Overview", "Geography", "Products & sellers", "Delivery & satisfaction",
                "Amazon benchmark", "Pipeline health"])

# ================================================================ Overview
with tabs[0]:
    k = m.kpis(df)
    kp = m.kpis(df_prev) if df_prev is not None and not df_prev.empty else None
    cols = st.columns(6)
    cols[0].metric("Revenue (R$)", brl(k.revenue, ""), delta(k.revenue, kp and kp.revenue))
    cols[1].metric("Orders", f"{k.orders:,}", delta(k.orders, kp and kp.orders))
    cols[2].metric("Customers", f"{k.customers:,}", delta(k.customers, kp and kp.customers))
    cols[3].metric("Avg order value (R$)", brl(k.aov, ""), delta(k.aov, kp and kp.aov))
    cols[4].metric("Avg review", f"{k.avg_review:.2f} ★",
                   None if kp is None else f"{k.avg_review - kp.avg_review:+.2f}")
    cols[5].metric("Late deliveries", f"{k.late_pct:.1f}%",
                   None if kp is None else f"{k.late_pct - kp.late_pct:+.1f} pp", delta_color="inverse")
    if prev_range:
        st.caption(f"Changes compare {start} – {end} with the previous period of equal length "
                   f"({prev_range[0]} – {prev_range[1]}).")

    mon = m.monthly(df)
    c1, c2 = st.columns(2)
    fig = px.area(mon, x="year_month", y="revenue", title="Revenue per month",
                  color_discrete_sequence=[BLUE], markers=True)
    fig.update_traces(line_width=2, marker_size=8, fillcolor="rgba(37,125,224,0.12)",
                      hovertemplate="%{x}<br>Revenue: R$ %{y:,.0f}<extra></extra>")
    c1.plotly_chart(style(fig), width="stretch")
    fig = px.bar(mon, x="year_month", y="orders", title="Orders per month", color_discrete_sequence=[BLUE])
    fig.update_traces(hovertemplate="%{x}<br>Orders: %{y:,}<extra></extra>")
    c2.plotly_chart(style(fig), width="stretch")

    c1, c2, c3 = st.columns([1.2, 1.2, 0.8])
    pay = m.payment_mix(df)
    fig = px.bar(pay, x="orders", y="payment_type", orientation="h", title="Payment method (orders)",
                 color_discrete_sequence=[BLUE], text=pay["share_pct"].map("{:.1f}%".format),
                 custom_data=["avg_installments"])
    fig.update_traces(textposition="outside", cliponaxis=False,
                      hovertemplate="%{y}<br>Orders: %{x:,}<br>Avg installments: %{customdata[0]:.1f}<extra></extra>")
    fig.update_yaxes(categoryorder="total ascending")
    fig.update_xaxes(range=[0, pay["orders"].max() * 1.25])
    c1.plotly_chart(style(fig, 300), width="stretch")
    wd = m.weekday_pattern(df)
    fig = px.bar(wd, x="day_name", y="orders", title="Orders by weekday", color_discrete_sequence=[BLUE])
    fig.update_traces(hovertemplate="%{x}<br>Orders: %{y:,}<extra></extra>")
    c2.plotly_chart(style(fig, 300), width="stretch")
    with c3:
        st.markdown("#### Customers")
        st.metric("Repeat customers", f"{m.repeat_rate(df):.1f}%",
                  help="Share of customers with more than one order in the period")
        st.metric("Items per order", f"{k.items / k.orders:.2f}" if k.orders else "–")

# ================================================================ Geography
with tabs[1]:
    geo = m.by_state(df, extra["states"])
    c1, c2 = st.columns([1.1, 0.9])
    fig = px.scatter_geo(
        geo, lat="lat", lon="lon", size="revenue", color="revenue_per_1000", size_max=45,
        color_continuous_scale=SEQ_BLUE[1:], hover_name="state_name",
        custom_data=["state_code", "revenue", "orders", "revenue_per_1000", "population", "hdi"],
        title="Revenue by customer state")
    fig.update_traces(marker=dict(line=dict(width=1, color="white")),
                      hovertemplate=("<b>%{hovertext}</b> (%{customdata[0]})<br>Revenue: R$ %{customdata[1]:,.0f}"
                                     "<br>Orders: %{customdata[2]:,}<br>Per 1,000 inhabitants: R$ %{customdata[3]:,.1f}"
                                     "<br>Population: %{customdata[4]:,}<br>HDI: %{customdata[5]}<extra></extra>"))
    fig.update_geos(scope="south america", center=dict(lat=-14, lon=-52), projection_scale=1.9,
                    showcountries=True, countrycolor="#d0d0d0", showland=True, landcolor="#f6f6f6",
                    showocean=False, lakecolor="white", showframe=False)
    fig.update_layout(coloraxis_colorbar=dict(title="R$ / 1k", thickness=12))
    c1.plotly_chart(style(fig, 560), width="stretch")
    c1.caption("Bubble size = revenue, colour = revenue per 1,000 inhabitants (population scraped from Wikipedia).")
    top = geo.sort_values("revenue_per_1000", ascending=True).tail(15)
    fig = px.bar(top, x="revenue_per_1000", y="state_code", orientation="h",
                 title="Revenue per 1,000 inhabitants (top 15)", color_discrete_sequence=[BLUE],
                 custom_data=["state_name", "revenue"])
    fig.update_traces(hovertemplate="%{customdata[0]}<br>R$ %{x:,.1f} per 1,000 people"
                                    "<br>Total: R$ %{customdata[1]:,.0f}<extra></extra>")
    c2.plotly_chart(style(fig, 560), width="stretch")
    reg = geo.groupby("region", as_index=False)[["revenue", "orders", "customers", "population"]].sum()
    reg["revenue_per_1000"] = reg["revenue"] * 1000 / reg["population"]
    st.dataframe(reg.sort_values("revenue", ascending=False), hide_index=True, width="stretch",
                 column_config={"revenue": st.column_config.NumberColumn("Revenue (R$)", format="%.0f"),
                                "revenue_per_1000": st.column_config.NumberColumn("R$ per 1k people", format="%.1f"),
                                                "population": st.column_config.NumberColumn("Population", format="%d"),
                                "region": "Region", "orders": "Orders", "customers": "Customers"})

# ================================================================ Products & sellers
with tabs[2]:
    cat = m.by_category(df, top=15)
    c1, c2 = st.columns(2)
    fig = px.bar(cat.sort_values("revenue"), x="revenue", y="category", orientation="h",
                 title="Top 15 categories by revenue", color_discrete_sequence=[BLUE],
                 custom_data=["orders", "avg_price"])
    fig.update_traces(hovertemplate="%{y}<br>Revenue: R$ %{x:,.0f}<br>Orders: %{customdata[0]:,}"
                                    "<br>Avg item price: R$ %{customdata[1]:,.2f}<extra></extra>")
    c1.plotly_chart(style(fig, 520), width="stretch")
    fig = px.scatter(cat, x="late_pct", y="avg_review", size="revenue", text="category", size_max=40,
                     title="Late deliveries vs. review score (top 15 categories)",
                     color_discrete_sequence=[BLUE], custom_data=["revenue"])
    fig.update_traces(textposition="top center", textfont_size=11, marker=dict(line=dict(width=2, color="white")),
                      hovertemplate="%{text}<br>Late: %{x:.1f}%<br>Avg review: %{y:.2f}"
                                    "<br>Revenue: R$ %{customdata[0]:,.0f}<extra></extra>")
    fig.update_xaxes(title="late deliveries (%)", ticksuffix="%")
    fig.update_yaxes(title="avg review score")
    c2.plotly_chart(style(fig, 520), width="stretch")
    sellers = m.top_sellers(df, 10)
    fig = px.bar(sellers.sort_values("revenue"), x="revenue", y="seller", orientation="h",
                 title="Top 10 sellers by revenue", color_discrete_sequence=[BLUE], custom_data=["orders"])
    fig.update_traces(hovertemplate="%{y}<br>Revenue: R$ %{x:,.0f}<br>Orders: %{customdata[0]:,}<extra></extra>")
    st.plotly_chart(style(fig, 380), width="stretch")

# ================================================================ Delivery & satisfaction
with tabs[3]:
    lvo = m.late_vs_on_time(df)
    delivered = m.orders_level(df[df["is_delivered"]])
    cols = st.columns(4)
    cols[0].metric("Delivered orders", f"{len(delivered):,}")
    cols[1].metric("Avg delivery time", f"{delivered['delivery_days'].mean():.1f} days")
    for i, row in enumerate(lvo.itertuples(), start=2):
        cols[i].metric(f"Avg review – {row.delivery.lower()}",
                       "–" if pd.isna(row.avg_review) else f"{row.avg_review:.2f} ★",
                       help=f"{row.orders:,} delivered orders")
    c1, c2 = st.columns(2)
    buckets = m.delivery_vs_review(df)
    fig = px.bar(buckets, x="bucket", y="avg_review", title="Review score by delivery time",
                 text=buckets["avg_review"].map("{:.2f}".format), color_discrete_sequence=[BLUE],
                 custom_data=["orders"])
    fig.update_traces(textposition="outside", cliponaxis=False,
                      hovertemplate="%{x}<br>Avg review: %{y:.2f}<br>Orders: %{customdata[0]:,}<extra></extra>")
    fig.update_yaxes(range=[0, 5.3])
    c1.plotly_chart(style(fig), width="stretch")
    state_del = (delivered.groupby("customer_state")
                 .agg(days=("delivery_days", "mean"), orders=("order_id", "size")).reset_index()
                 .query("orders >= 50").sort_values("days"))
    fig = px.bar(state_del, x="customer_state", y="days", title="Average delivery days by customer state",
                 color_discrete_sequence=[BLUE], custom_data=["orders"])
    fig.update_traces(hovertemplate="%{x}<br>%{y:.1f} days<br>Orders: %{customdata[0]:,}<extra></extra>")
    c2.plotly_chart(style(fig), width="stretch")
    st.caption("Orders that take more than 3 weeks get far worse reviews, and the far-away North and "
               "Northeast states wait longest. Shorter delivery to those states is the clearest lever "
               "on customer satisfaction.")

# ================================================================ Amazon benchmark
with tabs[4]:
    bench = extra["benchmark"]
    long = bench.melt(id_vars="stars", var_name="source", value_name="pct")
    long["source"] = long["source"].map({"olist_beauty_pct": "Olist – health & beauty",
                                         "amazon_beauty_pct": "Amazon – All Beauty"})
    long["stars"] = long["stars"].astype(int).astype(str) + " ★"
    c1, c2 = st.columns([1.2, 0.8])
    fig = px.bar(long, x="stars", y="pct", color="source", barmode="group",
                 title="Star-rating distribution: Olist vs. Amazon (beauty products)",
                 color_discrete_sequence=[BLUE, ORANGE])
    fig.update_traces(hovertemplate="%{fullData.name}<br>%{x}: %{y:.1f}%<extra></extra>",
                      marker_line=dict(width=2, color="white"))
    fig.update_yaxes(ticksuffix="%")
    c1.plotly_chart(style(fig, 380, legend=True), width="stretch")
    ay = extra["amazon_year"]
    fig = px.bar(ay, x="year", y="reviews", title="Amazon reviews loaded per year",
                 color_discrete_sequence=[BLUE], custom_data=["avg_rating", "verified_pct"])
    fig.update_traces(hovertemplate="%{x}<br>Reviews: %{y:,}<br>Avg rating: %{customdata[0]:.2f}"
                                    "<br>Verified: %{customdata[1]:.1f}%<extra></extra>")
    c2.plotly_chart(style(fig, 380), width="stretch")
    st.caption("Ratings are always global (the date and region filters apply to Olist only). "
               "Both marketplaces show the same J-shaped distribution, mostly 5 stars plus a smaller "
               "peak at 1 star.")
    st.markdown("##### Best-rated Amazon beauty products (≥ 50 ratings)")
    st.dataframe(extra["amazon_top"], hide_index=True, width="stretch",
                 column_config={"title": st.column_config.TextColumn("Title", width="large"),
                                "price_usd": st.column_config.NumberColumn("Price (USD)", format="$%.2f"),
                                "average_rating": st.column_config.NumberColumn("Rating", format="%.1f ★"),
                                "rating_number": st.column_config.NumberColumn("# ratings", format="%d")})

# ================================================================ Pipeline health
with tabs[5]:
    runs = extra["runs"].copy()
    dq = extra["dq"].copy()
    cols = st.columns(4)
    cols[0].metric("Pipeline runs", len(runs))
    cols[1].metric("Successful", f"{(runs['status'] == 'success').mean() * 100:.0f}%" if len(runs) else "–")
    cols[2].metric("Quality checks passed (last run)", f"{int(dq['passed'].sum())}/{len(dq)}" if len(dq) else "–")
    cols[3].metric("Rejected rows (all runs)", f"{int(runs['rejected_rows'].sum()):,}")
    runs["status"] = runs["status"].map({"success": "✅ success", "failed": "❌ failed",
                                         "running": "⏳ running"}).fillna(runs["status"])
    st.markdown("##### Runs")
    st.dataframe(runs.sort_values("started_at", ascending=False), hide_index=True, width="stretch")
    c1, c2 = st.columns([1.3, 0.7])
    dq["result"] = dq["passed"].astype(bool).map({True: "✅ pass", False: "❌ fail"})
    c1.markdown("##### Data-quality checks of the latest run")
    c1.dataframe(dq[["result", "check_name", "severity", "observed_value", "details"]], hide_index=True,
                 width="stretch", height=600)
    c2.markdown("##### Quarantined rows by rule")
    c2.dataframe(extra["rejects"], hide_index=True, width="stretch")
