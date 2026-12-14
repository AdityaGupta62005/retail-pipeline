"""Live view of orders streaming through Kafka into Postgres.

  streamlit run dashboard/live_orders.py

Reads raw.orders directly (not the dbt marts), so rows appear as soon as the consumer writes them.
Only streamed orders (order_id starting with STR) are shown as "live".
"""
import os

import pandas as pd
import psycopg2
import streamlit as st

STREAM_PREFIX = "STR%"

RECENT_SQL = """
SELECT r.order_id, r.store_id, s.store_name, s.region, r.employee_id, r.product_id,
       r.order_ts, r.net_amount, r.status, r.ingested_at
FROM (
    SELECT DISTINCT ON (order_id) *
    FROM raw.orders
    WHERE order_id LIKE %s
      AND ingested_at >= localtimestamp - make_interval(mins => %s)
    ORDER BY order_id, ingested_at
) r
LEFT JOIN raw.stores s ON s.store_id = r.store_id
ORDER BY r.ingested_at DESC
LIMIT 5000
"""

DUPES_SQL = """
SELECT count(*) - count(DISTINCT order_id)
FROM raw.orders
WHERE order_id LIKE %s
  AND ingested_at >= localtimestamp - make_interval(mins => %s)
"""

LAST_SEEN_SQL = """
SELECT extract(epoch FROM (localtimestamp - max(ingested_at)))
FROM raw.orders WHERE order_id LIKE %s
"""


def run_query(sql, params):
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        user=os.getenv("POSTGRES_USER", "retail"),
        password=os.getenv("POSTGRES_PASSWORD", "retail"),
        dbname=os.getenv("POSTGRES_DB", "retail_dw"),
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            cols = [d[0] for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()


def flag(row):
    if row["status"] == "COMPLETED" and row["net_amount"] == 0:
        return "ZERO_REVENUE"
    if row["status"] == "RETURNED":
        return "RETURN"
    if pd.isna(row["employee_id"]):
        return "NO_EMPLOYEE"
    return ""


st.set_page_config(page_title="Live retail orders", layout="wide")
st.title("Live retail orders")
st.caption("Orders streamed through Kafka into PostgreSQL (raw.orders), refreshed automatically.")

with st.sidebar:
    refresh = st.slider("Refresh every (seconds)", 2, 30, 5)
    window = st.slider("Time window (minutes)", 1, 60, 15)
    st.markdown(
        "**Flags**\n\n"
        "- `ZERO_REVENUE`: completed order with no revenue (kept out of the marts)\n"
        "- `RETURN`: returned order (negative amount)\n"
        "- `NO_EMPLOYEE`: missing employee ID (mapped to UNASSIGNED in dbt)"
    )


@st.fragment(run_every=refresh)
def live_view(window_minutes):
    last_seen = run_query(LAST_SEEN_SQL, (STREAM_PREFIX,)).iloc[0, 0]
    if last_seen is None or pd.isna(last_seen):
        st.info("No streamed orders yet. Start the Kafka producer and consumer, then this page fills in.")
        return

    df = run_query(RECENT_SQL, (STREAM_PREFIX, window_minutes))
    dupes = int(run_query(DUPES_SQL, (STREAM_PREFIX, window_minutes)).iloc[0, 0])
    last_seen = float(last_seen)

    if last_seen < 30:
        st.success(f"Receiving orders (last one {last_seen:.0f}s ago)")
    else:
        st.warning(f"No new orders for {last_seen:.0f}s. Is the producer or consumer running?")

    if df.empty:
        st.info(f"No orders in the last {window_minutes} minutes. Try a longer window.")
        return

    df["net_amount"] = df["net_amount"].astype(float)
    df["flag"] = df.apply(flag, axis=1)
    valid = df[df["flag"] != "ZERO_REVENUE"]
    completed = valid[valid["status"] == "COMPLETED"]

    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric("Orders", f"{len(df):,}")
    c2.metric("Net sales (SGD)", f"{valid['net_amount'].sum():,.0f}")
    c3.metric("Avg bill (SGD)", f"{completed['net_amount'].mean():,.0f}" if len(completed) else "-")
    c4.metric("Returns", f"{(df['flag'] == 'RETURN').sum():,}")
    c5.metric("Zero-revenue flagged", f"{(df['flag'] == 'ZERO_REVENUE').sum():,}")
    c6.metric("Duplicate deliveries", f"{dupes:,}")

    left, right = st.columns(2)
    with left:
        st.subheader("Orders per minute")
        per_min = df.set_index(pd.to_datetime(df["ingested_at"])).resample("1min").size()
        st.bar_chart(per_min)
    with right:
        st.subheader("Net sales by region")
        by_region = valid.groupby(valid["region"].fillna("Unknown"))["net_amount"].sum()
        st.bar_chart(by_region)

    st.subheader("Latest orders")
    latest = df.head(20)[["ingested_at", "order_id", "store_name", "region", "employee_id",
                          "status", "net_amount", "flag"]]
    st.dataframe(latest, hide_index=True)


live_view(window)
