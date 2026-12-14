"""Daily load + validation logic (pure Python + psycopg2, no Airflow imports,
so it can be tested and reused outside Airflow)."""
import os
import random
from contextlib import contextmanager
from datetime import datetime

import psycopg2
from psycopg2.extras import execute_values

from retail_data import build_reference_data, make_order

ORDER_COLS = [
    "order_id", "store_id", "employee_id", "product_id", "order_ts",
    "quantity", "gross_amount", "discount_pct", "net_amount", "status", "currency",
]

# Validation thresholds (share of the day's rows). Injected dirt is ~1% / 0.5% / 0.5%,
# so these pass normally and fail only if something is badly wrong upstream.
MIN_ROWS = 100
MAX_ZERO_REVENUE_PCT = 3.0
MAX_NULL_EMPLOYEE_PCT = 2.0
MAX_DUPLICATE_PCT = 2.0


@contextmanager
def get_conn():
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        user=os.getenv("POSTGRES_USER", "retail"),
        password=os.getenv("POSTGRES_PASSWORD", "retail"),
        dbname=os.getenv("POSTGRES_DB", "retail_dw"),
    )
    try:
        with conn:  # commit on success, rollback on error
            yield conn
    finally:
        conn.close()


def build_day_rows(ds, ds_nodash, n_orders):
    """Deterministic rows for one logical date (same date -> same data)."""
    rng = random.Random(ds)
    ref = build_reference_data(rng=random.Random(42))  # same reference data as generate_batch.py
    day = datetime.strptime(ds, "%Y-%m-%d")
    rows = []
    for i in range(1, n_orders + 1):
        ts = day.replace(hour=rng.randint(10, 21), minute=rng.randint(0, 59), second=rng.randint(0, 59))
        rec, is_dup = make_order(0, ts, ref, rng)
        rec["order_id"] = f"ORD{ds_nodash}{i:04d}"
        row = tuple(rec[c] for c in ORDER_COLS)
        rows.append(row)
        if is_dup:
            rows.append(row)
    return rows


def load_day(ds, ds_nodash, n_orders):
    """Idempotent: delete that day's rows, then insert them again."""
    rows = build_day_rows(ds, ds_nodash, n_orders)
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM raw.orders WHERE order_id LIKE %s", (f"ORD{ds_nodash}%",))
        execute_values(cur, f"INSERT INTO raw.orders ({', '.join(ORDER_COLS)}) VALUES %s", rows)
    return len(rows)


def compute_checks(total, null_emp, zero_rev, dupes):
    pct = lambda x: round(100.0 * x / total, 3) if total else 0.0
    return [
        ("row_count", total, MIN_ROWS, total >= MIN_ROWS),
        ("zero_revenue_pct", pct(zero_rev), MAX_ZERO_REVENUE_PCT, pct(zero_rev) <= MAX_ZERO_REVENUE_PCT),
        ("null_employee_pct", pct(null_emp), MAX_NULL_EMPLOYEE_PCT, pct(null_emp) <= MAX_NULL_EMPLOYEE_PCT),
        ("duplicate_pct", pct(dupes), MAX_DUPLICATE_PCT, pct(dupes) <= MAX_DUPLICATE_PCT),
    ]


def validate_day(ds, ds_nodash):
    """Run data-quality checks on one day's rows, log them to staging.dq_log,
    and raise if any check fails (which fails the Airflow task)."""
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT count(*),
                   count(*) FILTER (WHERE employee_id IS NULL),
                   count(*) FILTER (WHERE net_amount = 0 AND status = 'COMPLETED'),
                   count(*) - count(DISTINCT order_id)
            FROM raw.orders WHERE order_id LIKE %s
        """, (f"ORD{ds_nodash}%",))
        total, null_emp, zero_rev, dupes = cur.fetchone()
        results = compute_checks(total, null_emp, zero_rev, dupes)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS staging.dq_log (
                run_date DATE, check_name TEXT, value NUMERIC, threshold NUMERIC,
                passed BOOLEAN, checked_at TIMESTAMP DEFAULT now())
        """)
        cur.execute("DELETE FROM staging.dq_log WHERE run_date = %s", (ds,))
        execute_values(
            cur,
            "INSERT INTO staging.dq_log (run_date, check_name, value, threshold, passed) VALUES %s",
            [(ds, name, value, threshold, passed) for name, value, threshold, passed in results],
        )

    failed = [r for r in results if not r[3]]
    for name, value, threshold, passed in results:
        print(f"{'PASS' if passed else 'FAIL'}  {name}: {value} (threshold {threshold})")
    if failed:
        raise ValueError(f"Data quality checks failed for {ds}: {[f[0] for f in failed]}")
    return results
