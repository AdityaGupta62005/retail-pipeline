-- Layered warehouse: raw (as received) -> staging (cleaned) -> marts (analytics-ready)
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

-- RAW layer: no constraints on purpose. Raw data is stored exactly as received,
-- so duplicates / nulls / bad rows are caught by validation later, not rejected here.
CREATE TABLE IF NOT EXISTS raw.stores (
    store_id    TEXT,
    store_name  TEXT,
    area        TEXT,
    region      TEXT,
    monthly_target NUMERIC(12,2)
);

CREATE TABLE IF NOT EXISTS raw.employees (
    employee_id TEXT,
    store_id    TEXT,
    full_name   TEXT,
    role        TEXT
);

CREATE TABLE IF NOT EXISTS raw.products (
    product_id  TEXT,
    brand       TEXT,
    category    TEXT,
    list_price  NUMERIC(12,2)
);

CREATE TABLE IF NOT EXISTS raw.orders (
    order_id     TEXT,
    store_id     TEXT,
    employee_id  TEXT,
    product_id   TEXT,
    order_ts     TIMESTAMP,
    quantity     INT,
    gross_amount NUMERIC(12,2),
    discount_pct NUMERIC(5,2),
    net_amount   NUMERIC(12,2),
    status       TEXT,
    currency     TEXT,
    ingested_at  TIMESTAMP DEFAULT now()
);
