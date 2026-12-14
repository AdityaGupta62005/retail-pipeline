"""Load the CSVs from ./data into the raw schema (truncate + reload, so it is safe to re-run)."""
import os
from pathlib import Path

import psycopg2

TABLES = ["stores", "employees", "products", "orders"]
DATA_DIR = Path(os.getenv("DATA_DIR", "data"))


def connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        user=os.getenv("POSTGRES_USER", "retail"),
        password=os.getenv("POSTGRES_PASSWORD", "retail"),
        dbname=os.getenv("POSTGRES_DB", "retail_dw"),
    )


def main():
    with connect() as conn, conn.cursor() as cur:
        for t in TABLES:
            path = DATA_DIR / f"{t}.csv"
            with open(path) as f:
                cols = f.readline().strip()   # header -> explicit column list
                f.seek(0)
                cur.execute(f"TRUNCATE raw.{t}")
                cur.copy_expert(f"COPY raw.{t} ({cols}) FROM STDIN WITH CSV HEADER", f)
            cur.execute(f"SELECT count(*) FROM raw.{t}")
            print(f"raw.{t}: {cur.fetchone()[0]} rows")


if __name__ == "__main__":
    main()
