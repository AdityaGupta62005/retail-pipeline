"""Streaming logic with no Kafka imports, so it can be unit-tested with fake clients.

Delivery model: AT-LEAST-ONCE. The consumer commits offsets only after rows are written to Postgres.
If it crashes between the insert and the commit, those messages are delivered again and land in
raw.orders twice; dbt's stg_orders removes such duplicates by order_id.
"""
import json
import logging
import time
import uuid
from datetime import datetime

from psycopg2.extras import execute_values

from daily_load import ORDER_COLS, get_conn
from retail_data import make_order

log = logging.getLogger("stream")
VALID_STATUS = {"COMPLETED", "RETURNED"}


# ---------- producer side ----------
def make_stream_messages(ref, rng, bad_rate=0.01):
    """Messages for ONE new order: normally one; two when a duplicate delivery is simulated;
    plus an occasional malformed message so the dead-letter path gets exercised."""
    rec, is_dup = make_order(0, datetime.now(), ref, rng)
    rec["order_id"] = f"STR{uuid.uuid4().hex[:12]}"
    payload = json.dumps(rec).encode()
    msgs = [(rec["store_id"], payload)]
    if is_dup:
        msgs.append((rec["store_id"], payload))
    if rng.random() < bad_rate:
        broken = [
            b"{not valid json",
            json.dumps({**rec, "order_id": "STRBAD", "store_id": None}).encode(),
            json.dumps({**rec, "order_id": "STRBAD2", "net_amount": "abc"}).encode(),
        ]
        msgs.append((None, rng.choice(broken)))
    return msgs


# ---------- consumer side ----------
def parse_message(value):
    """bytes -> (row tuple in ORDER_COLS order, None) or (None, error_reason)."""
    try:
        d = json.loads(value)
    except (ValueError, TypeError):
        return None, "invalid_json"
    if not isinstance(d, dict):
        return None, "not_an_object"
    for key in ("order_id", "store_id", "product_id", "order_ts", "status"):
        if not d.get(key):
            return None, f"missing_{key}"
    if d["status"] not in VALID_STATUS:
        return None, "invalid_status"
    try:
        row = (
            str(d["order_id"]), str(d["store_id"]), d.get("employee_id"), str(d["product_id"]),
            datetime.strptime(d["order_ts"], "%Y-%m-%d %H:%M:%S"),
            int(d["quantity"]), float(d["gross_amount"]), float(d["discount_pct"]),
            float(d["net_amount"]), d["status"], d.get("currency") or "SGD",
        )
    except (KeyError, ValueError, TypeError):
        return None, "invalid_field_type"
    return row, None


def insert_orders(rows):
    with get_conn() as conn, conn.cursor() as cur:
        execute_values(cur, f"INSERT INTO raw.orders ({', '.join(ORDER_COLS)}) VALUES %s", rows)


def run_consumer_loop(consumer, producer, dlq_topic, batch_size=200, max_wait=5.0,
                      insert_fn=insert_orders, max_idle_polls=None):
    """Poll -> validate -> batch insert -> commit. Bad messages go to the dead-letter topic.

    max_idle_polls: stop after this many consecutive empty polls (used by tests; None = run forever).
    """
    buffer, stats = [], {"consumed": 0, "inserted": 0, "dead_lettered": 0, "batches": 0}
    last_flush, idle = time.time(), 0

    def flush():
        nonlocal last_flush
        if buffer:
            insert_fn(buffer)           # 1) write to the warehouse
            stats["inserted"] += len(buffer)
            stats["batches"] += 1
            buffer.clear()
        producer.flush()                # make sure dead letters are delivered
        consumer.commit(asynchronous=False)   # 2) only then commit offsets
        last_flush = time.time()

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                idle += 1
                if max_idle_polls is not None and idle >= max_idle_polls:
                    break
            elif msg.error():
                log.warning("consumer error: %s", msg.error())
            else:
                idle = 0
                stats["consumed"] += 1
                row, err = parse_message(msg.value())
                if row:
                    buffer.append(row)
                else:
                    producer.produce(dlq_topic, value=msg.value(), headers=[("error", err.encode())])
                    producer.poll(0)
                    stats["dead_lettered"] += 1
            if buffer and (len(buffer) >= batch_size or time.time() - last_flush >= max_wait):
                flush()
                print(f"[consumer] {stats}")
    except KeyboardInterrupt:
        pass
    flush()  # final flush on shutdown
    return stats
