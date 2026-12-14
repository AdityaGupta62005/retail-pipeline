"""Streams simulated retail orders into Kafka. Ctrl+C to stop.

  python generator/kafka_producer.py --rate 5
"""
import argparse
import random
import time

from confluent_kafka import Producer

from kafka_utils import DLQ_TOPIC, ORDERS_TOPIC, bootstrap, ensure_topics  # noqa: F401
from retail_data import build_reference_data
from stream_logic import make_stream_messages


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=5.0, help="orders per second")
    ap.add_argument("--max", type=int, default=None, help="stop after this many orders")
    ap.add_argument("--bad-rate", type=float, default=0.01, help="share of orders followed by a malformed message")
    args = ap.parse_args()

    ensure_topics()
    ref = build_reference_data(rng=random.Random(42))  # same reference data as the warehouse
    rng = random.Random()
    producer = Producer({"bootstrap.servers": bootstrap(), "enable.idempotence": True, "acks": "all"})

    def on_delivery(err, msg):
        if err:
            print(f"delivery failed: {err}")

    sent = 0
    try:
        while args.max is None or sent < args.max:
            for key, value in make_stream_messages(ref, rng, args.bad_rate):
                producer.produce(ORDERS_TOPIC, key=key, value=value, callback=on_delivery)
            sent += 1
            producer.poll(0)
            if sent % 50 == 0:
                print(f"sent {sent} orders")
            time.sleep(1.0 / args.rate)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)
        print(f"done, sent {sent} orders")


if __name__ == "__main__":
    main()
