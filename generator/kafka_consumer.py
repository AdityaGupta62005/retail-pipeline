"""Reads orders from Kafka and loads them into raw.orders. Ctrl+C to stop.

  python generator/kafka_consumer.py
"""
from confluent_kafka import Consumer, Producer

from kafka_utils import DLQ_TOPIC, ORDERS_TOPIC, bootstrap, ensure_topics
from stream_logic import run_consumer_loop


def main():
    ensure_topics()
    consumer = Consumer({
        "bootstrap.servers": bootstrap(),
        "group.id": "retail-raw-loader",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,      # we commit manually, after the database write
    })
    producer = Producer({"bootstrap.servers": bootstrap()})
    consumer.subscribe([ORDERS_TOPIC])
    print(f"consuming {ORDERS_TOPIC} (bad messages -> {DLQ_TOPIC}) ... Ctrl+C to stop")
    try:
        stats = run_consumer_loop(consumer, producer, DLQ_TOPIC)
        print(f"stopped: {stats}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
