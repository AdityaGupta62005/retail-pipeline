"""Shared Kafka settings."""
import os

ORDERS_TOPIC = "retail.orders"
DLQ_TOPIC = "retail.orders.dlq"


def bootstrap():
    # From your machine Kafka is reachable at localhost:9092 (the EXTERNAL listener in docker-compose).
    return os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")


def ensure_topics():
    """Create the orders topic (3 partitions) and the dead-letter topic if they do not exist."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap()})
    futures = admin.create_topics([
        NewTopic(ORDERS_TOPIC, num_partitions=3, replication_factor=1),
        NewTopic(DLQ_TOPIC, num_partitions=1, replication_factor=1),
    ])
    for topic, fut in futures.items():
        try:
            fut.result()
            print(f"created topic {topic}")
        except Exception as exc:  # already exists is fine
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise
