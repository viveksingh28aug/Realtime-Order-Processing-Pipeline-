import os
import sys
import json
import random
import time
import uuid
import logging
import signal

PROJECT_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..")
)

if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from faker import Faker
from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from config.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_PRODUCER_CLIENT_ID,
    KAFKA_TOPIC,
    KAFKA_TOPIC_PARTITIONS,
    KAFKA_TOPIC_REPLICATION_FACTOR,
    LOG_LEVEL,
    ORDER_PRODUCER_INTERVAL_SECONDS,
)

fake = Faker()
running = True

logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "client.id": KAFKA_PRODUCER_CLIENT_ID,
    "acks": "all",
    "retries": 5,
    "linger.ms": 100,
    "enable.idempotence": True,
})


def stop(_signum, _frame):
    global running
    running = False


signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)


def delivery_report(err, msg):
    if err:
        logging.error(f"Delivery failed: {err}")
    else:
        logging.info(
            f"Order Sent | "
            f"Topic={msg.topic()} | "
            f"Partition={msg.partition()} | "
            f"Offset={msg.offset()} | "
            f"Order ID={msg.key().decode()}"
        )


def build_order():
    return {
        "order_id": str(uuid.uuid4()),
        "customer_id": random.randint(1000, 9999),
        "product_id": random.randint(100, 999),
        "quantity": random.randint(1, 5),
        "price": round(random.uniform(100, 5000), 2),
        "order_timestamp": fake.iso8601()
    }


def ensure_topic_exists():
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    topic = NewTopic(
        KAFKA_TOPIC,
        num_partitions=KAFKA_TOPIC_PARTITIONS,
        replication_factor=KAFKA_TOPIC_REPLICATION_FACTOR,
    )

    futures = admin.create_topics([topic])
    try:
        futures[KAFKA_TOPIC].result()
        logging.info("Created Kafka topic: %s", KAFKA_TOPIC)
    except KafkaException as exc:
        error = exc.args[0]
        if error.code() == KafkaError.TOPIC_ALREADY_EXISTS:
            logging.info("Kafka topic already exists: %s", KAFKA_TOPIC)
            return
        raise


def main():
    logging.info(
        "Starting order producer | bootstrap=%s | topic=%s",
        KAFKA_BOOTSTRAP_SERVERS,
        KAFKA_TOPIC,
    )
    ensure_topic_exists()

    try:
        while running:
            order = build_order()

            producer.produce(
                topic=KAFKA_TOPIC,
                key=order["order_id"],
                value=json.dumps(order),
                callback=delivery_report
            )

            producer.poll(0)
            time.sleep(ORDER_PRODUCER_INTERVAL_SECONDS)
    finally:
        logging.info("Flushing producer before shutdown")
        producer.flush(10)


if __name__ == "__main__":
    main()
