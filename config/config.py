import os
from dotenv import load_dotenv

load_dotenv()


def _get_int(name, default):
    return int(os.getenv(name, default))


def _get_float(name, default):
    return float(os.getenv(name, default))


LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")
KAFKA_TOPIC_PARTITIONS = _get_int("KAFKA_TOPIC_PARTITIONS", "3")
KAFKA_TOPIC_REPLICATION_FACTOR = _get_int("KAFKA_TOPIC_REPLICATION_FACTOR", "1")
KAFKA_PRODUCER_CLIENT_ID = os.getenv("KAFKA_PRODUCER_CLIENT_ID", "order-producer")
KAFKA_CONSUMER_MAX_OFFSETS = _get_int("KAFKA_CONSUMER_MAX_OFFSETS", "1000")

POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")
POSTGRES_DB = os.getenv("POSTGRES_DB", "orders_db")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")

ORDER_PRODUCER_INTERVAL_SECONDS = _get_float("ORDER_PRODUCER_INTERVAL_SECONDS", "2")
SPARK_APP_NAME = os.getenv("SPARK_APP_NAME", "Realtime Order Processing Pipeline")
SPARK_LOG_LEVEL = os.getenv("SPARK_LOG_LEVEL", "WARN").upper()
SPARK_CHECKPOINT_LOCATION = os.getenv(
    "SPARK_CHECKPOINT_LOCATION",
    "/tmp/checkpoints/orders",
)
