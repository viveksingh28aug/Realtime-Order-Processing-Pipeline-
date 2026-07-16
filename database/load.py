import json

import psycopg2
from psycopg2.extras import Json, execute_values
from pyspark.sql.functions import col, current_timestamp, lit, struct, to_json

from config.config import (
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_PORT,
    POSTGRES_USER,
)

# ---------------------------------------------------
# PostgreSQL Configuration
# ---------------------------------------------------

JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"

CONNECTION_PROPERTIES = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver"
}


def _connect():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def _write_partition(rows, insert_sql):
    values = list(rows)
    if not values:
        return

    with _connect() as connection:
        with connection.cursor() as cursor:
            execute_values(cursor, insert_sql, values)

# ---------------------------------------------------
# Load Valid Orders
# ---------------------------------------------------

def load_raw_orders(df):

    raw_df = (
        df.select(
            "order_id",
            "customer_id",
            "product_id",
            "quantity",
            "price",
            "order_timestamp"
        )
    )

    insert_sql = """
        INSERT INTO raw_orders (
            order_id,
            customer_id,
            product_id,
            quantity,
            price,
            order_timestamp
        )
        VALUES %s
        ON CONFLICT (order_id) DO NOTHING
    """

    raw_df.rdd.map(
        lambda row: (
            row.order_id,
            row.customer_id,
            row.product_id,
            row.quantity,
            row.price,
            row.order_timestamp,
        )
    ).foreachPartition(lambda rows: _write_partition(rows, insert_sql))

# ---------------------------------------------------
# Load Order Fact
# ---------------------------------------------------

def load_order_fact(df):

    fact_df = (
        df
        .withColumn(
            "total_amount",
            col("quantity") * col("price")
        )
        .withColumn(
            "processed_at",
            current_timestamp()
        )
        .select(
            "order_id",
            "customer_id",
            "product_id",
            "quantity",
            "price",
            "total_amount",
            "order_timestamp",
            "processed_at"
        )
    )

    insert_sql = """
        INSERT INTO order_fact (
            order_id,
            customer_id,
            product_id,
            quantity,
            price,
            total_amount,
            order_timestamp,
            processed_at
        )
        VALUES %s
        ON CONFLICT (order_id) DO NOTHING
    """

    fact_df.rdd.map(
        lambda row: (
            row.order_id,
            row.customer_id,
            row.product_id,
            row.quantity,
            row.price,
            row.total_amount,
            row.order_timestamp,
            row.processed_at,
        )
    ).foreachPartition(lambda rows: _write_partition(rows, insert_sql))

# ---------------------------------------------------
# Load Failed Orders
# ---------------------------------------------------

def load_failed_orders(df):

    failed_df = (
        df
        .withColumn(
            "raw_record",
            to_json(
                struct(
                    *df.columns
                )
            )
        )
        .withColumn(
            "error_message",
            lit("Validation Failed")
        )
        .select(
            "raw_record",
            "error_message"
        )
    )

    insert_sql = """
        INSERT INTO failed_orders (raw_record, error_message)
        VALUES %s
    """

    failed_df.rdd.map(
        lambda row: (
            Json(json.loads(row.raw_record)),
            row.error_message,
        )
    ).foreachPartition(lambda rows: _write_partition(rows, insert_sql))

# ---------------------------------------------------
# Write One Micro Batch
# ---------------------------------------------------

def write_batch(valid_df, invalid_df):

    if not valid_df.isEmpty():

        load_raw_orders(valid_df)

        load_order_fact(valid_df)

    if not invalid_df.isEmpty():

        load_failed_orders(invalid_df)
