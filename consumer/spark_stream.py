import sys
import logging
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

for path in (str(PROJECT_ROOT), "/opt/spark-apps"):
    if path not in sys.path:
        sys.path.append(path)

from pyspark.sql import SparkSession


from pyspark.sql.functions import (
    col,
    from_json
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    TimestampType
)

from database.load import write_batch
from config.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_MAX_OFFSETS,
    KAFKA_TOPIC,
    LOG_LEVEL,
    SPARK_APP_NAME,
    SPARK_CHECKPOINT_LOCATION,
    SPARK_LOG_LEVEL,
)

logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s - %(levelname)s - %(message)s",
)


# --------------------------------------------------
# Spark Session
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName(SPARK_APP_NAME)
    .config(
        "spark.jars.packages",
        ",".join([
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
            "org.postgresql:postgresql:42.7.3"
        ])
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel(SPARK_LOG_LEVEL)


# --------------------------------------------------
# Kafka Schema
# --------------------------------------------------

order_schema = StructType([

    StructField("order_id", StringType(), True),

    StructField("customer_id", StringType(), True),

    StructField("product_id", StringType(), True),

    StructField("quantity", IntegerType(), True),

    StructField("price", DoubleType(), True),

    StructField("order_timestamp", TimestampType(), True)

])


# --------------------------------------------------
# Read Kafka Stream
# --------------------------------------------------

kafka_df = (

    spark.readStream

    .format("kafka")

    .option(
        "kafka.bootstrap.servers",
        KAFKA_BOOTSTRAP_SERVERS
    )

    .option(
        "subscribe",
        KAFKA_TOPIC
    )

    .option(
        "startingOffsets",
        "latest"
    )

    .option(
        "failOnDataLoss",
        "false"
    )

    .option(
        "maxOffsetsPerTrigger",
        KAFKA_CONSUMER_MAX_OFFSETS
    )

    .load()

)


# --------------------------------------------------
# Parse JSON
# --------------------------------------------------

orders_df = (

    kafka_df

    .selectExpr(
        "CAST(value AS STRING)"
    )

    .select(

        from_json(

            col("value"),

            order_schema

        ).alias("data")

    )

    .select("data.*")

)

# --------------------------------------------------
# Write Each Micro Batch to PostgreSQL
# --------------------------------------------------

def process_batch(batch_df, _batch_id):

    if batch_df.isEmpty():
        logging.info("Batch %s has no records", _batch_id)
        return

    # -----------------------------
    # Validation
    # -----------------------------

    valid_df = (
        batch_df
        .filter(col("order_id").isNotNull())
        .filter(col("customer_id").isNotNull())
        .filter(col("product_id").isNotNull())
        .filter(col("quantity") > 0)
        .filter(col("price") > 0)
        .dropDuplicates(["order_id"])
    )

    invalid_df = (
        batch_df
        .filter(
            col("order_id").isNull() |
            col("customer_id").isNull() |
            col("product_id").isNull() |
            (col("quantity") <= 0) |
            (col("price") <= 0)
        )
    )

    write_batch(valid_df, invalid_df)
    logging.info("Processed batch %s", _batch_id)


# --------------------------------------------------
# Start Streaming
# --------------------------------------------------

query = (
    orders_df.writeStream
    .foreachBatch(process_batch)
    .outputMode("append")
    .option("checkpointLocation", SPARK_CHECKPOINT_LOCATION)
    .start()
)

query.awaitTermination()
