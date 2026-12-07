"""Stream processor: Kafka -> Iceberg (raw payments) + Redis (velocity features).

Spark may run a micro-batch again after a failure, so every write here is idempotent:

* Iceberg: MERGE inserts a payment only if its ``transaction_id`` is not in the table yet;
* Redis: a payment is one sorted-set member, so writing it twice changes nothing;
* quarantine: rejected records are keyed by their Kafka topic, partition and offset.

Nothing is dropped for being late. See ADR 0004.
"""

from __future__ import annotations

import os
from functools import partial

import redis
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from streaming.velocity import Payment, write_payments

TOPIC = os.environ.get("TOPIC", "payments.transactions.v1")
NAMESPACE = os.environ.get("ICEBERG_NAMESPACE", "payments")
CHECKPOINT = os.environ.get("CHECKPOINT", "/checkpoints/transactions-v1")
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
REDIS_PREFIX = os.environ.get("REDIS_PREFIX", "vel")
TRIGGER_SECONDS = int(os.environ.get("TRIGGER_SECONDS", "10"))
MAX_OFFSETS = os.environ.get("MAX_OFFSETS", "20000")
# Process everything currently in the topic, then exit. Used by tests and backfills.
DRAIN = os.environ.get("DRAIN") == "1"

RAW = f"lake.{NAMESPACE}.transactions"
QUARANTINE = f"lake.{NAMESPACE}.transactions_quarantine"

# Mirrors ingestion/schemas/transaction.v1.schema.json.
SCHEMA = StructType(
    [
        StructField("schema_version", IntegerType()),
        StructField("transaction_id", StringType()),
        StructField("event_time", StringType()),
        StructField("customer_id", StringType()),
        StructField("card_id", StringType()),
        StructField("merchant_id", StringType()),
        StructField("merchant_category", StringType()),
        StructField("merchant_country", StringType()),
        StructField("amount_minor", LongType()),
        StructField("currency", StringType()),
        StructField("channel", StringType()),
        StructField("device_id", StringType()),
        StructField("ip_country", StringType()),
    ]
)
NULLABLE = {"device_id", "ip_country"}
COLUMNS = [f.name for f in SCHEMA.fields if f.name != "schema_version"]


def build_session() -> SparkSession:
    catalog = "spark.sql.catalog.lake"
    return (
        SparkSession.builder.appName("fraud-stream-processor")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(catalog, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{catalog}.type", "rest")
        .config(f"{catalog}.uri", os.environ["ICEBERG_REST"])
        .config(f"{catalog}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"{catalog}.s3.endpoint", os.environ["S3_ENDPOINT"])
        .config(f"{catalog}.s3.path-style-access", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def create_tables(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{NAMESPACE}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {RAW} (
            transaction_id string, event_time timestamp, customer_id string, card_id string,
            merchant_id string, merchant_category string, merchant_country string,
            amount_minor bigint, currency string, channel string, device_id string,
            ip_country string, kafka_time timestamp
        ) USING iceberg PARTITIONED BY (days(event_time))""")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {QUARANTINE} (
            topic string, partition int, offset bigint, kafka_time timestamp,
            reason string, raw_value string
        ) USING iceberg""")


def parse(kafka: DataFrame) -> DataFrame:
    """Parse and validate. ``reason`` is null for a valid payment."""
    df = kafka.select(
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_time"),
        F.col("value").cast("string").alias("raw_value"),
    ).withColumn("p", F.from_json("raw_value", SCHEMA))
    df = df.select("topic", "partition", "offset", "kafka_time", "raw_value", "p.*")
    df = df.withColumn("event_time", F.to_timestamp("event_time"))

    missing = F.lit(False)
    for name in COLUMNS:
        if name not in NULLABLE:
            missing = missing | F.col(name).isNull()
    reason = (
        F.when(F.col("schema_version").isNull(), "not a v1 transaction record")
        .when(F.col("schema_version") != 1, "unsupported schema_version")
        .when(missing, "missing or malformed required field")
        .when(F.col("amount_minor") < 1, "amount_minor must be at least 1")
    )
    return df.withColumn("reason", reason)


def _write_partition(rows, url: str, prefix: str) -> None:
    client = redis.Redis.from_url(url)
    try:
        payments = (
            Payment(r.transaction_id, r.event_ms, r.card_id, r.device_id, r.amount_minor)
            for r in rows
        )
        write_payments(client, payments, prefix)
    finally:
        client.close()


def process_batch(batch: DataFrame, batch_id: int) -> None:
    spark = batch.sparkSession
    parsed = parse(batch).persist()
    try:
        valid = parsed.where("reason IS NULL")
        stats = valid.agg(
            F.count("*").alias("n"),
            F.date_format(F.min("event_time"), "yyyy-MM-dd HH:mm:ss.SSSSSS").alias("lo"),
            F.date_format(F.max("event_time"), "yyyy-MM-dd HH:mm:ss.SSSSSS").alias("hi"),
        ).first()
        rejected = parsed.where("reason IS NOT NULL")
        n_rejected = rejected.count()

        if stats.n:
            unique = valid.select(*COLUMNS, "kafka_time").dropDuplicates(["transaction_id"])
            unique.createOrReplaceTempView("incoming")
            # The literal time range lets Iceberg skip files that cannot hold a match.
            spark.sql(f"""
                MERGE INTO {RAW} t USING incoming s
                ON t.transaction_id = s.transaction_id
                   AND t.event_time BETWEEN TIMESTAMP '{stats.lo}' AND TIMESTAMP '{stats.hi}'
                WHEN NOT MATCHED THEN INSERT *""")
            unique.select(
                "transaction_id",
                F.unix_millis("event_time").alias("event_ms"),
                "card_id",
                "device_id",
                "amount_minor",
            ).foreachPartition(partial(_write_partition, url=REDIS_URL, prefix=REDIS_PREFIX))

        if n_rejected:
            rejected.select(
                "topic", "partition", "offset", "kafka_time", "reason", "raw_value"
            ).createOrReplaceTempView("rejected")
            spark.sql(f"""
                MERGE INTO {QUARANTINE} t USING rejected s
                ON t.topic = s.topic AND t.partition = s.partition AND t.offset = s.offset
                WHEN NOT MATCHED THEN INSERT *""")
        print(f"batch {batch_id}: {stats.n} valid, {n_rejected} quarantined", flush=True)
    finally:
        parsed.unpersist()


def main() -> None:
    spark = build_session()
    spark.sparkContext.setLogLevel("WARN")
    create_tables(spark)
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        .load()
    )
    writer = stream.writeStream.foreachBatch(process_batch).option("checkpointLocation", CHECKPOINT)
    if DRAIN:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=f"{TRIGGER_SECONDS} seconds")
    writer.start().awaitTermination()


if __name__ == "__main__":
    main()
