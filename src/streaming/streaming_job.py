import argparse
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructField,
    StructType,
    StringType,
    TimestampType,
)

from src.sinks.postgres_sink import foreach_postgres
from src.utils.config import load_config


COMMON_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("event_timestamp", TimestampType(), False),
    StructField("event_source", StringType(), False),
    StructField("correlation_id", StringType(), False),
    StructField("schema_version", StringType(), False),
    StructField("payload", StructType([]), True),
])

PAYLOAD_SCHEMAS = {
    "orders": StructType([
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("order_status", StringType(), False),
        StructField("total_amount", StringType(), False),
    ]),
    "payments": StructType([
        StructField("payment_id", StringType(), False),
        StructField("order_id", StringType(), False),
        StructField("payment_method", StringType(), False),
        StructField("payment_status", StringType(), False),
        StructField("payment_amount", StringType(), False),
    ]),
    "customer_activity": StructType([
        StructField("customer_id", StringType(), False),
        StructField("activity_type", StringType(), False),
    ]),
    "inventory_updates": StructType([
        StructField("product_id", StringType(), False),
        StructField("warehouse_id", StringType(), False),
        StructField("available_quantity", StringType(), False),
        StructField("reserved_quantity", StringType(), False),
    ]),
    "shipment_events": StructType([
        StructField("shipment_id", StringType(), False),
        StructField("order_id", StringType(), False),
        StructField("shipment_status", StringType(), False),
        StructField("location", StringType(), True),
    ]),
}


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("Real-Time-Data-Streaming-Platform")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,io.delta:delta-spark_2.12:3.2.1")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def parse_topic(spark: SparkSession, topic: str, checkpoint: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.from_json(
                F.col("value").cast("string"),
                StructType([
                    StructField("event_id", StringType(), False),
                    StructField("event_type", StringType(), False),
                    StructField("event_timestamp", TimestampType(), False),
                    StructField("event_source", StringType(), False),
                    StructField("correlation_id", StringType(), False),
                    StructField("schema_version", StringType(), False),
                    StructField("payload", StringType(), True),
                ]),
            ).alias("e"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .select("e.*", "topic", "partition", "offset", "kafka_timestamp")
    )


def write_delta(df: DataFrame, path: str, checkpoint: str, append: bool = True) -> None:
    mode = "append"
    df.writeStream.format("delta").outputMode(mode).option(
        "checkpointLocation", checkpoint
    ).start(path)


def run_orders(spark: SparkSession, config: dict) -> list:
    df = parse_topic(spark, config["kafka"]["topics"]["order"], "")
    payload = PAYLOAD_SCHEMAS["orders"]
    df = df.withColumn("payload", F.from_json(F.col("payload").cast("string"), payload))
    valid = df.filter(F.col("event_id").isNotNull() & F.col("payload.order_id").isNotNull())
    valid = valid.select(
        F.col("event_id"),
        F.col("payload.order_id").alias("order_id"),
        F.col("payload.customer_id").alias("customer_id"),
        F.col("event_timestamp").alias("order_timestamp"),
        F.col("payload.order_status").alias("order_status"),
        F.col("payload.total_amount").cast("decimal(12,2)").alias("total_amount"),
    ).dropDuplicates(["event_id"])

    checkpoint = str(Path(config["storage"]["checkpoint_base_path"]) / "orders")
    delta_path = str(Path(config["storage"]["delta_base_path"]) / "validated" / "orders")
    write_delta(valid, delta_path, checkpoint)
    pg_query = valid.writeStream.foreachBatch(
        foreach_postgres("orders")
    ).outputMode("append").option("checkpointLocation", checkpoint + "-postgres").start()

    sales = valid.withWatermark("order_timestamp", config["streaming"]["watermark_delay"]).groupBy(
        F.window("order_timestamp", f"{config['streaming']['window_minutes']['sales_1']} minutes")
    ).agg(
        F.count("*").alias("order_count"),
        F.sum("total_amount").alias("revenue"),
    )
    sales_checkpoint = checkpoint + "-sales"
    sales_query = sales.writeStream.format("console").outputMode("update").option(
        "checkpointLocation", sales_checkpoint
    ).start()
    return [pg_query, sales_query]


def run_payments(spark: SparkSession, config: dict) -> list:
    df = parse_topic(spark, config["kafka"]["topics"]["payment"], "")
    payload = PAYLOAD_SCHEMAS["payments"]
    df = df.withColumn("payload", F.from_json(F.col("payload").cast("string"), payload))
    valid = df.filter(F.col("payload.payment_id").isNotNull()).select(
        F.col("event_id"),
        F.col("payload.payment_id").alias("payment_id"),
        F.col("payload.order_id").alias("order_id"),
        F.col("payload.payment_method").alias("payment_method"),
        F.col("payload.payment_status").alias("payment_status"),
        F.col("payload.payment_amount").cast("decimal(12,2)").alias("payment_amount"),
        F.col("event_timestamp"),
    ).dropDuplicates(["event_id"])

    checkpoint = str(Path(config["storage"]["checkpoint_base_path"]) / "payments")
    pg_query = valid.writeStream.foreachBatch(
        foreach_postgres("payments")
    ).outputMode("append").option("checkpointLocation", checkpoint + "-postgres").start()
    return [pg_query]


def run_inventory(spark: SparkSession, config: dict) -> list:
    df = parse_topic(spark, config["kafka"]["topics"]["inventory"], "")
    payload = PAYLOAD_SCHEMAS["inventory_updates"]
    df = df.withColumn("payload", F.from_json(F.col("payload").cast("string"), payload))
    valid = df.filter(F.col("payload.product_id").isNotNull()).select(
        F.col("event_id"),
        F.col("payload.product_id").alias("product_id"),
        F.col("payload.warehouse_id").alias("warehouse_id"),
        F.col("payload.available_quantity").cast("integer").alias("available_quantity"),
        F.col("payload.reserved_quantity").cast("integer").alias("reserved_quantity"),
        F.col("event_timestamp"),
    ).dropDuplicates(["event_id"])
    checkpoint = str(Path(config["storage"]["checkpoint_base_path"]) / "inventory")
    pg_query = valid.writeStream.foreachBatch(
        foreach_postgres("inventory_updates")
    ).outputMode("append").option("checkpointLocation", checkpoint + "-postgres").start()
    return [pg_query]


def run_shipments(spark: SparkSession, config: dict) -> list:
    df = parse_topic(spark, config["kafka"]["topics"]["shipment"], "")
    payload = PAYLOAD_SCHEMAS["shipment_events"]
    df = df.withColumn("payload", F.from_json(F.col("payload").cast("string"), payload))
    valid = df.filter(F.col("payload.shipment_id").isNotNull()).select(
        F.col("event_id"),
        F.col("payload.shipment_id").alias("shipment_id"),
        F.col("payload.order_id").alias("order_id"),
        F.col("payload.shipment_status").alias("shipment_status"),
        F.col("payload.location").alias("location"),
        F.col("event_timestamp"),
    ).dropDuplicates(["event_id"])
    checkpoint = str(Path(config["storage"]["checkpoint_base_path"]) / "shipments")
    pg_query = valid.writeStream.foreachBatch(
        foreach_postgres("shipment_events")
    ).outputMode("append").option("checkpointLocation", checkpoint + "-postgres").start()
    return [pg_query]


def run_all(job: str) -> None:
    config = load_config()
    spark = build_spark()
    queries = []
    if job in ("all", "orders"):
        queries += run_orders(spark, config)
    if job in ("all", "payments"):
        queries += run_payments(spark, config)
    if job in ("all", "inventory"):
        queries += run_inventory(spark, config)
    if job in ("all", "shipments"):
        queries += run_shipments(spark, config)
    if job in ("all", "customer"):
        topic = config["kafka"]["topics"]["customer"]
        df = parse_topic(spark, topic, "")
        # Customer payload is retained for a real Kafka-to-Delta stream.
        df = df.filter(F.col("payload").isNotNull())
        checkpoint = str(Path(config["storage"]["checkpoint_base_path"]) / "customer")
        write_delta(df, str(Path(config["storage"]["delta_base_path"]) / "raw" / "customer"), checkpoint)
    for query in queries:
        query.awaitTermination()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--job",
        choices=["all", "orders", "payments", "customer", "inventory", "shipments"],
        default="all",
    )
    args = parser.parse_args()
    run_all(args.job)


if __name__ == "__main__":
    main()
