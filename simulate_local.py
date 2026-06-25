"""
Local simulation mode — runs the full pipeline WITHOUT Kafka or Docker.
Uses PySpark in local mode with a rate source to generate synthetic events,
applies the same quality controls, and writes CSVs to output/metrics/.
Run this to test Power BI connectivity before setting up the Docker stack.
"""

import os
import sys
import json
import random
import uuid
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_METRICS_PATH = os.path.join(BASE_DIR, "output", "metrics")
CHECKPOINT_PATH = os.path.join(BASE_DIR, "output", "checkpoints")

CATEGORIES = ["Electronics", "Clothing", "Books", "Home & Kitchen", "Sports", "Beauty"]
EVENT_TYPES = ["order_placed", "payment_processed", "shipped", "delivered"]
REGIONS = ["North", "South", "East", "West", "Central"]

spark = SparkSession.builder \
    .appName("LocalSimulation") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


def make_event_udf():
    categories = CATEGORIES
    event_types = EVENT_TYPES
    regions = REGIONS

    @F.udf(returnType=StructType([
        StructField("order_id", StringType()),
        StructField("event_type", StringType()),
        StructField("category", StringType()),
        StructField("region", StringType()),
        StructField("amount", DoubleType()),
        StructField("quantity", IntegerType()),
        StructField("customer_id", StringType()),
        StructField("event_time", StringType()),
        StructField("inject_fault", StringType()),
    ]))
    def generate_event(seed_value):
        random.seed(seed_value)
        roll = random.random()

        order_id = str(uuid.uuid4())
        base = {
            "order_id": order_id,
            "event_type": random.choice(event_types),
            "category": random.choice(categories),
            "region": random.choice(regions),
            "amount": round(random.uniform(5.0, 1500.0), 2),
            "quantity": random.randint(1, 10),
            "customer_id": f"CUST_{random.randint(1000, 9999)}",
            "event_time": datetime.utcnow().isoformat(),
            "inject_fault": "none",
        }

        if roll < 0.70:
            return base

        elif roll < 0.80:
            dup = base.copy()
            dup["inject_fault"] = "duplicate"
            return dup

        elif roll < 0.90:
            late = base.copy()
            late["event_time"] = (datetime.utcnow() - timedelta(minutes=random.randint(6, 30))).isoformat()
            late["inject_fault"] = "late"
            return late

        else:
            base["order_id"] = "INVALID"
            base["amount"] = -1.0
            base["inject_fault"] = "malformed"
            return base

    return generate_event


def run_simulation():
    generate_event = make_event_udf()

    raw = spark.readStream \
        .format("rate") \
        .option("rowsPerSecond", 5) \
        .load()

    events = raw.withColumn("evt", generate_event(F.col("value").cast("long"))) \
        .select(
            F.col("timestamp").alias("ingest_time"),
            F.col("evt.order_id").alias("order_id"),
            F.col("evt.event_type").alias("event_type"),
            F.col("evt.category").alias("category"),
            F.col("evt.region").alias("region"),
            F.col("evt.amount").alias("amount"),
            F.col("evt.quantity").alias("quantity"),
            F.col("evt.customer_id").alias("customer_id"),
            F.to_timestamp(F.col("evt.event_time"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS").alias("event_timestamp"),
            F.col("evt.inject_fault").alias("inject_fault"),
        )

    valid = events.filter(
        (F.col("order_id").rlike(r"^[0-9a-fA-F\-]{36}$")) &
        (F.col("event_type").isin(EVENT_TYPES)) &
        (F.col("category").isin(CATEGORIES)) &
        (F.col("amount") > 0) &
        (F.col("quantity") > 0) &
        F.col("order_id").isNotNull()
    )

    invalid = events.filter(
        ~(
            (F.col("order_id").rlike(r"^[0-9a-fA-F\-]{36}$")) &
            (F.col("event_type").isin(EVENT_TYPES)) &
            (F.col("category").isin(CATEGORIES)) &
            (F.col("amount") > 0) &
            (F.col("quantity") > 0) &
            F.col("order_id").isNotNull()
        )
    )

    deduped = valid.dropDuplicates(["order_id", "event_type"])

    enriched = deduped.withColumn(
        "is_late",
        (F.current_timestamp() - F.col("event_timestamp")) > F.expr("INTERVAL 5 MINUTES")
    )

    order_metrics = enriched \
        .withWatermark("event_timestamp", "5 minutes") \
        .groupBy(
            F.window("event_timestamp", "1 minute", "30 seconds").alias("time_window"),
            "event_type",
            "region"
        ) \
        .agg(
            F.count("order_id").alias("event_count"),
            F.sum("amount").alias("total_revenue"),
            F.avg("amount").alias("avg_order_value"),
            F.sum("quantity").alias("total_units"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.sum(F.when(F.col("is_late"), 1).otherwise(0)).alias("late_count"),
        ) \
        .withColumn("window_start", F.col("time_window.start")) \
        .withColumn("window_end", F.col("time_window.end")) \
        .drop("time_window")

    category_metrics = enriched \
        .withWatermark("event_timestamp", "5 minutes") \
        .groupBy(
            F.window("event_timestamp", "1 minute", "30 seconds").alias("time_window"),
            "category"
        ) \
        .agg(
            F.count("order_id").alias("order_count"),
            F.sum("amount").alias("category_revenue"),
            F.avg("amount").alias("avg_amount"),
            F.sum(F.when(F.col("is_late"), 1).otherwise(0)).alias("late_arrival_count"),
        ) \
        .withColumn("window_start", F.col("time_window.start")) \
        .withColumn("window_end", F.col("time_window.end")) \
        .drop("time_window")

    q1 = order_metrics.writeStream \
        .outputMode("append") \
        .format("csv") \
        .option("path", os.path.join(OUTPUT_METRICS_PATH, "order_metrics")) \
        .option("checkpointLocation", os.path.join(CHECKPOINT_PATH, "sim_order")) \
        .option("header", "true") \
        .trigger(processingTime="30 seconds") \
        .queryName("sim_order_metrics") \
        .start()

    q2 = category_metrics.writeStream \
        .outputMode("append") \
        .format("csv") \
        .option("path", os.path.join(OUTPUT_METRICS_PATH, "category_metrics")) \
        .option("checkpointLocation", os.path.join(CHECKPOINT_PATH, "sim_category")) \
        .option("header", "true") \
        .trigger(processingTime="30 seconds") \
        .queryName("sim_category_metrics") \
        .start()

    q3 = invalid.select(
        "order_id", "event_type", "amount", "inject_fault",
        F.current_timestamp().alias("flagged_at")
    ).writeStream \
        .outputMode("append") \
        .format("csv") \
        .option("path", os.path.join(OUTPUT_METRICS_PATH, "invalid_events")) \
        .option("checkpointLocation", os.path.join(CHECKPOINT_PATH, "sim_invalid")) \
        .option("header", "true") \
        .trigger(processingTime="30 seconds") \
        .queryName("sim_invalid_events") \
        .start()

    print("[Simulation] Streaming queries started. Ctrl+C to stop.")
    print(f"[Simulation] Output → {OUTPUT_METRICS_PATH}")

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\n[Simulation] Stopping...")
        for q in [q1, q2, q3]:
            q.stop()
        spark.stop()
        print("[Simulation] Done.")


if __name__ == "__main__":
    run_simulation()
