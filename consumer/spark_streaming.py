import os
import sys

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from utils.data_quality import parse_and_validate, deduplicate, tag_late_arrivals

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "order_events"
OUTPUT_METRICS_PATH = os.path.join(os.path.dirname(__file__), "..", "output", "metrics")
CHECKPOINT_PATH = os.path.join(os.path.dirname(__file__), "..", "output", "checkpoints")
WATERMARK_DELAY = "5 minutes"
WINDOW_DURATION = "1 minute"
SLIDE_DURATION = "30 seconds"

spark = SparkSession.builder \
    .appName("RealTimeOrderEventPipeline") \
    .config("spark.sql.shuffle.partitions", "4") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


def read_from_kafka() -> object:
    return spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", TOPIC_NAME) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()


def compute_per_minute_order_metrics(df):
    return df.withWatermark("event_timestamp", WATERMARK_DELAY) \
        .groupBy(
            F.window("event_timestamp", WINDOW_DURATION, SLIDE_DURATION).alias("time_window"),
            "event_type",
            "region"
        ) \
        .agg(
            F.count("order_id").alias("event_count"),
            F.sum("amount").alias("total_revenue"),
            F.avg("amount").alias("avg_order_value"),
            F.sum("quantity").alias("total_units"),
            F.countDistinct("customer_id").alias("unique_customers")
        ) \
        .withColumn("window_start", F.col("time_window.start")) \
        .withColumn("window_end", F.col("time_window.end")) \
        .drop("time_window")


def compute_category_metrics(df):
    return df.withWatermark("event_timestamp", WATERMARK_DELAY) \
        .groupBy(
            F.window("event_timestamp", WINDOW_DURATION, SLIDE_DURATION).alias("time_window"),
            "category"
        ) \
        .agg(
            F.count("order_id").alias("order_count"),
            F.sum("amount").alias("category_revenue"),
            F.avg("amount").alias("avg_amount"),
            F.sum(F.when(F.col("is_late"), 1).otherwise(0)).alias("late_arrival_count")
        ) \
        .withColumn("window_start", F.col("time_window.start")) \
        .withColumn("window_end", F.col("time_window.end")) \
        .drop("time_window")


def write_stream_to_csv(df, query_name: str, checkpoint_subdir: str):
    checkpoint = os.path.join(CHECKPOINT_PATH, checkpoint_subdir)
    output_path = os.path.join(OUTPUT_METRICS_PATH, query_name)

    return df.writeStream \
        .outputMode("append") \
        .format("csv") \
        .option("path", output_path) \
        .option("checkpointLocation", checkpoint) \
        .option("header", "true") \
        .trigger(processingTime="30 seconds") \
        .queryName(query_name) \
        .start()


def write_invalid_to_csv(df, query_name: str, checkpoint_subdir: str):
    checkpoint = os.path.join(CHECKPOINT_PATH, checkpoint_subdir)
    output_path = os.path.join(OUTPUT_METRICS_PATH, query_name)

    return df.select(
        F.col("order_id"),
        F.col("event_type"),
        F.col("amount"),
        F.current_timestamp().alias("flagged_at")
    ).writeStream \
        .outputMode("append") \
        .format("csv") \
        .option("path", output_path) \
        .option("checkpointLocation", checkpoint) \
        .option("header", "true") \
        .trigger(processingTime="30 seconds") \
        .queryName(query_name) \
        .start()


def main():
    print("[Pipeline] Reading raw stream from Kafka...")
    raw_stream = read_from_kafka()

    print("[Pipeline] Parsing and validating messages...")
    valid_df, invalid_df = parse_and_validate(raw_stream)

    print("[Pipeline] Deduplicating valid events...")
    deduped_df = deduplicate(valid_df)

    print("[Pipeline] Tagging late arrivals...")
    enriched_df = tag_late_arrivals(deduped_df)

    print("[Pipeline] Computing per-minute order metrics...")
    order_metrics = compute_per_minute_order_metrics(enriched_df)

    print("[Pipeline] Computing category-level metrics...")
    category_metrics = compute_category_metrics(enriched_df)

    q1 = write_stream_to_csv(order_metrics, "order_metrics", "order_metrics_ckpt")
    q2 = write_stream_to_csv(category_metrics, "category_metrics", "category_metrics_ckpt")
    q3 = write_invalid_to_csv(invalid_df, "invalid_events", "invalid_events_ckpt")

    print("[Pipeline] All streaming queries started. Awaiting termination...")

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("[Pipeline] Shutdown signal received. Stopping queries...")
        for q in [q1, q2, q3]:
            q.stop()
        spark.stop()
        print("[Pipeline] Gracefully stopped.")


if __name__ == "__main__":
    main()
