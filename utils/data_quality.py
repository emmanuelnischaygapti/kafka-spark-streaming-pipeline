from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

REQUIRED_FIELDS = ["order_id", "event_type", "category", "region", "amount", "quantity", "customer_id", "event_time"]
VALID_EVENT_TYPES = ["order_placed", "payment_processed", "shipped", "delivered"]
VALID_CATEGORIES = ["Electronics", "Clothing", "Books", "Home & Kitchen", "Sports", "Beauty"]
LATE_ARRIVAL_THRESHOLD_MINUTES = 5

ORDER_EVENT_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("category", StringType(), True),
    StructField("region", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("customer_id", StringType(), True),
    StructField("event_time", StringType(), True),
])


def filter_malformed(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    null_check = " AND ".join([f"{field} IS NOT NULL" for field in REQUIRED_FIELDS])

    valid = df.filter(
        F.expr(null_check) &
        F.col("order_id").rlike(r"^[0-9a-fA-F\-]{36}$") &
        F.col("event_type").isin(VALID_EVENT_TYPES) &
        F.col("category").isin(VALID_CATEGORIES) &
        (F.col("amount") > 0) &
        (F.col("quantity") > 0)
    )

    invalid = df.filter(
        ~(
            F.expr(null_check) &
            F.col("order_id").rlike(r"^[0-9a-fA-F\-]{36}$") &
            F.col("event_type").isin(VALID_EVENT_TYPES) &
            F.col("category").isin(VALID_CATEGORIES) &
            (F.col("amount") > 0) &
            (F.col("quantity") > 0)
        )
    )

    return valid, invalid


def deduplicate(df: DataFrame, watermark_col: str = "event_timestamp") -> DataFrame:
    return df.dropDuplicates(["order_id", "event_type"])


def tag_late_arrivals(df: DataFrame, watermark_col: str = "event_timestamp") -> DataFrame:
    current_time = F.current_timestamp()
    threshold = F.expr(f"INTERVAL {LATE_ARRIVAL_THRESHOLD_MINUTES} MINUTES")

    return df.withColumn(
        "is_late",
        (current_time - F.col(watermark_col)) > threshold
    )


def parse_and_validate(raw_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    parsed = raw_df.select(
        F.from_json(F.col("value").cast("string"), ORDER_EVENT_SCHEMA).alias("data")
    ).select("data.*")

    parsed = parsed.withColumn(
        "event_timestamp",
        F.to_timestamp(F.col("event_time"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS")
    )

    valid, invalid = filter_malformed(parsed)
    return valid, invalid
