
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType
)

# ==================================================
# 1. PROJECT PATHS
# ==================================================

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

BRONZE_PATH = os.path.join(
    BASE_DIR, "delta_lake", "bronze", "orders"
)

CHECKPOINT_PATH = os.path.join(
    BASE_DIR, "checkpoints", "bronze_orders"
)

# ==================================================
# 2. CREATE SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("ShopStream-Ecommerce-Bronze-Streaming")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "2")
    .config(
        "spark.hadoop.fs.file.impl",
        "org.apache.hadoop.fs.RawLocalFileSystem"
    )
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("\n==========================================")
print(" SHOPSTREAM REAL-TIME E-COMMERCE PIPELINE")
print("==========================================")
print("Spark session created successfully!")

# ==================================================
# 3. DEFINE ORDER JSON SCHEMA
# ==================================================

order_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("order_status", StringType(), True),
    StructField("order_timestamp", StringType(), True)
])

# ==================================================
# 4. READ REAL-TIME DATA FROM KAFKA
# ==================================================

print("Connecting to Kafka topic: orders")

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .load()
)

print("Kafka connection configured successfully!")

# ==================================================
# 5. EXTRACT KAFKA MESSAGE
# ==================================================

raw_orders_df = kafka_df.select(
    col("key").cast("string").alias("order_key"),
    col("value").cast("string").alias("order_json"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp").alias("kafka_timestamp")
)

# ==================================================
# 6. CONVERT JSON INTO STRUCTURED DATA
# ==================================================

parsed_orders_df = raw_orders_df.withColumn(
    "order",
    from_json(col("order_json"), order_schema)
)

# ==================================================
# 7. SELECT ORDER COLUMNS
# ==================================================

orders_df = parsed_orders_df.select(
    col("order.order_id").alias("order_id"),
    col("order.customer_id").alias("customer_id"),
    col("order.product_id").alias("product_id"),
    col("order.product_name").alias("product_name"),
    col("order.quantity").alias("quantity"),
    col("order.unit_price").alias("unit_price"),
    col("order.total_amount").alias("total_amount"),
    col("order.order_status").alias("order_status"),
    col("order.order_timestamp").alias("order_timestamp"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("kafka_timestamp"),
    current_timestamp().alias("ingestion_timestamp")
)

# ==================================================
# 8. WRITE DATA INTO DELTA LAKE BRONZE LAYER
# ==================================================

print("\nStarting Bronze Layer streaming...")
print("Saving orders to:", BRONZE_PATH)

query = (
    orders_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="10 seconds")
    .start(BRONZE_PATH)
)

print("\nReal-time streaming is running!")
print("Waiting for new orders from Kafka...")

# ==================================================
# 9. KEEP STREAMING APPLICATION RUNNING
# ==================================================

try:
    query.awaitTermination()

except KeyboardInterrupt:
    print("\nStopping streaming application...")

finally:
    if query.isActive:
        query.stop()

    spark.stop()
    print("Spark session closed.")
