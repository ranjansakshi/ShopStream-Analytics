import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, current_timestamp,
    sum, count, avg, desc, round
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType
)
from delta.tables import DeltaTable

# Project paths
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

BRONZE_PATH = os.path.join(BASE_DIR, "delta_lake", "bronze", "orders")
SILVER_PATH = os.path.join(BASE_DIR, "delta_lake", "silver", "orders")

GOLD_PATH = os.path.join(BASE_DIR, "delta_lake", "gold")

CHECKPOINT_PATH = os.path.join(
    BASE_DIR, "checkpoints", "bronze_orders"
)

# Spark session
spark = (
    SparkSession.builder
    .appName("ShopStream-Complete-Real-Time-Pipeline")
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

print("SHOPSTREAM REAL-TIME PIPELINE STARTED")

# Order schema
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

# Process each Kafka micro-batch
def process_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        print(f"Batch {batch_id}: No new orders")
        return

    print(f"Processing batch {batch_id}")

    # Write incoming records to Bronze
    (
        batch_df.write
        .format("delta")
        .mode("append")
        .save(BRONZE_PATH)
    )

    # Clean and prepare Silver data
    silver_batch = (
        batch_df.select(
            "order_id",
            "customer_id",
            "product_id",
            "product_name",
            "quantity",
            "unit_price",
            "total_amount",
            "order_status",
            "order_timestamp"
        )
        .dropDuplicates(["order_id"])
        .filter(
            col("order_id").isNotNull() &
            col("customer_id").isNotNull() &
            col("product_id").isNotNull() &
            col("quantity").isNotNull() &
            (col("quantity") > 0) &
            col("total_amount").isNotNull() &
            (col("total_amount") >= 0)
        )
        .withColumn("processed_timestamp", current_timestamp())
    )

    # Insert only new orders into Silver
    if DeltaTable.isDeltaTable(spark, SILVER_PATH):

        silver_table = DeltaTable.forPath(spark, SILVER_PATH)

        (
            silver_table.alias("target")
            .merge(
                silver_batch.alias("source"),
                "target.order_id = source.order_id"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    else:
        (
            silver_batch.write
            .format("delta")
            .mode("overwrite")
            .save(SILVER_PATH)
        )

    print(f"Batch {batch_id}: Silver updated")

    # Read complete Silver data
    silver_df = (
        spark.read
        .format("delta")
        .load(SILVER_PATH)
    )

    # Gold business summary
    business_summary = silver_df.agg(
        count("order_id").alias("total_orders"),
        sum("quantity").alias("total_items_sold"),
        round(sum("total_amount"), 2).alias("total_revenue"),
        round(avg("total_amount"), 2).alias("average_order_value")
    )

    # Gold product sales
    product_sales = (
        silver_df.groupBy("product_id", "product_name")
        .agg(
            sum("quantity").alias("units_sold"),
            count("order_id").alias("total_orders"),
            round(sum("total_amount"), 2).alias("total_revenue")
        )
        .orderBy(desc("total_revenue"))
    )

    # Gold customer sales
    customer_sales = (
        silver_df.groupBy("customer_id")
        .agg(
            count("order_id").alias("total_orders"),
            round(sum("total_amount"), 2).alias("total_spent")
        )
        .orderBy(desc("total_spent"))
    )

    # Save Gold tables
    (
        business_summary.write.format("delta")
        .mode("overwrite")
        .save(os.path.join(GOLD_PATH, "business_summary"))
    )

    (
        product_sales.write.format("delta")
        .mode("overwrite")
        .save(os.path.join(GOLD_PATH, "product_sales"))
    )

    (
        customer_sales.write.format("delta")
        .mode("overwrite")
        .save(os.path.join(GOLD_PATH, "customer_sales"))
    )

    print(f"Batch {batch_id}: Gold updated successfully")


# Read Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .load()
)

# Parse JSON messages
orders_df = (
    kafka_df
    .select(
        col("value").cast("string").alias("order_json")
    )
    .withColumn(
        "order",
        from_json(col("order_json"), order_schema)
    )
    .select(
        col("order.order_id").alias("order_id"),
        col("order.customer_id").alias("customer_id"),
        col("order.product_id").alias("product_id"),
        col("order.product_name").alias("product_name"),
        col("order.quantity").alias("quantity"),
        col("order.unit_price").alias("unit_price"),
        col("order.total_amount").alias("total_amount"),
        col("order.order_status").alias("order_status"),
        col("order.order_timestamp").alias("order_timestamp")
    )
)

# Start streaming
query = (
    orders_df.writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="10 seconds")
    .start()
)

print("Waiting for new Kafka orders...")

try:
    query.awaitTermination()

except KeyboardInterrupt:
    print("Stopping streaming pipeline...")

finally:
    if query.isActive:
        query.stop()

    spark.stop()
    print("Spark session closed.")