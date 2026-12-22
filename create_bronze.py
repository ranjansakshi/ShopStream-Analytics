
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

# Create Spark Session
spark = (
    SparkSession.builder
    .appName("ShopStream-Bronze-Layer")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("===================================")
print(" SHOPSTREAM BRONZE LAYER")
print("===================================")

# Read data from Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .load()
)

# Convert Kafka messages into readable data
bronze_df = kafka_df.select(
    col("value").cast("string").alias("raw_order"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp").alias("kafka_timestamp"),
    current_timestamp().alias("ingestion_timestamp")
)

# Save data in Bronze Delta Lake
query = (
    bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "checkpoints/bronze/orders")
    .start("delta_lake/bronze/orders")
)

print("Bronze Layer is running!")
query.awaitTermination()
