
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

# Create Spark session
spark = (
    SparkSession.builder
    .appName("ShopStream-Silver-Layer")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("===================================")
print(" SHOPSTREAM SILVER LAYER")
print("===================================")

# Read Bronze Delta table
bronze_df = (
    spark.read
    .format("delta")
    .load("delta_lake/bronze/orders")
)

print("Bronze data loaded successfully!")

# Select existing structured columns
silver_df = bronze_df.select(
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

# Clean the data
silver_df = (
    silver_df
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

# Save Silver Delta table
(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .save("delta_lake/silver/orders")
)

print("Silver Layer created successfully!")
print("Total Silver Orders:", silver_df.count())

silver_df.show(10, truncate=False)

spark.stop()
