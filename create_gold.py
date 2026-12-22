from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    sum, count, avg, desc, round
)

spark = (
    SparkSession.builder
    .appName("ShopStream-Gold-Layer")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("SHOPSTREAM GOLD LAYER")

# Read Silver data
silver_df = (
    spark.read
    .format("delta")
    .load("delta_lake/silver/orders")
)

# 1. Business Summary
business_summary = silver_df.agg(
    count("order_id").alias("total_orders"),
    sum("quantity").alias("total_items_sold"),
    round(sum("total_amount"), 2).alias("total_revenue"),
    round(avg("total_amount"), 2).alias("average_order_value")
)

# 2. Product Sales
product_sales = (
    silver_df.groupBy("product_id", "product_name")
    .agg(
        sum("quantity").alias("units_sold"),
        count("order_id").alias("total_orders"),
        round(sum("total_amount"), 2).alias("total_revenue")
    )
    .orderBy(desc("total_revenue"))
)

# 3. Customer Sales
customer_sales = (
    silver_df.groupBy("customer_id")
    .agg(
        count("order_id").alias("total_orders"),
        round(sum("total_amount"), 2).alias("total_spent")
    )
    .orderBy(desc("total_spent"))
)

# Save Gold tables
business_summary.write.format("delta").mode("overwrite").save(
    "delta_lake/gold/business_summary"
)

product_sales.write.format("delta").mode("overwrite").save(
    "delta_lake/gold/product_sales"
)

customer_sales.write.format("delta").mode("overwrite").save(
    "delta_lake/gold/customer_sales"
)

print("Gold Layer created successfully!")

business_summary.show(truncate=False)
product_sales.show(10, truncate=False)
customer_sales.show(10, truncate=False)

spark.stop()