
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ShopStream-SQL-Analytics")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Load Gold Delta tables
business_df = spark.read.format("delta").load(
    "delta_lake/gold/business_summary"
)

product_df = spark.read.format("delta").load(
    "delta_lake/gold/product_sales"
)

customer_df = spark.read.format("delta").load(
    "delta_lake/gold/customer_sales"
)

# Register SQL views
business_df.createOrReplaceTempView("business_summary")
product_df.createOrReplaceTempView("product_sales")
customer_df.createOrReplaceTempView("customer_sales")

print("\n========== SHOPSTREAM SQL ANALYTICS ==========")

print("\n1. Overall Business Performance")
spark.sql("""
    SELECT *
    FROM business_summary
""").show(truncate=False)

print("\n2. Top Selling Products")
spark.sql("""
    SELECT product_name, units_sold, total_revenue
    FROM product_sales
    ORDER BY units_sold DESC
""").show(10, truncate=False)

print("\n3. Highest Revenue Products")
spark.sql("""
    SELECT product_name, total_revenue
    FROM product_sales
    ORDER BY total_revenue DESC
""").show(10, truncate=False)

print("\n4. Top Spending Customers")
spark.sql("""
    SELECT customer_id, total_orders, total_spent
    FROM customer_sales
    ORDER BY total_spent DESC
""").show(10, truncate=False)

print("\nSQL Analytics completed successfully!")

spark.stop()
