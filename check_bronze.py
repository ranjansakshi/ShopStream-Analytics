
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Bronze-Data-Verification")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Bronze Delta Lake location
bronze_path = "delta_lake/bronze/orders"

print("\n========== BRONZE LAYER ==========\n")

# Read Bronze data
df = spark.read.format("delta").load(bronze_path)

# Count orders
print("Total Orders:", df.count())

# Display columns and data types
print("\nOrder Schema:")
df.printSchema()

# Display sample records
print("\nSample Orders:")
df.show(10, truncate=False)

spark.stop()
