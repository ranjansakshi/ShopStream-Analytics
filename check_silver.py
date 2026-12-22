
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Check-Silver-Layer")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

silver_path = "delta_lake/silver/orders"

df = spark.read.format("delta").load(silver_path)

print("\n========== SILVER LAYER ==========")
print("Total Clean Orders:", df.count())

print("\nSilver Schema:")
df.printSchema()

print("\nSilver Order Records:")
df.show(10, truncate=False)

spark.stop()
