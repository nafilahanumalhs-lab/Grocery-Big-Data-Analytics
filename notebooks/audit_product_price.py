from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Audit-Product-Price") \
    .getOrCreate()

df = spark.read.parquet(
    "hdfs://namenode:8020/grocery/processed/sales_enriched_parquet"
)

print("\n=== STATISTIK PRICE ===")

df.select(
    F.count("Price").alias("nilai_terisi"),
    F.sum(F.when(F.col("Price").isNull(), 1).otherwise(0)).alias("nilai_null"),
    F.sum(F.when(F.col("Price") == 0, 1).otherwise(0)).alias("nilai_nol"),
    F.min("Price").alias("minimum"),
    F.max("Price").alias("maksimum"),
    F.avg("Price").alias("rata_rata"),
    F.countDistinct("Price").alias("jumlah_harga_unik")
).show(truncate=False)

print("\n=== CONTOH DATA PRICE ===")

df.select(
    "SalesID",
    "ProductID",
    "ProductName",
    "Quantity",
    "Price",
    "Discount",
    "TotalPrice"
).show(15, truncate=False)

spark.stop()
