from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Audit-Discount-Price") \
    .getOrCreate()

df = spark.read.parquet(
    "hdfs://namenode:8020/grocery/processed/sales_enriched_parquet"
)

print("\n=== DISTRIBUSI DISCOUNT ===")

df.select(
    F.count("Discount").alias("nilai_terisi"),
    F.sum(F.when(F.col("Discount").isNull(), 1).otherwise(0)).alias("nilai_null"),
    F.min("Discount").alias("minimum"),
    F.max("Discount").alias("maksimum"),
    F.avg("Discount").alias("rata_rata"),
    F.countDistinct("Discount").alias("jumlah_nilai_unik")
).show(truncate=False)

print("\n=== FREKUENSI DISCOUNT ===")

df.groupBy("Discount") \
    .count() \
    .orderBy("Discount") \
    .show(50, truncate=False)

print("\n=== VARIASI HARGA PER PRODUK ===")

df.groupBy("ProductID") \
    .agg(F.countDistinct("Price").alias("jumlah_harga")) \
    .groupBy("jumlah_harga") \
    .count() \
    .orderBy("jumlah_harga") \
    .show(truncate=False)

spark.stop()
