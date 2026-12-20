from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Monthly-Category-Estimated-Sales") \
    .getOrCreate()

df = spark.read.parquet(
    "hdfs://namenode:8020/grocery/processed/sales_enriched_parquet"
)

df = df.filter(F.col("SalesDateParsed").isNotNull())

df = df.withColumn(
    "EstimasiPenjualan",
    F.col("Price") * F.col("Quantity") * (1 - F.col("Discount"))
).withColumn(
    "Bulan",
    F.date_format("SalesDateParsed", "yyyy-MM")
)

result = df.groupBy("Bulan", "CategoryName").agg(
    F.sum("EstimasiPenjualan").alias("Estimasi_Penjualan"),
    F.sum("Quantity").alias("Total_Kuantitas")
)

print("\n=== ESTIMASI PENJUALAN PER KATEGORI DAN BULAN ===")

result.orderBy(
    "Bulan",
    F.desc("Estimasi_Penjualan")
).select(
    "Bulan",
    "CategoryName",
    F.round("Estimasi_Penjualan", 2).alias("Estimasi_Penjualan"),
    "Total_Kuantitas"
).show(100, truncate=False)

spark.stop()
