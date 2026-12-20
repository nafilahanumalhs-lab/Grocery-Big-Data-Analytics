from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Cek-Periode-Data") \
    .getOrCreate()

df = spark.read.parquet(
    "hdfs://namenode:8020/grocery/processed/sales_enriched_parquet"
)

print("\n=== PERIODE DATA TRANSAKSI ===")

df.select(
    F.min("SalesDateParsed").alias("Tanggal_Mulai"),
    F.max("SalesDateParsed").alias("Tanggal_Akhir"),
    F.count("SalesDateParsed").alias("Jumlah_Tanggal_Valid")
).show(truncate=False)

spark.stop()
