from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Audit-TotalPrice") \
    .getOrCreate()

df = spark.read.parquet(
    "hdfs://namenode:8020/grocery/processed/sales_enriched_parquet"
)

print("\n=== STRUKTUR KOLOM ===")
df.printSchema()

print("\n=== PEMERIKSAAN TOTALPRICE ===")

if "TotalPrice" in df.columns:
    hasil = df.agg(
        F.count("*").alias("total_baris"),
        F.count("TotalPrice").alias("nilai_terisi"),
        F.sum(
            F.when(F.col("TotalPrice").isNull(), 1).otherwise(0)
        ).alias("nilai_null"),
        F.sum(
            F.when(F.col("TotalPrice") == 0, 1).otherwise(0)
        ).alias("nilai_nol"),
        F.sum(
            F.when(F.col("TotalPrice") != 0, 1).otherwise(0)
        ).alias("nilai_nonzero"),
        F.min("TotalPrice").alias("nilai_minimum"),
        F.max("TotalPrice").alias("nilai_maksimum"),
        F.countDistinct("TotalPrice").alias("jumlah_nilai_unik")
    )

    hasil.show(truncate=False)
else:
    print("Kolom TotalPrice tidak ditemukan.")

print("\n=== KOLOM YANG BERHUBUNGAN DENGAN HARGA ===")

for col in df.columns:
    if any(k in col.lower() for k in ["price", "cost", "amount"]):
        print(col)

spark.stop()
