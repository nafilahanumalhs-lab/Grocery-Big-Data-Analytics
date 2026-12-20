from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Monthly-Estimated-Sales") \
    .getOrCreate()

df = spark.read.parquet(
    "hdfs://namenode:8020/grocery/processed/sales_enriched_parquet"
)

# Menggunakan transaksi dengan tanggal valid
df = df.filter(F.col("SalesDateParsed").isNotNull())

# Menghitung estimasi penjualan
df = df.withColumn(
    "GrossSales",
    F.col("Price") * F.col("Quantity")
).withColumn(
    "EstimatedNetSales",
    F.col("Price") * F.col("Quantity") * (1 - F.col("Discount"))
)

# Agregasi bulanan
monthly = df.groupBy(
    F.date_format("SalesDateParsed", "yyyy-MM").alias("Bulan")
).agg(
    F.count("SalesID").alias("Jumlah_Transaksi"),
    F.sum("Quantity").alias("Total_Kuantitas"),
    F.sum("GrossSales").alias("Penjualan_Sebelum_Diskon"),
    F.sum("GrossSales").alias("Total_Sebelum_Diskon"),
    F.sum(F.col("GrossSales") - F.col("EstimatedNetSales")).alias("Nilai_Diskon"),
    F.sum("EstimatedNetSales").alias("Estimasi_Penjualan_Setelah_Diskon")
).orderBy("Bulan")

print("\n=== TREN ESTIMASI PENJUALAN BULANAN ===")

monthly.select(
    "Bulan",
    "Jumlah_Transaksi",
    "Total_Kuantitas",
    F.round("Total_Sebelum_Diskon", 2).alias("Sebelum_Diskon"),
    F.round("Nilai_Diskon", 2).alias("Nilai_Diskon"),
    F.round("Estimasi_Penjualan_Setelah_Diskon", 2).alias("Setelah_Diskon")
).show(20, truncate=False)

# Menyimpan hasil untuk visualisasi
monthly.coalesce(1).write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("/workspace/reports/monthly_estimated_sales")

spark.stop()
