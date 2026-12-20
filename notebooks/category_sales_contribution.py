from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("Category-Sales-Contribution") \
    .getOrCreate()

df = spark.read.parquet(
    "hdfs://namenode:8020/grocery/processed/sales_enriched_parquet"
)

# Memilih transaksi dengan tanggal valid
df = df.filter(F.col("SalesDateParsed").isNotNull())

# Menghitung estimasi penjualan
df = df.withColumn(
    "EstimasiPenjualan",
    F.col("Price") * F.col("Quantity") * (1 - F.col("Discount"))
).withColumn(
    "Bulan",
    F.date_format("SalesDateParsed", "yyyy-MM")
)

# Agregasi berdasarkan bulan dan kategori
category_sales = df.groupBy(
    "Bulan", "CategoryName"
).agg(
    F.sum("EstimasiPenjualan").alias("PenjualanKategori")
)

# Total penjualan setiap bulan
window_month = Window.partitionBy("Bulan")

result = category_sales.withColumn(
    "TotalPenjualanBulanan",
    F.sum("PenjualanKategori").over(window_month)
).withColumn(
    "KontribusiPersen",
    F.col("PenjualanKategori") /
    F.col("TotalPenjualanBulanan") * 100
)

result = result.orderBy(
    "Bulan",
    F.desc("KontribusiPersen")
)

print("\n=== KONTRIBUSI KATEGORI TERHADAP PENJUALAN BULANAN ===")

result.select(
    "Bulan",
    "CategoryName",
    F.round("PenjualanKategori", 2).alias("PenjualanKategori"),
    F.round("KontribusiPersen", 2).alias("KontribusiPersen")
).show(100, truncate=False)

# Menyimpan hasil
result.select(
    "Bulan",
    "CategoryName",
    "PenjualanKategori",
    "KontribusiPersen"
).coalesce(1).write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("/workspace/reports/category_sales_contribution")

spark.stop()
