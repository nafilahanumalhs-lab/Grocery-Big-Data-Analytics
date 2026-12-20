from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Analisis-Aktivitas-Harian-Maret") \
    .getOrCreate()

df = spark.read.parquet(
    "hdfs://namenode:8020/grocery/processed/sales_enriched_parquet"
)

print("\n=== STRUKTUR DATA ===")
df.printSchema()

data = (
    df.withColumn(
        "tanggal",
        F.to_timestamp("SalesDate", "yyyy-MM-dd HH:mm:ss.SSS")
    )
    .filter(F.col("tanggal").isNotNull())
    .filter(
        (F.year("tanggal") == 2018) &
        (F.month("tanggal") == 3)
    )
)

harian = (
    data.groupBy(F.to_date("tanggal").alias("tanggal"))
    .agg(
        F.count("*").alias("jumlah_transaksi"),
        F.sum("Quantity").alias("total_quantity")
    )
    .orderBy(F.desc("jumlah_transaksi"))
)

print("\n=== AKTIVITAS HARIAN MARET 2018 ===")
harian.show(31, truncate=False)

spark.stop()
