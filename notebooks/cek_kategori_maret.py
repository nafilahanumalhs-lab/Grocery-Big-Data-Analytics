from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Analisis-Kategori-Maret") \
    .getOrCreate()

df = spark.read.parquet(
    "hdfs://namenode:8020/grocery/processed/sales_enriched_parquet"
)

hasil = (
    df.withColumn(
        "tanggal",
        F.to_timestamp("SalesDate", "yyyy-MM-dd HH:mm:ss.SSS")
    )
    .filter(F.col("tanggal").isNotNull())
    .filter(F.month("tanggal") == 3)
    .groupBy("CategoryName")
    .agg(
        F.count("*").alias("jumlah_transaksi"),
        F.sum("Quantity").alias("total_quantity")
    )
    .orderBy(F.desc("total_quantity"))
)

hasil.show(20, truncate=False)
spark.stop()
