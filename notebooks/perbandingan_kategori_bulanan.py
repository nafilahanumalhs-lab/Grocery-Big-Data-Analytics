from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Perbandingan-Kategori-Bulanan") \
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
    .withColumn("bulan", F.date_format("tanggal", "yyyy-MM"))
    .groupBy("bulan", "CategoryName")
    .agg(F.sum("Quantity").alias("total_quantity"))
    .orderBy("bulan", F.desc("total_quantity"))
)

hasil.show(100, truncate=False)
spark.stop()
