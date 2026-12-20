
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Cek-Label-Sumbu-Y") \
    .getOrCreate()

df = spark.read.parquet(
    "hdfs://namenode:8020/grocery/processed/sales_enriched_parquet"
)

# 1. TOP 10 PRODUK TERLARIS
print("\n=== LABEL SUMBU Y: TOP 10 PRODUK ===")

top_products = df.groupBy("ProductID", "ProductName").agg(
    F.sum("Quantity").alias("Total_Kuantitas")
).orderBy(
    F.desc("Total_Kuantitas")
).limit(10)

top_products.show(10, truncate=False)

# 2. PERINGKAT KATEGORI PRODUK
print("\n=== LABEL SUMBU Y: KATEGORI PRODUK ===")

top_categories = df.groupBy("CategoryName").agg(
    F.sum("Quantity").alias("Total_Kuantitas")
).orderBy(
    F.desc("Total_Kuantitas")
)

top_categories.show(20, truncate=False)

spark.stop()

