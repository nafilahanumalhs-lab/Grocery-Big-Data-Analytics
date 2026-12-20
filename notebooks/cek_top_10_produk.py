
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("Cek-Top-10-Produk") \
    .getOrCreate()

# Membaca data transaksi dari HDFS
df = spark.read.parquet(
    "hdfs://namenode:8020/grocery/processed/sales_enriched_parquet"
)

# Menghitung total kuantitas setiap produk
top_products = df.groupBy(
    "ProductID", "ProductName"
).agg(
    F.sum("Quantity").alias("Total_Kuantitas")
)

# Mengurutkan dan memberi peringkat
window = Window.orderBy(F.desc("Total_Kuantitas"))

result = top_products.withColumn(
    "Peringkat",
    F.row_number().over(window)
).orderBy("Peringkat").limit(10)

# Menampilkan hasil
print("\n=== TOP 10 PRODUK TERLARIS ===")

result.select(
    "Peringkat",
    "ProductID",
    "ProductName",
    "Total_Kuantitas"
).show(10, truncate=False)

spark.stop()
