
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Validate-MapReduce-Results")
    .master("local[2]")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .getOrCreate()
)

path = "hdfs://namenode:8020/grocery/output/mapreduce_product_quantity/part-00000"

# Membaca hasil MapReduce dari HDFS
df_raw = spark.read.text(path)

# Memisahkan ProductID dan TotalQuantity
df = (
    df_raw
    .withColumn("columns", F.split(F.col("value"), "\t"))
    .select(
        F.col("columns").getItem(0).cast("int").alias("ProductID"),
        F.col("columns").getItem(1).cast("long").alias("TotalQuantity")
    )
)

print("Jumlah produk:", df.count())
print("Jumlah ProductID unik:", df.select("ProductID").distinct().count())
print("Total seluruh kuantitas:", df.agg(F.sum("TotalQuantity")).first()[0])

print("Hasil MapReduce:")
df.orderBy("ProductID").show(10, truncate=False)

spark.stop()
