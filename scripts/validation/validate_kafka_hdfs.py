
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Validasi-Kafka-HDFS")
    .master("local[2]")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

path = "hdfs://namenode:8020/grocery/streaming/kafka_sales_parquet"

df = spark.read.parquet(path)

print("Jumlah transaksi tersimpan:", df.count())
print("Jumlah kolom:", len(df.columns))

df.printSchema()

df.select(
    "SalesID",
    "ProductID",
    "Quantity",
    "Discount",
    "SalesDate"
).show(10, truncate=False)

spark.stop()
