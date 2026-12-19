
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType
)

spark = (
    SparkSession.builder
    .appName("Grocery-Kafka-to-HDFS")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Skema JSON transaksi
schema = StructType([
    StructField("SalesID", StringType(), True),
    StructField("SalesPersonID", StringType(), True),
    StructField("CustomerID", StringType(), True),
    StructField("ProductID", StringType(), True),
    StructField("Quantity", StringType(), True),
    StructField("Discount", StringType(), True),
    StructField("TotalPrice", StringType(), True),
    StructField("SalesDate", StringType(), True),
    StructField("TransactionNumber", StringType(), True)
])

# Membaca data dari Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "grocery-sales")
    .option("startingOffsets", "earliest")
    .load()
)

# Mengubah JSON menjadi kolom terstruktur
parsed_df = (
    kafka_df
    .select(
        F.from_json(
            F.col("value").cast("string"),
            schema
        ).alias("data"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("KafkaTimestamp")
    )
    .select(
        "data.*",
        "topic",
        "partition",
        "offset",
        "KafkaTimestamp"
    )
)

# Transformasi tipe data
processed_df = (
    parsed_df
    .withColumn("SalesID", F.col("SalesID").cast("long"))
    .withColumn("SalesPersonID", F.col("SalesPersonID").cast("integer"))
    .withColumn("CustomerID", F.col("CustomerID").cast("integer"))
    .withColumn("ProductID", F.col("ProductID").cast("integer"))
    .withColumn("Quantity", F.col("Quantity").cast("integer"))
    .withColumn("Discount", F.col("Discount").cast("double"))
    .withColumn("TotalPrice", F.col("TotalPrice").cast("double"))
    .withColumn(
        "SalesDate",
        F.to_timestamp(
            "SalesDate",
            "yyyy-MM-dd HH:mm:ss.SSS"
        )
    )
)

# Menyimpan hasil streaming ke HDFS sebagai Parquet
query = (
    processed_df.writeStream
    .format("parquet")
    .outputMode("append")
    .option(
        "path",
        "hdfs://namenode:8020/grocery/streaming/kafka_sales_parquet"
    )
    .option(
        "checkpointLocation",
        "hdfs://namenode:8020/grocery/checkpoints/kafka_sales"
    )
    .trigger(once=True)
    .start()
)

query.awaitTermination()

print("Streaming selesai.")
print("Data tersimpan di HDFS:")
print("/grocery/streaming/kafka_sales_parquet")

spark.stop()
