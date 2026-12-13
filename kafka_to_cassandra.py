
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, LongType,
    IntegerType, DoubleType, StringType
)

spark = (
    SparkSession.builder
    .appName("Grocery-Kafka-to-Cassandra")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("SalesID", LongType(), True),
    StructField("SalesPersonID", IntegerType(), True),
    StructField("CustomerID", IntegerType(), True),
    StructField("ProductID", IntegerType(), True),
    StructField("Quantity", IntegerType(), True),
    StructField("Discount", DoubleType(), True),
    StructField("TotalPrice", DoubleType(), True),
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

# Parsing JSON dan mengambil metadata Kafka
parsed_df = (
    kafka_df
    .select(
        F.from_json(
            F.col("value").cast("string"), schema
        ).alias("data"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp")
    )
    .select(
        "data.*",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp"
    )
    .withColumn(
        "SalesDate",
        F.to_timestamp("SalesDate", "yyyy-MM-dd HH:mm:ss.SSS")
    )
)

# Menyesuaikan kolom dengan tabel Cassandra
cassandra_df = parsed_df.select(
    F.col("SalesID").alias("sales_id"),
    F.col("SalesPersonID").alias("salesperson_id"),
    F.col("CustomerID").alias("customer_id"),
    F.col("ProductID").cast("string").alias("product_id"),
    F.col("Quantity").alias("quantity"),
    F.col("Discount").alias("discount"),
    F.col("TotalPrice").alias("total_price"),
    F.col("SalesDate").alias("sales_date"),
    F.col("TransactionNumber").alias("transaction_number"),
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp"
)

# Menulis setiap micro-batch ke Cassandra
def write_to_cassandra(batch_df, batch_id):
    jumlah = batch_df.count()

    if jumlah > 0:
        (
            batch_df.write
            .format("org.apache.spark.sql.cassandra")
            .options(
                table="sales_transactions",
                keyspace="grocery"
            )
            .mode("append")
            .save()
        )

    print(f"Batch {batch_id}: {jumlah} transaksi diproses.")

query = (
    cassandra_df.writeStream
    .foreachBatch(write_to_cassandra)
    .option(
        "checkpointLocation",
        "hdfs://namenode:8020/grocery/checkpoints/kafka_cassandra_v3"
    )
    .trigger(once=True)
    .start()
)

query.awaitTermination()

print("Streaming Kafka ke Cassandra selesai.")
spark.stop()
