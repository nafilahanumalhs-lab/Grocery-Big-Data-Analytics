
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

spark = (
    SparkSession.builder
    .appName("Grocery-Kafka-Continuous-Streaming-Cassandra")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Schema pesan JSON dari Kafka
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

# Membaca pesan baru dari Kafka
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "grocery-sales")
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", "1000")
    .load()
)

# Parsing JSON dan mengambil metadata Kafka
parsed = (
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
)

# Konversi tipe data transaksi
transactions = (
    parsed.select(
        F.col("SalesID").cast("long").alias("sales_id"),
        F.col("SalesPersonID").cast("int").alias("salesperson_id"),
        F.col("CustomerID").cast("int").alias("customer_id"),
        F.col("ProductID").cast("string").alias("product_id"),
        F.col("Quantity").cast("int").alias("quantity"),
        F.col("Discount").cast("double").alias("discount"),
        F.col("TotalPrice").cast("double").alias("total_price"),
        F.to_timestamp(
            F.col("SalesDate"),
            "yyyy-MM-dd HH:mm:ss.SSS"
        ).alias("sales_date"),
        F.col("TransactionNumber").alias("transaction_number"),
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp"
    )
)

# Proses 1: Menyimpan transaksi ke Cassandra
def write_transactions(batch_df, batch_id):
    valid_df = batch_df.filter(
        F.col("sales_id").isNotNull()
    )

    jumlah = valid_df.count()

    if jumlah > 0:
        (
            valid_df.write
            .format("org.apache.spark.sql.cassandra")
            .options(
                table="sales_transactions",
                keyspace="grocery"
            )
            .mode("append")
            .save()
        )

    print(f"Transaksi - Batch {batch_id}: {jumlah} baris")


raw_query = (
    transactions.writeStream
    .foreachBatch(write_transactions)
    .option(
        "checkpointLocation",
        "hdfs://namenode:8020/grocery/checkpoints/continuous_cassandra_transactions_v1"
    )
    .trigger(processingTime="5 seconds")
    .start()
)

# Proses 2: Agregasi window satu menit berdasarkan produk
windowed = (
    parsed
    .withWatermark("kafka_timestamp", "2 minutes")
    .filter(
        F.col("kafka_timestamp").isNotNull()
        & F.col("ProductID").isNotNull()
        & F.col("Quantity").cast("long").isNotNull()
    )
    .groupBy(
        F.window(F.col("kafka_timestamp"), "1 minute"),
        F.col("ProductID").cast("string").alias("product_id")
    )
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum(
            F.col("Quantity").cast("long")
        ).alias("total_quantity")
    )
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "product_id",
        "transaction_count",
        "total_quantity"
    )
)

# Menyimpan agregasi window ke Cassandra
def write_window_summary(batch_df, batch_id):
    jumlah = batch_df.count()

    if jumlah > 0:
        (
            batch_df.write
            .format("org.apache.spark.sql.cassandra")
            .options(
                table="sales_window_summary",
                keyspace="grocery"
            )
            .mode("append")
            .save()
        )

    print(f"Agregasi window - Batch {batch_id}: {jumlah} baris")


window_query = (
    windowed.writeStream
    .outputMode("update")
    .foreachBatch(write_window_summary)
    .option(
        "checkpointLocation",
        "hdfs://namenode:8020/grocery/checkpoints/continuous_cassandra_window_v1"
    )
    .trigger(processingTime="5 seconds")
    .start()
)

print("Continuous streaming aktif.")
print("Tekan Ctrl+C untuk menghentikan streaming.")

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("Streaming dihentikan.")
finally:
    for query in spark.streams.active:
        query.stop()
    spark.stop()
