
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

spark = (
    SparkSession.builder
    .appName("Grocery-Kafka-to-Cassandra")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Semua nilai JSON dibaca sebagai string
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

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "grocery-sales")
    .option("startingOffsets", "earliest")
    .load()
)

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

# Konversi tipe data secara eksplisit
cassandra_df = parsed.select(
    F.col("SalesID").cast("long").alias("sales_id"),
    F.col("SalesPersonID").cast("int").alias("salesperson_id"),
    F.col("CustomerID").cast("int").alias("customer_id"),
    F.col("ProductID").cast("string").alias("product_id"),
    F.col("Quantity").cast("int").alias("quantity"),
    F.col("Discount").cast("double").alias("discount"),
    F.col("TotalPrice").cast("double").alias("total_price"),
    F.to_timestamp(
        "SalesDate", "yyyy-MM-dd HH:mm:ss.SSS"
    ).alias("sales_date"),
    F.col("TransactionNumber").alias("transaction_number"),
    F.col("kafka_topic"),
    F.col("kafka_partition"),
    F.col("kafka_offset"),
    F.col("kafka_timestamp")
)

def write_to_cassandra(batch_df, batch_id):
    # Pastikan primary key tersedia
    valid_df = batch_df.filter(
        F.col("sales_id").isNotNull()
    )

    jumlah_total = batch_df.count()
    jumlah_valid = valid_df.count()
    jumlah_invalid = jumlah_total - jumlah_valid

    print(
        f"Batch {batch_id}: total={jumlah_total}, "
        f"valid={jumlah_valid}, invalid={jumlah_invalid}"
    )

    if jumlah_valid > 0:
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

