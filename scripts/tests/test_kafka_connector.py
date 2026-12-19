
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Test-Kafka-Structured-Streaming")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Spark version:", spark.version)

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "grocery-sales")
    .option("startingOffsets", "earliest")
    .load()
)

print("Kafka Connector berhasil dimuat.")
kafka_df.printSchema()

query = (
    kafka_df.selectExpr("CAST(value AS STRING) AS message")
    .writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .trigger(once=True)
    .start()
)

query.awaitTermination()
spark.stop()
