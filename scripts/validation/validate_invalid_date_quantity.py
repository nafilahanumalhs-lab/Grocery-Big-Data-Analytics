from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Validate-Invalid-Date-Quantity")
    .master("local[2]")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .getOrCreate()
)

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv("hdfs://namenode:8020/grocery/raw/sales.csv")
)

df = (
    df
    .withColumn(
        "SalesDateParsed",
        F.to_timestamp("SalesDate", "yyyy-MM-dd HH:mm:ss.SSS")
    )
    .withColumn("QuantityInt", F.col("Quantity").cast("long"))
)

df.agg(
    F.sum("QuantityInt").alias("total_quantity"),
    F.sum(
        F.when(
            F.col("SalesDateParsed").isNull(),
            F.col("QuantityInt")
        ).otherwise(0)
    ).alias("invalid_date_quantity"),
    F.sum(
        F.when(
            F.col("SalesDateParsed").isNotNull(),
            F.col("QuantityInt")
        ).otherwise(0)
    ).alias("valid_date_quantity"),
    F.count(
        F.when(F.col("SalesDateParsed").isNull(), 1)
    ).alias("invalid_date_records")
).show(truncate=False)

spark.stop()