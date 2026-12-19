
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Validate-Raw-Quantity")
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

result = df.select(
    F.count("*").alias("total_records"),
    F.sum(F.col("Quantity").cast("long")).alias("total_quantity"),
    F.countDistinct("ProductID").alias("unique_products")
)

result.show(truncate=False)

spark.stop()
