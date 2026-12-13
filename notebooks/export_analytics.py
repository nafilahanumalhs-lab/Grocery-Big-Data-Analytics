
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Export-Grocery-Analytics")
    .master("local[2]")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

datasets = {
    "monthly_sales": "/grocery/analytics/monthly_sales",
    "top_products": "/grocery/analytics/top_products",
    "category_performance": "/grocery/analytics/category_performance"
}

for name, hdfs_path in datasets.items():
    df = spark.read.parquet("hdfs://namenode:8020" + hdfs_path)

    output_path = f"file:///workspace/reports/visualisasi/{name}"

    df.coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(output_path)

    print(f"{name}: {df.count()} baris berhasil diekspor")

spark.stop()
