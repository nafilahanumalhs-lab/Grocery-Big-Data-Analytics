
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

spark = (
    SparkSession.builder
    .appName("Grocery-Big-Data-Processing")
    .master("local[2]")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Lokasi data mentah di HDFS
RAW = "hdfs://namenode:8020/grocery/raw"

# Skema tabel sales
sales_schema = StructType([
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

# Skema tabel products
products_schema = StructType([
    StructField("ProductID", IntegerType(), True),
    StructField("ProductName", StringType(), True),
    StructField("Price", DoubleType(), True),
    StructField("CategoryID", IntegerType(), True),
    StructField("Class", StringType(), True),
    StructField("ModifyDate", StringType(), True),
    StructField("Resistant", StringType(), True),
    StructField("IsAllergic", StringType(), True),
    StructField("VitalityDays", IntegerType(), True)
])

# Skema tabel categories
categories_schema = StructType([
    StructField("CategoryID", IntegerType(), True),
    StructField("CategoryName", StringType(), True)
])

# Skema tabel customers
customers_schema = StructType([
    StructField("CustomerID", IntegerType(), True),
    StructField("FirstName", StringType(), True),
    StructField("MiddleInitial", StringType(), True),
    StructField("LastName", StringType(), True),
    StructField("CityID", IntegerType(), True),
    StructField("Address", StringType(), True)
])

# Skema tabel employees
employees_schema = StructType([
    StructField("EmployeeID", IntegerType(), True),
    StructField("FirstName", StringType(), True),
    StructField("MiddleInitial", StringType(), True),
    StructField("LastName", StringType(), True),
    StructField("BirthDate", StringType(), True),
    StructField("Gender", StringType(), True),
    StructField("CityID", IntegerType(), True),
    StructField("HireDate", StringType(), True)
])

# Skema tabel cities
cities_schema = StructType([
    StructField("CityID", IntegerType(), True),
    StructField("CityName", StringType(), True),
    StructField("Zipcode", StringType(), True),
    StructField("CountryID", IntegerType(), True)
])

# Skema tabel countries
countries_schema = StructType([
    StructField("CountryID", IntegerType(), True),
    StructField("CountryName", StringType(), True),
    StructField("CountryCode", StringType(), True)
])

# Membaca seluruh tabel
sales = (
    spark.read.option("header", True)
    .schema(sales_schema)
    .csv(f"{RAW}/sales.csv")
)

products = (
    spark.read.option("header", True)
    .schema(products_schema)
    .csv(f"{RAW}/products.csv")
)

categories = (
    spark.read.option("header", True)
    .schema(categories_schema)
    .csv(f"{RAW}/categories.csv")
)

customers = (
    spark.read.option("header", True)
    .schema(customers_schema)
    .csv(f"{RAW}/customers.csv")
)

employees = (
    spark.read.option("header", True)
    .schema(employees_schema)
    .csv(f"{RAW}/employees.csv")
)

cities = (
    spark.read.option("header", True)
    .schema(cities_schema)
    .csv(f"{RAW}/cities.csv")
)

countries = (
    spark.read.option("header", True)
    .schema(countries_schema)
    .csv(f"{RAW}/countries.csv")
)

print("Spark version:", spark.version)
print("Seluruh tabel berhasil didefinisikan.")


# =====================================================


# =====================================================
# DATA CLEANING DAN VALIDASI
# =====================================================

# Parsing tanggal dengan format timestamp
sales_clean = sales.withColumn(
    "SalesDateParsed",
    F.to_timestamp(
        F.col("SalesDate"),
        "yyyy-MM-dd HH:mm:ss.SSS"
    )
)

# Validasi jumlah transaksi
total_rows = sales_clean.count()

missing_date = sales_clean.filter(
    F.col("SalesDateParsed").isNull()
).count()

invalid_quantity = sales_clean.filter(
    F.col("Quantity").isNull() | (F.col("Quantity") <= 0)
).count()

invalid_discount = sales_clean.filter(
    F.col("Discount").isNull() |
    (F.col("Discount") < 0) |
    (F.col("Discount") > 0.2)
).count()

missing_sales_id = sales_clean.filter(
    F.col("SalesID").isNull()
).count()

duplicate_sales_id = (
    sales_clean.groupBy("SalesID")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

zero_total_price = sales_clean.filter(
    F.col("TotalPrice") == 0
).count()

print("\\n===== HASIL VALIDASI DATA =====")
print("Total transaksi        :", total_rows)
print("Tanggal kosong/invalid :", missing_date)
print("Quantity invalid       :", invalid_quantity)
print("Discount invalid       :", invalid_discount)
print("SalesID kosong         :", missing_sales_id)
print("SalesID duplikat       :", duplicate_sales_id)
print("TotalPrice bernilai 0  :", zero_total_price)

# Membuat temporary view
sales_clean.createOrReplaceTempView("sales_clean")

print("Cleaning dan validasi selesai.")


# =====================================================
# DATA INTEGRATION
# =====================================================

# Menggabungkan transaksi dengan produk
sales_products = sales_clean.join(
    products,
    on="ProductID",
    how="left"
)

# Menggabungkan hasilnya dengan kategori
sales_enriched = sales_products.join(
    categories,
    on="CategoryID",
    how="left"
)

# Memeriksa hasil integrasi
total_enriched = sales_enriched.count()

unmatched_product = sales_enriched.filter(
    F.col("ProductName").isNull()
).count()

unmatched_category = sales_enriched.filter(
    F.col("CategoryName").isNull()
).count()

print("\\n===== HASIL DATA INTEGRATION =====")
print("Total transaksi setelah join :", total_enriched)
print("Produk tidak ditemukan       :", unmatched_product)
print("Kategori tidak ditemukan     :", unmatched_category)

print("\\n===== CONTOH DATA TERINTEGRASI =====")

sales_enriched.select(
    "SalesID",
    "SalesDateParsed",
    "ProductID",
    "ProductName",
    "CategoryName",
    "Quantity",
    "Discount",
    "TotalPrice"
).show(10, truncate=False)

# =====================================================
# MENYIMPAN HASIL DALAM FORMAT PARQUET
# =====================================================

output_path = (
    "hdfs://namenode:8020/grocery/processed/"
    "sales_enriched_parquet"
)

sales_enriched.write \
    .mode("overwrite") \
    .parquet(output_path)

print("\\nData berhasil disimpan dalam format Parquet:")
print(output_path)




# =====================================================
# ANALISIS 1: TREN PENJUALAN BULANAN (SPARK SQL)
# =====================================================

sales_enriched.createOrReplaceTempView("sales_enriched")

monthly_sales = spark.sql("""
    SELECT
        DATE_FORMAT(SalesDateParsed, 'yyyy-MM') AS month,
        COUNT(DISTINCT TransactionNumber) AS total_transactions,
        SUM(Quantity) AS total_quantity
    FROM sales_enriched
    WHERE SalesDateParsed IS NOT NULL
    GROUP BY DATE_FORMAT(SalesDateParsed, 'yyyy-MM')
    ORDER BY month
""")

print("\\n===== ANALISIS 1: TREN PENJUALAN BULANAN =====")
monthly_sales.show(20, truncate=False)

monthly_sales.write.mode("overwrite").parquet(
    "hdfs://namenode:8020/grocery/analytics/monthly_sales"
)


# =====================================================
# ANALISIS 2: 10 PRODUK TERLARIS (DATAFRAME)
# =====================================================

top_products = (
    sales_enriched
    .groupBy("ProductID", "ProductName")
    .agg(
        F.sum("Quantity").alias("total_quantity"),
        F.countDistinct("TransactionNumber").alias("transaction_count")
    )
    .orderBy(F.desc("total_quantity"))
    .limit(10)
)

print("\\n===== ANALISIS 2: TOP 10 PRODUK TERLARIS =====")
top_products.show(10, truncate=False)

top_products.write.mode("overwrite").parquet(
    "hdfs://namenode:8020/grocery/analytics/top_products"
)


# =====================================================
# ANALISIS 3: PERFORMA KATEGORI (DATAFRAME)
# =====================================================

category_performance = (
    sales_enriched
    .groupBy("CategoryID", "CategoryName")
    .agg(
        F.sum("Quantity").alias("total_quantity"),
        F.countDistinct("TransactionNumber").alias("transaction_count")
    )
    .orderBy(F.desc("total_quantity"))
)

print("\\n===== ANALISIS 3: PERFORMA KATEGORI =====")
category_performance.show(20, truncate=False)

category_performance.write.mode("overwrite").parquet(
    "hdfs://namenode:8020/grocery/analytics/category_performance"
)

print("\\nSeluruh analisis berhasil disimpan ke HDFS dalam format Parquet.")

spark.stop()
