from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Inspect-All-Grocery-Datasets") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

datasets = [
    "categories",
    "cities",
    "countries",
    "customers",
    "employees",
    "products",
    "sales"
]

base_path = "hdfs://namenode:8020/grocery/raw/"

for name in datasets:
    print("\n" + "=" * 70)
    print(f"DATASET: {name.upper()}")
    print("=" * 70)

    df = spark.read \
        .option("header", True) \
        .option("inferSchema", True) \
        .csv(base_path + name + ".csv")

    # Jumlah baris dan kolom
    total_rows = df.count()
    total_columns = len(df.columns)

    print(f"\nJumlah baris  : {total_rows:,}")
    print(f"Jumlah kolom  : {total_columns}")

    # Struktur kolom dan tipe data
    print("\n=== STRUKTUR KOLOM ===")
    for field in df.schema.fields:
        print(f"{field.name}: {field.dataType}")

    # Contoh data
    print("\n=== 5 CONTOH RECORD ===")
    df.show(5, truncate=False, vertical=False)

    # Pemeriksaan nilai NULL dan kosong
    print("\n=== NILAI NULL/KOSONG PER KOLOM ===")

    null_counts = df.agg(*[
        F.sum(
            F.when(
                F.col(c).isNull() |
                (F.trim(F.col(c).cast("string")) == ""),
                1
            ).otherwise(0)
        ).alias(c)
        for c in df.columns
    ])

    null_counts.show(truncate=False)

spark.stop()
