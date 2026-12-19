cleaning_code = r'''

# =====================================================
# DATA CLEANING DAN VALIDASI
# =====================================================

# Mengubah SalesDate menjadi tipe Date
sales_clean = (
    sales
    .withColumn(
        "SalesDateParsed",
        F.to_date(F.col("SalesDate"), "yyyy-MM-dd")
    )
)

# Statistik dasar transaksi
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
print("Total transaksi       :", total_rows)
print("Tanggal kosong/invalid:", missing_date)
print("Quantity invalid      :", invalid_quantity)
print("Discount invalid      :", invalid_discount)
print("SalesID kosong        :", missing_sales_id)
print("SalesID duplikat      :", duplicate_sales_id)
print("TotalPrice bernilai 0 :", zero_total_price)

# Ringkasan statistik
sales_clean.select(
    "Quantity", "Discount", "TotalPrice"
).describe().show()

# Mempertahankan seluruh transaksi.
# Tanggal kosong tidak dihapus, tetapi tidak digunakan
# dalam analisis tren waktu.
sales_clean.createOrReplaceTempView("sales_clean")

print("Cleaning dan validasi selesai.")
'''

    with SPARK_SCRIPT.open("a", encoding="utf-8") as f:
        f.write(cleaning_code)

    print("Kode cleaning berhasil ditambahkan.")