# Grocery Big Data Analytics

Proyek ini merupakan implementasi Big Data Analytics untuk menganalisis data transaksi penjualan grocery menggunakan teknologi Big Data terdistribusi. Proyek dikembangkan sebagai bagian dari UAS Analisis Big Data.

## 1. Deskripsi Proyek

Grocery Big Data Analytics bertujuan untuk mengolah dan menganalisis data transaksi penjualan dalam jumlah besar guna menghasilkan informasi yang dapat mendukung pengambilan keputusan bisnis.

Dataset yang digunakan memiliki lebih dari 6,7 juta baris transaksi. Pengolahan dilakukan menggunakan ekosistem Big Data yang terdiri dari Hadoop, MapReduce, Apache Spark, Apache Kafka, dan Apache Cassandra.

Analisis difokuskan pada:
- Tren penjualan berdasarkan periode waktu.
- Produk dengan jumlah penjualan tertinggi.
- Performa penjualan berdasarkan kategori produk.
- Validasi dan pemeriksaan kualitas data.
- Pemrosesan data streaming menggunakan Kafka dan penyimpanan menggunakan Cassandra.

## 2. Teknologi yang Digunakan

| Teknologi | Fungsi |
|---|---|
| Python | Bahasa pemrograman untuk pengolahan dan analisis data |
| Docker Compose | Menjalankan lingkungan Big Data dalam container |
| Hadoop HDFS | Penyimpanan data terdistribusi |
| Hadoop MapReduce | Pengolahan data secara terdistribusi |
| Apache Spark | Pemrosesan dan analisis data berskala besar |
| Apache Kafka | Pengiriman data secara streaming |
| Apache Cassandra | Penyimpanan data hasil streaming |
| Jupyter Notebook | Dokumentasi dan eksekusi tahapan analisis |
| Matplotlib | Visualisasi hasil analisis |

## 3. Arsitektur Sistem

Sistem dibangun menggunakan beberapa komponen yang saling terintegrasi:

1. **Data Source**: Dataset transaksi grocery dalam format CSV.
2. **Data Storage**: Hadoop HDFS digunakan untuk menyimpan data.
3. **Batch Processing**: MapReduce dan Apache Spark digunakan untuk pengolahan data secara batch.
4. **Stream Processing**: Apache Kafka digunakan untuk mengirimkan data transaksi secara streaming.
5. **NoSQL Database**: Apache Cassandra digunakan untuk menyimpan hasil pemrosesan streaming.
6. **Analytics and Visualization**: Hasil pengolahan digunakan untuk analisis dan visualisasi.

## 4. Dataset

Dataset yang digunakan berasal dari Kaggle:

- **Nama dataset:** Grocery Sales Dataset
- **Sumber:** https://www.kaggle.com/datasets/andrexibiza/grocery-sales-dataset
- **Lisensi:** CC0-1.0
- **Format:** CSV
- **Jumlah file:** 7 file
- **Jumlah transaksi:** 6.758.125 baris pada `sales.csv`

Dataset terdiri dari tabel:
- `sales.csv`
- `products.csv`
- `categories.csv`
- `customers.csv`
- `employees.csv`
- `cities.csv`
- `countries.csv`

**Catatan:** Dataset mentah tidak disertakan dalam repository karena ukuran file yang besar. Unduh dataset dari sumber Kaggle dan letakkan seluruh file CSV pada folder `data/raw/`.

## 5. Struktur Repository

```text
Grocery-Big-Data-Analytics/
│
├── docker-compose.yml
├── README.md
├── .gitignore
│
├── config/
│   └── hadoop/
│       └── hadoop.env.example
│
├── data/
│   └── raw/
│
├── jobs/
│   ├── mapreduce/
│   │   ├── mapper.py
│   │   └── reducer.py
│   │
│   ├── spark/
│   │   └── spark_processing.py
│   │
│   └── kafka/
│       ├── continuous_kafka_producer.py
│       ├── kafka_to_cassandra.py
│       └── kafka_to_hdfs.py
│
├── notebooks/
│   ├── 01_Audit_Dataset.ipynb
│   ├── 02_Hadoop_MapReduce.ipynb
│   ├── 03_Spark_Data_Processing.ipynb
│   ├── 04_Kafka_Producer.ipynb
│   ├── 05_Kafka_Cassandra.ipynb
│   └── 06_Dashboard_Visualization.ipynb
│
├── scripts/
│   ├── tests/
│   └── validation/
│
├── reports/
│   └── figures/
│
└── docs/
```

Struktur di atas merupakan gambaran pengelompokan file berdasarkan fungsinya. Nama dan lokasi file harus disesuaikan dengan struktur aktual repository.

## 6. Persyaratan Sistem

Sebelum menjalankan proyek, pastikan perangkat telah memiliki:

- Windows 10/11 atau sistem operasi yang mendukung Docker.
- Docker Desktop.
- Docker Compose.
- Python.
- Jupyter Notebook atau JupyterLab.
- Git (opsional, untuk mengunduh repository).

Pastikan Docker Desktop sudah berjalan sebelum menjalankan perintah Docker Compose.

## 7. Cara Menjalankan Proyek

### A. Clone Repository

Jika menggunakan Git:

```bash
git clone https://github.com/nafilahanumalhs-lab/Grocery-Big-Data-Analytics.git
```

Masuk ke folder proyek:

```bash
cd Grocery-Big-Data-Analytics
```

Jika repository sudah diunduh secara manual, buka terminal pada folder utama proyek.

### B. Menyiapkan Dataset

Unduh dataset dari Kaggle:

https://www.kaggle.com/datasets/andrexibiza/grocery-sales-dataset

Letakkan seluruh file CSV ke dalam folder:

```text
data/raw/
```

Pastikan file `sales.csv` dan enam file pendukung lainnya tersedia.

### C. Menyiapkan Konfigurasi Hadoop

Pastikan file konfigurasi Hadoop tersedia sesuai referensi pada `docker-compose.yml`.

Jika menggunakan file konfigurasi lokal yang tidak diunggah ke GitHub, buat file `hadoop.env` berdasarkan `hadoop.env.example`.

Jangan memasukkan password, token, atau informasi rahasia ke repository publik.

### D. Menjalankan Container

Jalankan seluruh layanan menggunakan Docker Compose:

```bash
docker compose up -d --build
```

Perintah tersebut akan membangun image yang diperlukan dan menjalankan container di latar belakang.

### E. Memeriksa Status Container

```bash
docker compose ps
```

Pastikan layanan yang dibutuhkan berada dalam kondisi `running` atau `Up`.

Untuk melihat seluruh layanan yang didefinisikan:

```bash
docker compose config --services
```

### F. Melihat Log Container

Melihat log seluruh layanan:

```bash
docker compose logs
```

Melihat log secara langsung:

```bash
docker compose logs -f
```

Melihat log layanan tertentu:

```bash
docker compose logs namenode
docker compose logs datanode
docker compose logs resourcemanager
docker compose logs nodemanager
docker compose logs kafka
docker compose logs cassandra
```

Nama layanan Spark mengikuti konfigurasi yang digunakan pada `docker-compose.yml`.

## 8. Memeriksa Komponen Big Data

### A. Hadoop HDFS

Memeriksa status DataNode:

```bash
docker compose exec namenode hdfs dfsadmin -report
```

Memeriksa direktori HDFS:

```bash
docker compose exec namenode hdfs dfs -ls /
```

Memeriksa direktori proyek:

```bash
docker compose exec namenode hdfs dfs -ls /grocery
```

### B. Apache Kafka

Memeriksa daftar topik Kafka:

```bash
docker compose exec kafka kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Memeriksa detail topik transaksi:

```bash
docker compose exec kafka kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic grocery-sales
```

Perintah ini menggunakan alamat broker internal container. Jika listener Kafka pada konfigurasi berbeda, sesuaikan alamat bootstrap server.

### C. Apache Cassandra

Memeriksa koneksi Cassandra:

```bash
docker compose exec cassandra cqlsh
```

Setelah masuk ke CQL Shell, jalankan:

```sql
DESCRIBE KEYSPACES;

USE grocery;

DESCRIBE TABLES;

SELECT * FROM sales_transactions LIMIT 10;
```

Untuk keluar:

```sql
EXIT;
```

## 9. Menjalankan Notebook

Notebook digunakan untuk menjalankan tahapan audit dataset, MapReduce, Spark, Kafka, Cassandra, dan visualisasi.

Buka folder proyek menggunakan Visual Studio Code atau Jupyter Notebook.

Jika JupyterLab sudah terpasang pada environment Python:

```bash
jupyter lab
```

Jalankan notebook sesuai urutan:

1. `01_Audit_Dataset.ipynb` — pemeriksaan kualitas dan struktur dataset.
2. `02_Hadoop_MapReduce.ipynb` — pengolahan data menggunakan Hadoop MapReduce.
3. `03_Spark_Data_Processing.ipynb` — transformasi dan analisis menggunakan Spark.
4. `04_Kafka_Producer.ipynb` — pengiriman data transaksi ke Kafka.
5. `05_Kafka_Cassandra.ipynb` — pemrosesan streaming dan penyimpanan ke Cassandra.
6. `06_Dashboard_Visualization.ipynb` — visualisasi hasil analisis.

Pastikan konfigurasi Docker, lokasi dataset, dan direktori skrip sudah sesuai sebelum menjalankan setiap notebook.

## 10. Hasil Analisis

Hasil pengolahan data menghasilkan beberapa informasi utama:

- Total kuantitas penjualan berdasarkan produk.
- Tren penjualan bulanan.
- Sepuluh produk dengan jumlah penjualan tertinggi.
- Performa penjualan berdasarkan kategori produk.
- Hasil audit kualitas dataset.
- Data transaksi yang diproses melalui pipeline streaming.

Beberapa temuan dari analisis:

| Indikator | Hasil |
|---|---:|
| Total transaksi pada dataset | 6.758.125 |
| Jumlah ProductID pada hasil MapReduce | 452 |
| Total kuantitas penjualan | 87.882.708 |
| Kategori dengan kuantitas tertinggi | Confections |
| Produk dengan kuantitas tertinggi | Yoghurt Tubes |
| Bulan dengan jumlah transaksi tertinggi | Maret 2018 |

Hasil visualisasi disimpan pada folder `reports/figures/`.

## 11. Dashboard dan Monitoring

Beberapa layanan menyediakan halaman monitoring melalui browser:

| Komponen | Alamat |
|---|---|
| Hadoop NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Spark Master UI | http://localhost:8080 |

Alamat Spark UI mengikuti port mapping pada `docker-compose.yml`.

## 12. Menghentikan Proyek

Untuk menghentikan container:

```bash
docker compose stop
```

Untuk menghentikan sekaligus menghapus container dan network yang dibuat Compose:

```bash
docker compose down
```

Untuk menghapus container beserta volume yang dikelola Compose:

```bash
docker compose down -v
```

**Perhatian:** Perintah terakhir dapat menghapus data persisten yang disimpan dalam volume Docker. Gunakan hanya jika data tersebut memang tidak diperlukan lagi.

## 13. Pemeriksaan Akhir Proyek

Gunakan perintah berikut untuk memeriksa konfigurasi dan status proyek:

```bash
# Memeriksa konfigurasi Docker Compose
docker compose config

# Melihat daftar layanan
docker compose config --services

# Melihat status container
docker compose ps

# Melihat penggunaan resource container
docker stats --no-stream

# Memeriksa status HDFS
docker compose exec namenode hdfs dfsadmin -report

# Memeriksa direktori hasil pengolahan HDFS
docker compose exec namenode hdfs dfs -ls /grocery/analytics
```

---

## Author

Berlianti Debby Maharani (23031554006)
Nafila Hanum Al Hasaniy (23031554109)
Siti Muftiah Ummatun (23031554162)
Nurma Aulia Azizah (23031554183)

Project: Grocery Big Data Analytics  
Course: Analisis Big Data  
Project Type: UAS

## License

Dataset yang digunakan berasal dari Kaggle dengan lisensi CC0-1.0. Lisensi dataset tidak otomatis menjadi lisensi untuk seluruh kode dan dokumentasi dalam repository ini.
