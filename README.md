# Optimasi PySpark: Bucketing & Broadcast untuk Analisis Game

## Deskripsi Proyek

Proyek ini adalah sebuah pipeline *data engineering* yang dibangun menggunakan PySpark dan Docker. Tujuan utamanya adalah untuk menganalisis data statistik pertandingan game (dari file CSV) sambil mendemonstrasikan dan membandingkan teknik optimasi PySpark tingkat lanjut.

Fokus utamanya adalah pada strategi *join* untuk data skala besar:
1.  **Broadcast Join:** Untuk *join* antara tabel fakta yang besar dengan tabel dimensi yang kecil.
2.  **Bucket Join:** Untuk *join* antara beberapa tabel fakta besar (menggunakan `match_id`) untuk menghindari *shuffle* yang mahal.

Proyek ini juga membandingkan tiga strategi partisi file output yang berbeda untuk mengoptimalkan penyimpanan data di *data lake* untuk kebutuhan kueri analitik di masa depan.

##  Tumpukan Teknologi (Technology Stack)

* **Pemrosesan Data:** Apache Spark (PySpark)
* **Lingkungan:** Docker & Docker Compose
* **Format Tabel:** Apache Iceberg (digunakan untuk `saveAsTable` dan *bucketing*)
* **Penyimpanan Data (Data Lake):** MinIO (Penyimpanan objek S3-compatible)
* **Manajemen Tabel:** Hive Metastore (Diaktifkan via `.enableHiveSupport()`)
* **Katalog:** Iceberg REST Catalog

## Pengaturan (Setup) Lingkungan

1. Prasyarat

* **Docker Desktop:** Pastikan Docker Desktop telah terinstal dan sedang berjalan di komputer Anda.
* **File Proyek:** Pastikan Anda memiliki semua file proyek dalam satu direktori (termasuk `docker-compose.yaml`, `src/spark_job.py`, dll.).
* **Data:** Pastikan 5 file CSV sumber (e.g., `match_details.csv`, `matches.csv`, dll.) sudah ditempatkan di dalam folder `data/`.

2. Konfigurasi Docker (Penting!)

File `docker-compose.yaml` perlu diperbarui untuk "membagikan" (me-*mount*) folder `src` Anda ke dalam kontainer Docker.

Buka `docker-compose.yaml` dan tambahkan baris berikut di bawah `volumes` pada *service* `spark-iceberg`:

```yaml
services:
  spark-iceberg:
    # ... (konfigurasi lainnya)
    volumes:
      - ./warehouse:/home/iceberg/warehouse
      - ./notebooks:/home/iceberg/notebooks/notebooks
      - ./data:/home/iceberg/data
      - ./homework:/home/iceberg/homework 
      - ./src:/home/iceberg/src 
    # ... (sisa file)
3. Membangun dan Menjalankan Kontainer
Buka terminal (Powershell, CMD, atau lainnya) di direktori utama proyek Anda dan jalankan perintah berikut:

Bash

docker-compose up -d
Perintah ini akan mengunduh images yang diperlukan dan menyalakan semua service (spark-iceberg, minio, rest) di background.

Jika Anda baru saja mengubah file docker-compose.yaml, gunakan --force-recreate untuk memastikan perubahan diterapkan: docker-compose up -d --force-recreate

4. Menjalankan Pipeline
Setelah semua kontainer berjalan (tunggu sekitar 1-2 menit), jalankan Spark job Anda dengan perintah berikut di terminal yang sama:

Bash
docker-compose exec spark-iceberg spark-submit /home/iceberg/src/spark_job.py