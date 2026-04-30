# Laporan UTS Teknologi Perekayasaan Data
## Analisis Data TikTok: Perilaku Pengguna & Performa Konten

**Kelompok 8**

| No | Nama | NIM |
|----|------|-----|
| 1 | Ahmad Aikun | 222312949 |
| 2 | Maulidia Destariani | 222313201 |
| 3 | Muhammad Raihan Amin | 222313255 |
| 4 | Navisa Rahmawati | 222313292 |
| 5 | Satria Imka Dwi Putra | 222313372 |

**Kelas**: 3SI2 — Program Studi DIV Komputasi Statistik, Politeknik Statistika STIS

---

## 1. Latar Belakang & Skenario

TikTok merupakan platform media sosial berbasis video pendek yang memungkinkan pengguna untuk membuat, mengunggah, dan berinteraksi dengan konten video. Proyek ini membangun **Data Warehouse** yang mengintegrasikan data dari **6 sumber** untuk menganalisis:

1. Pola menonton pengguna (watch time, completion rate)
2. Performa konten berdasarkan kategori dan musik
3. Engagement antar wilayah dan perangkat
4. Tren harian/bulanan performa kreator

**Skenario**: Tim data analytics TikTok membangun dashboard analitik untuk mendukung keputusan terkait algoritma rekomendasi dan monetisasi.

---

## 2. Sumber Data dan Database

| No | Sumber | Format | Deskripsi | Baris |
|----|--------|--------|-----------|-------|
| 1 | `users.csv` | CSV | Profil pengguna (username, umur, negara, follower) | 100 |
| 2 | `videos.csv` | CSV | Metadata video (kategori, durasi, hashtag) | 200+ |
| 3 | `music.csv` | CSV | Data musik/sound (genre, artist, durasi) | 50 |
| 4 | `devices.csv` | CSV | Perangkat pengguna (OS, tipe, jaringan) | 30 |
| 5 | `watch_sessions.csv` | CSV | Log sesi menonton (durasi tonton, interaksi) | 500+ |
| 6 | `interactions.csv` | CSV | Log interaksi (like, comment, share, follow) | 500+ |

**Total data mentah**: ~1.380+ baris dari 6 file sumber (2+ sumber utama).

**Database**: File-based Data Warehouse menggunakan format Parquet dan CSV.
**Tools**: PySpark (processing), Apache Airflow (orchestration).

**Dataset referensi dari Kaggle**:
- https://www.kaggle.com/datasets/yakhyojon/tiktok
- https://www.kaggle.com/datasets/joebeachcapital/tiktok-2025

---

## 3. Skema Database / ERD

### Star Schema: 2 Fact Tables + 5 Dimension Tables

```
                          ┌─────────────────┐
                          │    dim_user      │
                          │─────────────────│
                          │ user_id      PK │
                          │ username        │
                          │ age, gender     │
                          │ country         │
                          │ is_verified     │
                          │ follower_count  │
                          └────────┬────────┘
                                   │
    ┌──────────────┐    ┌──────────┴──────────────┐    ┌──────────────────┐
    │  dim_time    │    │   fact_watch_session     │    │   dim_device     │
    │──────────────│    │─────────────────────────│    │──────────────────│
    │ time_id   PK │◄───│ session_id          PK  │───►│ device_id     PK │
    │ date, year   │    │ user_id, video_id   FK  │    │ device_type      │
    │ month, qtr   │    │ time_id, device_id  FK  │    │ os_name          │
    │ day_of_week  │    │ music_id            FK  │    │ network_type     │
    │ is_weekend   │    │ watch_duration_sec      │    └──────────────────┘
    └──────┬───────┘    │ completion_rate         │
           │            │ is_liked/commented/     │
           │            │   shared/saved          │
           │            └──────────┬──────────────┘
           │                       │
           │    ┌──────────────────┤         ┌──────────────────────────┐
           │    │   dim_video      │         │   fact_creator_daily     │
           │    │──────────────────│         │──────────────────────────│
           │    │ video_id      PK │◄────────│ creator_user_id      FK │
           │    │ creator_user_id  │         │ time_id              FK │
           └───►│ category         │         │ total_views/likes/      │
                │ duration_sec     │         │   comments/shares       │
                │ hashtag_1/2/3    │         │ avg_completion_rate     │
                └──────────────────┘         │ videos_uploaded         │
                                             └──────────────────────────┘
    ┌──────────────┐
    │  dim_music   │
    │──────────────│
    │ music_id  PK │  ◄── FK dari fact_watch_session
    │ music_title  │
    │ artist       │
    │ genre        │
    └──────────────┘
```

**Screenshot ERD**: *(sisipkan screenshot diagram di sini)*

---

## 4. Proses Transformasi

### 4.1 Metode PySpark

| No | Transformasi | Detail Implementasi |
|----|-------------|---------------------|
| 1 | **Deduplikasi** | `dropDuplicates(["video_id"])`, `dropDuplicates(["session_id"])` — menghapus baris duplikat |
| 2 | **Missing Values (median)** | Isi `age` dengan median (bukan mean, lebih robust terhadap outlier) |
| 3 | **Missing Values (default)** | Isi `country` dengan "Unknown", `category` dengan "Other" |
| 4 | **Missing Values (median)** | Isi `watch_duration_sec` yang null dengan median durasi |
| 5 | **Type Casting** | Konversi string → date (`join_date`, `upload_date`, `watch_date`) |
| 6 | **Join 1** | Join `watch_sessions` × `videos` untuk dapatkan `duration_sec` dan `music_id` |
| 7 | **Derived Column** | Hitung `completion_rate` = `watch_duration_sec` / `video_duration_sec` (cap di 1.0) |
| 8 | **Filtering** | Filter `watch_duration_sec > 0` (hapus sesi menonton invalid) |
| 9 | **Aggregasi** | GROUP BY `creator_user_id`, `time_id` → `fact_creator_daily` |
| 10 | **Normalisasi** | Bentuk 5 tabel dimensi dari data denormalized |
| 11 | **Enrichment** | Tambahkan `quarter`, `day_of_week`, `day_name`, `is_weekend` ke `dim_time` |
| 12 | **Window/Clipping** | Clip `completion_rate` agar tidak melebihi 1.0 |

### 4.2 Metode Airflow

Pipeline diorchestrasi menggunakan Airflow DAG `tiktok_etl_pipeline` dengan **10 task**:

```
extract_users        ─┐
extract_videos       ─┤
extract_music        ─┼─► transform_clean ─► transform_enrich ─► load_star_schema ─► generate_reports
extract_devices      ─┤
extract_sessions     ─┤
extract_interactions ─┘
```

**Screenshot Airflow DAG Graph View**: *(sisipkan screenshot di sini)*

---

## 5. Kode Python

> Kode lengkap tersedia di file berikut:
> - `scripts/01_generate_tiktok_data.py` — Generate 6 file data dummy
> - `scripts/02_etl_pyspark.py` — Pipeline ETL PySpark
> - `scripts/03_tiktok_reporting.py` — 7 Visualisasi OLAP
> - `airflow/dags/tiktok_etl_dag.py` — DAG Airflow (10 operators)

*(copy-paste kode di sini atau lampirkan sebagai appendix)*

---

## 6. Screenshot Output DWH

### 6.1 dim_user (100 baris)
*(sisipkan screenshot tabel)*

### 6.2 dim_video (200 baris)
*(sisipkan screenshot tabel)*

### 6.3 dim_music (50 baris)
*(sisipkan screenshot tabel)*

### 6.4 dim_device (30 baris)
*(sisipkan screenshot tabel)*

### 6.5 dim_time
*(sisipkan screenshot tabel)*

### 6.6 fact_watch_session (500 baris)
*(sisipkan screenshot tabel)*

### 6.7 fact_creator_daily
*(sisipkan screenshot tabel)*

---

## 7. Screenshot Report & Penjelasan

### Report 1: Top 10 Video Terpopuler
*(sisipkan `screenshots/report_01_top_videos.png`)*

**Penjelasan**: Grafik horizontal bar menunjukkan 10 video dengan jumlah views (sesi menonton) terbanyak...

### Report 2: Tren Watch Time Bulanan
*(sisipkan `screenshots/report_02_trend_watchtime.png`)*

**Penjelasan**: Line chart dengan area fill menunjukkan tren total waktu menonton per bulan selama tahun 2024...

### Report 3: Distribusi Kategori Video
*(sisipkan `screenshots/report_03_category_pie.png`)*

**Penjelasan**: Pie chart menunjukkan proporsi kategori video yang paling banyak ditonton...

### Report 4: Engagement per Hari (Heatmap)
*(sisipkan `screenshots/report_04_engagement_heatmap.png`)*

**Penjelasan**: Heatmap menampilkan jumlah likes, comments, shares, dan saves untuk setiap hari dalam seminggu...

### Report 5: Engagement per Kategori
*(sisipkan `screenshots/report_05_engagement_category.png`)*

**Penjelasan**: Grouped bar chart membandingkan engagement (like/comment/share) antar kategori video...

### Report 6: Distribusi Perangkat per Negara
*(sisipkan `screenshots/report_06_device_country.png`)*

**Penjelasan**: Stacked bar chart menunjukkan distribusi sistem operasi (Android/iOS) per negara...

### Report 7: Completion Rate per Genre Musik
*(sisipkan `screenshots/report_07_completion_genre.png`)*

**Penjelasan**: Bar chart menunjukkan rata-rata completion rate untuk setiap genre musik...

---

## 8. Kontribusi Anggota

| Anggota | Kontribusi |
|---------|-----------|
| Ahmad Aikun | [Tugas] |
| Maulidia Destariani | [Tugas] |
| Muhammad Raihan Amin | [Tugas] |
| Navisa Rahmawati | [Tugas] |
| Satria Imka Dwi Putra | [Tugas] |
