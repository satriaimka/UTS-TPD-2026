# 🎵 Proyek Data Warehouse TikTok
## Pipeline: Data Source → ETL (PySpark + Airflow) → Data Warehouse → OLAP/Report

---

## 1. Latar Belakang & Skenario

TikTok merupakan platform media sosial berbasis video pendek. Proyek ini membangun **Data Warehouse** untuk menganalisis **perilaku pengguna** dan **performa konten video** di TikTok, meliputi:

1. Bagaimana pola menonton pengguna (watch time, completion rate)?
2. Video dengan kategori/musik apa yang paling banyak interaksi?
3. Perbandingan engagement antar wilayah dan perangkat?
4. Tren performa kreator dari waktu ke waktu?

**Skenario bisnis**: Tim data analytics TikTok ingin membangun dashboard untuk memantau performa konten dan perilaku pengguna secara periodik guna mendukung keputusan terkait algoritma rekomendasi dan strategi monetisasi.

---

## 2. Sumber Data

### Sumber Data Asli (Kaggle)

| No | Dataset | Link |
|----|---------|------|
| 1 | TikTok Videos (Google Advanced Data Analytics) | https://www.kaggle.com/datasets/yakhyojon/tiktok |
| 2 | TikTok 2025 Dataset | https://www.kaggle.com/datasets/joebeachcapital/tiktok-2025 |
| 3 | TikTok Trending Videos | https://www.kaggle.com/datasets/erikvdven/tiktok-trending-december-2020 |

> **Catatan**: Di proyek ini kita menggunakan **data dummy** yang di-generate dengan Python agar skema dan jumlah baris (500+) bisa dikontrol sepenuhnya. Data dummy dirancang menyerupai data real TikTok.

### Data Sources yang Digunakan

| No | File | Deskripsi | Jumlah Baris |
|----|------|-----------|-------------|
| 1 | `users.csv` | Data profil pengguna TikTok | 100 |
| 2 | `videos.csv` | Metadata video yang diunggah | 200 |
| 3 | `music.csv` | Data musik/sound yang digunakan | 50 |
| 4 | `watch_sessions.csv` | Log sesi menonton pengguna | 500 |
| 5 | `interactions.csv` | Log interaksi (like, comment, share) | 500 |
| 6 | `devices.csv` | Data perangkat pengguna | 30 |

**Total baris data mentah: ~1.380 baris dari 6 file sumber**

---

## 3. Star Schema Design

### Overview

- **2 Fact Tables**: `fact_watch_session`, `fact_creator_daily`
- **5 Dimension Tables**: `dim_user`, `dim_video`, `dim_music`, `dim_time`, `dim_device`

### ERD Diagram

```
                          ┌─────────────────┐
                          │    dim_user      │
                          │─────────────────│
                          │ user_id      PK │
                          │ username        │
                          │ age             │
                          │ gender          │
                          │ country         │
                          │ join_date       │
                          │ is_verified     │
                          │ follower_count  │
                          └────────┬────────┘
                                   │
    ┌──────────────┐    ┌──────────┴──────────────┐    ┌──────────────────┐
    │  dim_time    │    │   fact_watch_session     │    │   dim_device     │
    │──────────────│    │─────────────────────────│    │──────────────────│
    │ time_id   PK │◄───│ session_id          PK  │───►│ device_id     PK │
    │ date         │    │ user_id             FK  │    │ device_type      │
    │ year         │    │ video_id            FK  │    │ os_name          │
    │ month        │    │ time_id             FK  │    │ os_version       │
    │ quarter      │    │ device_id           FK  │    │ network_type     │
    │ day_of_week  │    │ music_id            FK  │    └──────────────────┘
    │ is_weekend   │    │ watch_duration_sec      │
    └──────────────┘    │ video_duration_sec      │
                        │ completion_rate         │
                        │ is_liked                │
                        │ is_commented            │
                        │ is_shared               │
                        │ is_saved                │
                        └──────────┬──────────────┘
                                   │
    ┌──────────────────┐           │           ┌──────────────────────────┐
    │   dim_video      │◄──────────┘           │   fact_creator_daily     │
    │──────────────────│                       │──────────────────────────│
    │ video_id      PK │◄──────────────────────│ creator_daily_id     PK │
    │ creator_user_id  │                       │ creator_user_id      FK │
    │ description      │                       │ time_id              FK │
    │ duration_sec     │    ┌──────────────┐   │ total_views              │
    │ category         │    │  dim_music   │   │ total_likes              │
    │ upload_date      │    │──────────────│   │ total_comments           │
    │ hashtag_1        │    │ music_id  PK │   │ total_shares             │
    │ hashtag_2        │    │ music_title  │   │ total_watch_time_sec     │
    │ hashtag_3        │    │ artist       │   │ avg_completion_rate      │
    └──────────────────┘    │ genre        │   │ new_followers            │
                            │ duration_sec │   │ videos_uploaded          │
                            └──────────────┘   └──────────────────────────┘
```

### Detail Tabel

#### Fact Table 1: `fact_watch_session`
Menyimpan setiap sesi menonton video oleh pengguna. **Grain**: 1 baris = 1 sesi menonton.

| Kolom | Tipe | Deskripsi |
|-------|------|-----------|
| session_id | INT (PK) | ID unik sesi |
| user_id | INT (FK) | Pengguna yang menonton |
| video_id | INT (FK) | Video yang ditonton |
| time_id | INT (FK) | Waktu menonton |
| device_id | INT (FK) | Perangkat yang digunakan |
| music_id | INT (FK) | Musik di video |
| watch_duration_sec | FLOAT | Durasi menonton (detik) |
| video_duration_sec | FLOAT | Durasi video (detik) |
| completion_rate | FLOAT | Persentase video yang ditonton (0-1) |
| is_liked | BOOLEAN | Apakah user meng-like |
| is_commented | BOOLEAN | Apakah user berkomentar |
| is_shared | BOOLEAN | Apakah user share |
| is_saved | BOOLEAN | Apakah user save |

#### Fact Table 2: `fact_creator_daily`
Menyimpan metrik harian per kreator. **Grain**: 1 baris = 1 kreator × 1 hari.

| Kolom | Tipe | Deskripsi |
|-------|------|-----------|
| creator_daily_id | INT (PK) | ID unik |
| creator_user_id | INT (FK) | ID kreator |
| time_id | INT (FK) | Tanggal |
| total_views | INT | Total views hari itu |
| total_likes | INT | Total likes |
| total_comments | INT | Total komentar |
| total_shares | INT | Total shares |
| total_watch_time_sec | FLOAT | Total waktu tonton |
| avg_completion_rate | FLOAT | Rata-rata completion rate |
| new_followers | INT | Follower baru |
| videos_uploaded | INT | Video yang diunggah |

---

## 4. Proses Transformasi yang Dilakukan

| No | Transformasi | Deskripsi |
|----|-------------|-----------|
| 1 | **Deduplikasi** | Hapus baris duplikat dari semua sumber data |
| 2 | **Missing Values** | Isi null pada watch_duration dengan median, null pada interaksi dengan False |
| 3 | **Type Casting** | Konversi tipe data (string → date, string → boolean) |
| 4 | **Join 1** | Join watch_sessions + users (berdasarkan user_id) |
| 5 | **Join 2** | Join watch_sessions + videos (berdasarkan video_id) |
| 6 | **Join 3** | Join watch_sessions + music (berdasarkan music_id) |
| 7 | **Join 4** | Join watch_sessions + devices (berdasarkan device_id) |
| 8 | **Derived Column** | Hitung `completion_rate` = watch_duration / video_duration |
| 9 | **Aggregasi** | Agregasi watch_sessions → fact_creator_daily (GROUP BY creator, date) |
| 10 | **Filtering** | Filter data dengan watch_duration > 0 dan user valid |
| 11 | **Normalisasi** | Bentuk tabel dimensi dari data denormalized |
| 12 | **Enrichment** | Tambahkan kolom quarter, day_of_week, is_weekend ke dim_time |

---

## 5. Output OLAP/Report (7 Visualisasi)

1. **Bar Chart**: Top 10 Video dengan Views Terbanyak
2. **Line Chart**: Tren Total Watch Time Harian
3. **Pie Chart**: Distribusi Kategori Video
4. **Heatmap**: Engagement Rate per Hari dalam Seminggu × Jam
5. **Grouped Bar**: Perbandingan Like/Comment/Share per Kategori
6. **Stacked Bar**: Komposisi Perangkat (iOS vs Android) per Negara
7. **Scatter Plot**: Hubungan Follower Count vs Avg Completion Rate

---

## 6. Struktur File Proyek

```
UTS/
├── Tiktok.md                         # Deskripsi proses bisnis (sudah ada)
├── tiktok_project.md                 # Overview proyek (file ini)
├── tiktok_pyspark_guide.md           # Panduan lengkap PySpark
├── tiktok_airflow_guide.md           # Panduan lengkap Airflow
├── tiktok_laporan.md                 # Template laporan UTS
├── scripts/
│   ├── 01_generate_tiktok_data.py    # Generate data dummy
│   ├── 02_etl_pyspark.py            # ETL Pipeline PySpark
│   └── 03_tiktok_reporting.py       # OLAP & Visualisasi
├── airflow/
│   └── dags/
│       └── tiktok_etl_dag.py        # DAG Airflow
├── data/
│   ├── raw/                          # Data mentah
│   └── processed/dwh/               # Output Data Warehouse
└── screenshots/                      # Screenshot untuk laporan
```

---

## Panduan Implementasi

Baca file berikut secara berurutan:
1. **[tiktok_pyspark_guide.md](./tiktok_pyspark_guide.md)** — Implementasi ETL dengan PySpark
2. **[tiktok_airflow_guide.md](./tiktok_airflow_guide.md)** — Implementasi ETL dengan Airflow
3. **[tiktok_laporan.md](./tiktok_laporan.md)** — Template laporan
