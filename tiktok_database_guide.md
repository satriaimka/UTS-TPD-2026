# 🗄️ Arsitektur Dual Database: MySQL + PostgreSQL

## Konsep Pembagian Database

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        ARSITEKTUR DATA PIPELINE                            │
│                                                                             │
│  ╔══════════════════════╗                      ╔══════════════════════════╗ │
│  ║  MySQL (phpMyAdmin)  ║    ETL (PySpark)     ║  PostgreSQL              ║ │
│  ║  OLTP - Source DB    ║ ──────────────────►  ║  OLAP - Data Warehouse   ║ │
│  ║                      ║   Extract, Transform ║                          ║ │
│  ║  • tiktok_source_db  ║   Load               ║  • tiktok_dwh            ║ │
│  ╚══════════════════════╝                      ╚══════════════════════════╝ │
│                                                                             │
│  Data Mentah/Transaksional                     Star Schema (Fact + Dim)     │
│  6 tabel sumber data                           7 tabel (2 fact + 5 dim)    │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Mengapa 2 Database Berbeda?

| Aspek | MySQL (phpMyAdmin) | PostgreSQL |
|-------|-------------------|------------|
| **Peran** | **Source Database** (OLTP) | **Data Warehouse** (OLAP) |
| **Isi** | Data mentah / transaksional | Star schema (fact + dimensi) |
| **Analogi** | Toko yang mencatat transaksi | Gudang data yang sudah rapi |
| **Kelebihan** | Cepat untuk INSERT/UPDATE | Kuat untuk query analitik kompleks |
| **Skenario** | Aplikasi TikTok menyimpan data pengguna dan aktivitas di sini | Tim data analytics query untuk dashboard dan laporan |

> **Ini mencerminkan arsitektur real di perusahaan**: aplikasi biasanya pakai MySQL/NoSQL untuk operasional, lalu data di-ETL ke PostgreSQL/BigQuery/Snowflake untuk analitik.

---

## Detail Pembagian Tabel

### 🟡 MySQL (phpMyAdmin) — Database: `tiktok_source_db`

Ini adalah **database sumber/operasional** yang menyimpan data mentah. Di skenario nyata, data ini berasal dari aplikasi TikTok.

| No | Tabel | Baris | Deskripsi | Sumber |
|----|-------|-------|-----------|--------|
| 1 | `source_users` | 100 | Profil pengguna (username, umur, negara) | Dummy |
| 2 | `source_videos` | 510 | Metadata video + engagement Kaggle | **Kaggle (Real)** |
| 3 | `source_music` | 50 | Data musik/sound | Dummy |
| 4 | `source_devices` | 30 | Data perangkat pengguna | Dummy |
| 5 | `source_watch_sessions` | 512 | Log sesi menonton | Dummy |
| 6 | `source_interactions` | 508 | Log interaksi (like, comment, dll) | Dummy |

> **Catatan**: Data di MySQL ini masih **kotor** — ada duplikat, null values, dan belum dinormalisasi. Ini yang akan dibersihkan oleh proses ETL.

---

### 🔵 PostgreSQL — Database: `tiktok_dwh`

Ini adalah **Data Warehouse** yang menyimpan data bersih dalam format **Star Schema**. Data ini sudah melalui proses ETL (deduplikasi, handling missing values, join, dll).

| No | Tabel | Tipe | Baris | Deskripsi |
|----|-------|------|-------|-----------|
| 1 | `dim_user` | Dimensi | 100 | Profil pengguna (bersih) |
| 2 | `dim_video` | Dimensi | 500 | Metadata video (bersih, tanpa duplikat) |
| 3 | `dim_music` | Dimensi | 50 | Data musik |
| 4 | `dim_device` | Dimensi | 30 | Data perangkat |
| 5 | `dim_time` | Dimensi | ~365 | Dimensi waktu (tahun, bulan, quarter, dll) |
| 6 | `fact_watch_session` | **Fact** | ~500 | Setiap sesi menonton (bersih) |
| 7 | `fact_creator_daily` | **Fact** | ~varies | Metrik harian per kreator (agregasi) |

---

## Alur Data Lengkap (End-to-End)

```
STEP 1: LOAD CSV → MySQL
═══════════════════════════════════
 CSV files (data/raw/)
    │
    ▼
 MySQL (phpMyAdmin) ← tiktok_source_db
    • source_users          (100 baris, ada null)
    • source_videos         (510 baris, ada duplikat + null)
    • source_music          (50 baris)
    • source_devices        (30 baris)
    • source_watch_sessions (512 baris, ada duplikat + null)
    • source_interactions   (508 baris, ada duplikat)


STEP 2: ETL (PySpark / Airflow)
═══════════════════════════════════
 PySpark membaca dari MySQL (JDBC)
    │
    ├── EXTRACT  : Baca 6 tabel dari MySQL
    ├── TRANSFORM:
    │     ├── Deduplikasi (hapus 30 baris duplikat)
    │     ├── Handle NULL (isi median/default)
    │     ├── Type casting (string → date)
    │     ├── JOIN tabel-tabel
    │     ├── Derived columns (completion_rate)
    │     ├── Filtering (watch_duration > 0)
    │     ├── Agregasi (GROUP BY untuk fact_creator_daily)
    │     └── Normalisasi (bentuk star schema)
    │
    ▼
 LOAD ke PostgreSQL


STEP 3: LOAD → PostgreSQL (DWH)
═══════════════════════════════════
 PostgreSQL ← tiktok_dwh
    • dim_user              (100 baris, bersih)
    • dim_video             (500 baris, bersih)
    • dim_music             (50 baris)
    • dim_device            (30 baris)
    • dim_time              (~365 baris, enriched)
    • fact_watch_session    (~500 baris, bersih)
    • fact_creator_daily    (agregasi)


STEP 4: OLAP / REPORT
═══════════════════════════════════
 Query PostgreSQL (DWH) → Visualisasi
    • matplotlib / seaborn → 7 chart PNG
```

---

## Setup Database

### 1. MySQL (phpMyAdmin)

#### Buat Database dan Tabel

```sql
-- Jalankan di phpMyAdmin (tab SQL)
CREATE DATABASE IF NOT EXISTS tiktok_source_db;
USE tiktok_source_db;

-- Tabel 1: source_users
CREATE TABLE source_users (
    user_id INT PRIMARY KEY,
    username VARCHAR(50),
    age INT,
    gender VARCHAR(10),
    country VARCHAR(50),
    join_date DATE,
    is_verified BOOLEAN,
    follower_count INT
);

-- Tabel 2: source_videos (data dari Kaggle)
CREATE TABLE source_videos (
    video_id INT PRIMARY KEY,
    creator_user_id INT,
    description TEXT,
    duration_sec INT,
    category VARCHAR(50),
    upload_date DATE,
    music_id INT,
    hashtag_1 VARCHAR(50),
    hashtag_2 VARCHAR(50),
    hashtag_3 VARCHAR(50),
    claim_status VARCHAR(20),
    verified_status VARCHAR(20),
    author_ban_status VARCHAR(20),
    kaggle_view_count BIGINT,
    kaggle_like_count BIGINT,
    kaggle_share_count BIGINT,
    kaggle_download_count BIGINT,
    kaggle_comment_count BIGINT
);

-- Tabel 3: source_music
CREATE TABLE source_music (
    music_id INT PRIMARY KEY,
    music_title VARCHAR(100),
    artist VARCHAR(100),
    genre VARCHAR(50),
    music_duration_sec INT
);

-- Tabel 4: source_devices
CREATE TABLE source_devices (
    device_id INT PRIMARY KEY,
    device_type VARCHAR(20),
    os_name VARCHAR(20),
    os_version VARCHAR(10),
    network_type VARCHAR(10)
);

-- Tabel 5: source_watch_sessions
CREATE TABLE source_watch_sessions (
    session_id INT PRIMARY KEY,
    user_id INT,
    video_id INT,
    device_id INT,
    watch_date DATE,
    watch_duration_sec FLOAT,
    is_liked BOOLEAN,
    is_commented BOOLEAN,
    is_shared BOOLEAN,
    is_saved BOOLEAN
);

-- Tabel 6: source_interactions
CREATE TABLE source_interactions (
    interaction_id INT PRIMARY KEY,
    user_id INT,
    video_id INT,
    action_type VARCHAR(20),
    interaction_date DATE,
    comment_text TEXT
);
```

#### Import CSV ke MySQL (phpMyAdmin)

**Cara 1: Via phpMyAdmin GUI**
1. Buka `http://localhost/phpmyadmin`
2. Pilih database `tiktok_source_db`
3. Klik tab **Import**
4. Pilih file CSV → Klik **Go**
5. Ulangi untuk setiap tabel

**Cara 2: Via Python**
```python
import pandas as pd
from sqlalchemy import create_engine

# Koneksi MySQL
mysql_engine = create_engine("mysql+pymysql://root:@localhost:3306/tiktok_source_db")

# Load CSV → MySQL
tables = {
    "source_users": "data/raw/users.csv",
    "source_videos": "data/raw/videos.csv",
    "source_music": "data/raw/music.csv",
    "source_devices": "data/raw/devices.csv",
    "source_watch_sessions": "data/raw/watch_sessions.csv",
    "source_interactions": "data/raw/interactions.csv",
}

for table_name, csv_path in tables.items():
    df = pd.read_csv(csv_path)
    df.to_sql(table_name, mysql_engine, if_exists="replace", index=False)
    print(f"✅ {table_name}: {len(df)} baris → MySQL")
```

---

### 2. PostgreSQL

#### Buat Database dan Tabel

```sql
-- Jalankan di pgAdmin atau psql
CREATE DATABASE tiktok_dwh;
\c tiktok_dwh;

-- Dimensi 1: dim_user
CREATE TABLE dim_user (
    user_id INT PRIMARY KEY,
    username VARCHAR(50),
    age INT,
    gender VARCHAR(10),
    country VARCHAR(50),
    join_date DATE,
    is_verified BOOLEAN,
    follower_count INT
);

-- Dimensi 2: dim_video
CREATE TABLE dim_video (
    video_id INT PRIMARY KEY,
    creator_user_id INT,
    description TEXT,
    duration_sec INT,
    category VARCHAR(50),
    upload_date DATE,
    music_id INT,
    hashtag_1 VARCHAR(50),
    hashtag_2 VARCHAR(50),
    hashtag_3 VARCHAR(50)
);

-- Dimensi 3: dim_music
CREATE TABLE dim_music (
    music_id INT PRIMARY KEY,
    music_title VARCHAR(100),
    artist VARCHAR(100),
    genre VARCHAR(50),
    music_duration_sec INT
);

-- Dimensi 4: dim_device
CREATE TABLE dim_device (
    device_id INT PRIMARY KEY,
    device_type VARCHAR(20),
    os_name VARCHAR(20),
    os_version VARCHAR(10),
    network_type VARCHAR(10)
);

-- Dimensi 5: dim_time
CREATE TABLE dim_time (
    time_id SERIAL PRIMARY KEY,
    date DATE,
    year INT,
    month INT,
    quarter INT,
    day_of_week INT,
    day_name VARCHAR(15),
    is_weekend BOOLEAN
);

-- Fact 1: fact_watch_session
CREATE TABLE fact_watch_session (
    session_id INT PRIMARY KEY,
    user_id INT REFERENCES dim_user(user_id),
    video_id INT REFERENCES dim_video(video_id),
    time_id INT REFERENCES dim_time(time_id),
    device_id INT REFERENCES dim_device(device_id),
    music_id INT REFERENCES dim_music(music_id),
    watch_duration_sec FLOAT,
    video_duration_sec FLOAT,
    completion_rate FLOAT,
    is_liked BOOLEAN,
    is_commented BOOLEAN,
    is_shared BOOLEAN,
    is_saved BOOLEAN
);

-- Fact 2: fact_creator_daily
CREATE TABLE fact_creator_daily (
    creator_daily_id SERIAL PRIMARY KEY,
    creator_user_id INT REFERENCES dim_user(user_id),
    time_id INT REFERENCES dim_time(time_id),
    total_views INT,
    total_likes INT,
    total_comments INT,
    total_shares INT,
    total_watch_time_sec FLOAT,
    avg_completion_rate FLOAT,
    new_followers INT,
    videos_uploaded INT
);
```

---

## Instalasi Dependencies

```bash
pip install pyspark pandas numpy matplotlib seaborn
pip install pymysql sqlalchemy psycopg2-binary
```

| Library | Fungsi |
|---------|--------|
| `pymysql` | Koneksi Python → MySQL |
| `psycopg2-binary` | Koneksi Python → PostgreSQL |
| `sqlalchemy` | ORM untuk read/write ke kedua database |
| `pyspark` | ETL engine |

---

## Konfigurasi Koneksi di PySpark

```python
# MySQL (JDBC)
mysql_url = "jdbc:mysql://localhost:3306/tiktok_source_db"
mysql_props = {
    "user": "root",
    "password": "",  # sesuaikan
    "driver": "com.mysql.cj.jdbc.Driver"
}

# PostgreSQL (JDBC)
pg_url = "jdbc:postgresql://localhost:5432/tiktok_dwh"
pg_props = {
    "user": "postgres",
    "password": "postgres",  # sesuaikan
    "driver": "org.postgresql.Driver"
}

# EXTRACT dari MySQL
df_users = spark.read.jdbc(mysql_url, "source_users", properties=mysql_props)

# LOAD ke PostgreSQL
dim_user.write.jdbc(pg_url, "dim_user", mode="overwrite", properties=pg_props)
```

---

## Ringkasan Arsitektur

```
┌──────────────────┐        ┌─────────────┐        ┌──────────────────┐
│   DATA SOURCES   │        │  ETL ENGINE │        │  DATA WAREHOUSE  │
│                  │        │             │        │                  │
│  📄 Kaggle CSV   │───┐    │  PySpark    │        │  PostgreSQL      │
│  📄 Dummy CSV    │───┼──► │  /Airflow   │ ─────► │  tiktok_dwh      │
│                  │   │    │             │        │                  │
│       ▼          │   │    │  Transform: │        │  • dim_user      │
│                  │   │    │  • Dedup    │        │  • dim_video     │
│  MySQL           │───┘    │  • Join     │        │  • dim_music     │
│  (phpMyAdmin)    │        │  • Fill NULL│        │  • dim_device    │
│  tiktok_source_db│        │  • Derive   │        │  • dim_time      │
│                  │        │  • Aggregate│        │  • fact_watch     │
│  • source_users  │        │  • Filter   │        │  • fact_creator  │
│  • source_videos │        │             │        │                  │
│  • source_music  │        └─────────────┘        │       ▼          │
│  • source_devices│                               │                  │
│  • source_watch  │                               │  📊 OLAP/Report  │
│  • source_interact│                              │  (7 Visualisasi) │
└──────────────────┘                               └──────────────────┘
```
