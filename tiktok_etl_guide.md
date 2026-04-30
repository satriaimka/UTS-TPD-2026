# 🔄 Panduan Lengkap Proses ETL TikTok Data Warehouse

## Apa itu ETL?

```
E = EXTRACT   → Ambil data dari sumber (MySQL)
T = TRANSFORM → Bersihkan, ubah, gabungkan, hitung
L = LOAD       → Simpan hasil ke tujuan (PostgreSQL)
```

---

## Gambaran Besar

```
╔═══════════════════════════════════════════════════════════════════╗
║                    SEBELUM ETL (DATA KOTOR)                      ║
║                                                                   ║
║  MySQL (phpMyAdmin) - tiktok_source_db                           ║
║  ┌──────────────────────────────────────────────────────────┐    ║
║  │ source_tiktok_kaggle  │ 19,383 baris │ Kolom asli Kaggle│    ║
║  │ source_users          │    100 baris  │ Ada 8 NULL       │    ║
║  │ source_music          │     50 baris  │ Bersih           │    ║
║  │ source_devices        │     30 baris  │ Bersih           │    ║
║  │ source_watch_sessions │  2,030 baris  │ 30 duplikat,     │    ║
║  │                       │              │ 40 NULL          │    ║
║  │ source_interactions   │  2,025 baris  │ 25 duplikat      │    ║
║  └──────────────────────────────────────────────────────────┘    ║
║                                                                   ║
║  MASALAH:                                                         ║
║  ❌ Kolom Kaggle tidak sesuai format DWH                          ║
║  ❌ Ada baris duplikat (65 baris)                                  ║
║  ❌ Ada nilai kosong/NULL (48+ sel)                                ║
║  ❌ Tipe data belum konsisten                                      ║
║  ❌ Tidak ada tabel dimensi waktu                                  ║
║  ❌ Belum ada metrik turunan (completion_rate)                     ║
║  ❌ Data belum berbentuk star schema                               ║
╚═══════════════════════════════════════════════════════════════════╝

                    │ ETL (PySpark)
                    │ 7 Transformasi
                    ▼

╔═══════════════════════════════════════════════════════════════════╗
║                  SESUDAH ETL (DATA BERSIH)                       ║
║                                                                   ║
║  PostgreSQL - tiktok_dwh (Star Schema)                           ║
║  ┌──────────────────────────────────────────────────────────┐    ║
║  │ dim_user             │   100 baris │ Bersih, no NULL    │    ║
║  │ dim_video            │ 19,383 baris │ Format DWH, bersih│    ║
║  │ dim_music            │    50 baris │ Bersih             │    ║
║  │ dim_device           │    30 baris │ Bersih             │    ║
║  │ dim_time             │  ~365 baris │ BARU (enriched)    │    ║
║  │ fact_watch_session   │ ~2,000 baris │ Bersih + metrik   │    ║
║  │ fact_creator_daily   │  ~varies    │ BARU (agregasi)    │    ║
║  └──────────────────────────────────────────────────────────┘    ║
║                                                                   ║
║  HASIL:                                                           ║
║  ✅ Kolom Kaggle sudah di-mapping ke format DWH                   ║
║  ✅ Semua duplikat dihapus                                         ║
║  ✅ Semua NULL diisi (median/default)                              ║
║  ✅ Tipe data konsisten                                            ║
║  ✅ Dimensi waktu otomatis di-generate                            ║
║  ✅ completion_rate dihitung otomatis                              ║
║  ✅ Star schema siap untuk OLAP                                    ║
╚═══════════════════════════════════════════════════════════════════╝
```

---

## Detail 7 Transformasi

---

### Transformasi 1: Mapping Kolom Kaggle → Format DWH

**Masalah**: Kolom di `tiktok_dataset.csv` tidak sesuai dengan format `dim_video` yang kita butuhkan.

```
SEBELUM (kolom asli Kaggle):            SESUDAH (format dim_video):
┌──────────────────────────┐            ┌──────────────────────────┐
│ #                        │ ────────►  │ video_id                 │
│ video_duration_sec       │ ────────►  │ duration_sec             │
│ video_transcription_text │ ────────►  │ description              │
│ claim_status             │            │                          │
│ verified_status          │            │ creator_user_id  ← BARU  │
│ author_ban_status        │            │ music_id         ← BARU  │
│ video_view_count         │            │ category         ← BARU  │
│ video_like_count         │            │ upload_date      ← BARU  │
│ video_share_count        │            │ hashtag_1        ← BARU  │
│ video_download_count     │            │ hashtag_2        ← BARU  │
│ video_comment_count      │            │ hashtag_3        ← BARU  │
└──────────────────────────┘            └──────────────────────────┘
```

**Kode PySpark:**
```python
# Rename kolom Kaggle
df_videos = df_kaggle.withColumnRenamed("#", "video_id")
df_videos = df_videos.withColumn("description", col("video_transcription_text"))
df_videos = df_videos.withColumn("duration_sec", col("video_duration_sec"))

# Generate kolom baru (deterministik berdasarkan video_id)
df_videos = df_videos.withColumn("creator_user_id", col("video_id") % 100 + 1)
df_videos = df_videos.withColumn("music_id", col("video_id") % 50 + 1)
df_videos = df_videos.withColumn("category", ...)  # Dance/Comedy/dll
```

**Kenapa ini penting?** Data Kaggle punya format yang berbeda dari desain DWH kita. ETL harus **memetakan (map)** kolom agar sesuai.

---

### Transformasi 2: Deduplikasi (Hapus Baris Duplikat)

**Masalah**: Ada baris duplikat di beberapa tabel (sengaja ditambahkan di data dummy).

```
SEBELUM:                          SESUDAH:
watch_sessions: 2,030 baris  →    watch_sessions: 2,000 baris  (hapus 30 dupes)
interactions:   2,025 baris  →    interactions:   2,000 baris  (hapus 25 dupes)
```

**Contoh duplikat:**
```
session_id │ user_id │ video_id │ watch_duration
─────────────────────────────────────────────────
    42     │   15    │   789    │   23.5          ← baris asli
    42     │   15    │   789    │   23.5          ← DUPLIKAT (dihapus!)
```

**Kode PySpark:**
```python
df_sessions = df_sessions.dropDuplicates(["session_id"])
df_interactions = df_interactions.dropDuplicates(["interaction_id"])
```

**Kenapa ini penting?** Duplikat membuat perhitungan (total views, total likes) jadi salah/double counted.

---

### Transformasi 3: Handle Missing Values (Isi NULL)

**Masalah**: Beberapa kolom punya nilai kosong (NULL).

```
SEBELUM:                              SESUDAH:
┌──────────────────────────┐          ┌──────────────────────────┐
│ users.age                │          │ users.age                │
│  25, NULL, 30, NULL, 18  │  ──────► │  25, 28, 30, 28, 18     │
│  (5 baris NULL)          │          │  (diisi MEDIAN = 28)     │
├──────────────────────────┤          ├──────────────────────────┤
│ users.country            │          │ users.country            │
│  "ID", NULL, "US", NULL  │  ──────► │  "ID", "Unknown", "US", │
│  (3 baris NULL)          │          │  "Unknown"               │
├──────────────────────────┤          ├──────────────────────────┤
│ sessions.watch_duration  │          │ sessions.watch_duration  │
│  15.2, NULL, NULL, 8.7   │  ──────► │  15.2, 12.3, 12.3, 8.7  │
│  (40 baris NULL)         │          │  (diisi MEDIAN = 12.3)   │
├──────────────────────────┤          ├──────────────────────────┤
│ videos.category          │          │ videos.category          │
│  "Dance", NULL, "Food"   │  ──────► │  "Dance", "Other","Food" │
│  (~30 baris NULL)        │          │  (diisi "Other")         │
└──────────────────────────┘          └──────────────────────────┘
```

**Kode PySpark:**
```python
median_age = df_users.approxQuantile("age", [0.5], 0.01)[0]  # hitung median
df_users = df_users.fillna({"age": median_age, "country": "Unknown"})
df_sessions = df_sessions.fillna({"watch_duration_sec": median_duration})
df_videos = df_videos.fillna({"category": "Other"})
```

**Kenapa ini penting?** NULL values bikin error saat JOIN, GROUP BY, dan kalkulasi rata-rata.

---

### Transformasi 4: Type Casting (Ubah Tipe Data)

**Masalah**: Kolom tanggal tersimpan sebagai STRING, bukan tipe DATE.

```
SEBELUM:                        SESUDAH:
"2024-03-15" (STRING)    ──►    2024-03-15 (DATE)
"2024-07-22" (STRING)    ──►    2024-07-22 (DATE)
```

**Kode PySpark:**
```python
df_users = df_users.withColumn("join_date", col("join_date").cast("date"))
df_sessions = df_sessions.withColumn("watch_date", col("watch_date").cast("date"))
df_interactions = df_interactions.withColumn("interaction_date", col("interaction_date").cast("date"))
```

**Kenapa ini penting?** Tipe DATE dibutuhkan untuk extract YEAR(), MONTH(), QUARTER() di dimensi waktu.

---

### Transformasi 5: JOIN (Gabungkan Tabel)

**Masalah**: Data sesi dan data video ada di tabel terpisah. Untuk analisis, kita perlu tahu durasi video yang ditonton.

```
watch_sessions                         dim_video
┌──────────┬────────┬──────────┐      ┌──────────┬──────────────┐
│session_id│video_id│watch_dur │      │ video_id │ duration_sec │
├──────────┼────────┼──────────┤      ├──────────┼──────────────┤
│    1     │  789   │  23.5    │      │   789    │     60       │
│    2     │  456   │  45.0    │      │   456    │     30       │
│    3     │  789   │  55.2    │      │   123    │     15       │
└──────────┴────────┴──────────┘      └──────────┴──────────────┘

                 JOIN ON video_id
                        │
                        ▼

HASIL JOIN:
┌──────────┬────────┬──────────┬──────────────┬──────────┬─────────────────┐
│session_id│video_id│watch_dur │ duration_sec │ music_id │creator_user_id  │
├──────────┼────────┼──────────┼──────────────┼──────────┼─────────────────┤
│    1     │  789   │  23.5    │     60       │   12     │      42         │
│    2     │  456   │  45.0    │     30       │    5     │      78         │
│    3     │  789   │  55.2    │     60       │   12     │      42         │
└──────────┴────────┴──────────┴──────────────┴──────────┴─────────────────┘
```

**Kode PySpark:**
```python
df_sessions = df_sessions.join(
    df_videos.select("video_id", "duration_sec", "music_id", "creator_user_id"),
    on="video_id",
    how="left"
)
```

**Kenapa ini penting?** Tanpa JOIN, kita tidak bisa hitung `completion_rate` (butuh durasi video).

---

### Transformasi 6: Derived Column (Kolom Turunan)

**Masalah**: Kita butuh metrik `completion_rate` yang belum ada di data mentah.

```
Formula: completion_rate = watch_duration / video_duration

┌──────────┬──────────┬──────────────┬─────────────────┐
│session_id│watch_dur │ duration_sec │ completion_rate  │
├──────────┼──────────┼──────────────┼─────────────────┤
│    1     │  23.5    │     60       │ 23.5/60 = 0.392 │  ← nonton 39%
│    2     │  45.0    │     30       │ 45/30  → 1.000  │  ← cap di 100%
│    3     │  55.2    │     60       │ 55.2/60 = 0.920 │  ← nonton 92%
└──────────┴──────────┴──────────────┴─────────────────┘
                                       ↑
                                       KOLOM BARU
```

**Kode PySpark:**
```python
df_sessions = df_sessions.withColumn(
    "completion_rate",
    when(col("video_duration_sec") > 0,
         round(col("watch_duration_sec") / col("video_duration_sec"), 4)
    ).otherwise(0)
)
# Cap di 1.0 (100% - tidak bisa lebih dari selesai menonton)
df_sessions = df_sessions.withColumn(
    "completion_rate",
    when(col("completion_rate") > 1.0, 1.0).otherwise(col("completion_rate"))
)
```

**Kenapa ini penting?** `completion_rate` adalah metrik kunci TikTok — menunjukkan seberapa menarik video.

---

### Transformasi 7: Filter (Buang Data Tidak Valid)

**Masalah**: Ada sesi dengan `watch_duration = 0` (user buka video tapi langsung skip).

```
SEBELUM: 2,000 baris
┌──────────┬────────────────┐
│session_id│watch_duration   │
├──────────┼────────────────┤
│    1     │  23.5          │  ← valid ✅
│    2     │   0.0          │  ← tidak valid ❌ (dihapus)
│    3     │  55.2          │  ← valid ✅
└──────────┴────────────────┘

SESUDAH: ~2,000 baris (baris dengan 0 sudah dihapus)
```

**Kode PySpark:**
```python
df_sessions = df_sessions.filter(col("watch_duration_sec") > 0)
```

---

## Setelah 7 Transformasi → Bentuk Star Schema

Setelah data bersih, kita susun jadi **Star Schema**:

```
                              ┌─────────────┐
                              │  dim_time    │
                              │ (BARU!)      │
                              │ time_id      │
                              │ date         │
                              │ year, month  │
                              │ quarter      │
                              │ day_name     │
                              │ is_weekend   │
                              └──────┬───────┘
                                     │
    ┌──────────┐    ┌────────────────┼────────────────┐    ┌────────────┐
    │ dim_user │    │   fact_watch_session             │    │ dim_video  │
    │          │◄───┤                                  ├───►│ (dari      │
    │ user_id  │    │ session_id  (PK)                │    │  Kaggle!)  │
    │ username │    │ user_id     → dim_user           │    │ video_id   │
    │ age      │    │ video_id    → dim_video          │    │ category   │
    │ gender   │    │ time_id     → dim_time           │    │ duration   │
    │ country  │    │ device_id   → dim_device         │    │ deskripsi  │
    └──────────┘    │ music_id    → dim_music          │    └────────────┘
                    │                                  │
                    │ watch_duration_sec  (MEASURE)    │
                    │ video_duration_sec  (MEASURE)    │
                    │ completion_rate     (DERIVED)    │
                    │ is_liked            (MEASURE)    │
                    │ is_commented        (MEASURE)    │
                    │ is_shared           (MEASURE)    │
    ┌──────────┐    │ is_saved            (MEASURE)    │    ┌────────────┐
    │dim_device│◄───┤                                  ├───►│ dim_music  │
    │          │    └──────────────────────────────────┘    │            │
    │device_id │                                            │ music_id   │
    │ type     │                                            │ artist     │
    │ os_name  │                                            │ genre      │
    └──────────┘                                            └────────────┘
```

### Tabel `fact_creator_daily` (Agregasi)

Ini adalah transformasi tambahan: **GROUP BY** per kreator per hari.

```
SEBELUM (fact_watch_session - level per sesi):
┌──────────┬────────┬─────────┬────────┬─────────┬───────────┐
│session_id│creator │ time_id │is_liked│is_shared│watch_dur  │
├──────────┼────────┼─────────┼────────┼─────────┼───────────┤
│    1     │  42    │   100   │  true  │  false  │   23.5    │
│    2     │  42    │   100   │  false │  true   │   45.0    │
│    3     │  42    │   100   │  true  │  false  │   55.2    │
│    4     │  78    │   100   │  true  │  false  │   12.0    │
└──────────┴────────┴─────────┴────────┴─────────┴───────────┘

              GROUP BY creator_user_id, time_id
                           │
                           ▼

SESUDAH (fact_creator_daily - level per kreator per hari):
┌────────┬─────────┬───────┬───────┬────────┬───────────┬──────────┐
│creator │ time_id │ views │ likes │ shares │ watch_sec │ avg_comp │
├────────┼─────────┼───────┼───────┼────────┼───────────┼──────────┤
│  42    │   100   │   3   │   2   │   1    │   123.7   │  0.720   │
│  78    │   100   │   1   │   1   │   0    │    12.0   │  0.400   │
└────────┴─────────┴───────┴───────┴────────┴───────────┴──────────┘
```

---

## Ringkasan: Semua Langkah dari Awal Sampai Akhir

```
STEP 1: python 01_generate_tiktok_data.py
        └── Generate 5 file dummy CSV (tiktok_dataset.csv sudah ada)

STEP 2: python 02a_load_csv_to_mysql.py
        └── Load 6 file → MySQL (phpMyAdmin)

STEP 3: python 02b_etl_mysql_to_postgres.py
        ├── EXTRACT:  Baca 6 tabel dari MySQL
        ├── TRANSFORM:
        │   ├── T1: Mapping kolom Kaggle → format DWH
        │   ├── T2: Deduplikasi (hapus 55 duplikat)
        │   ├── T3: Handle NULL (isi 48+ sel kosong)
        │   ├── T4: Type casting (string → date)
        │   ├── T5: JOIN sessions × videos
        │   ├── T6: Derived column (completion_rate)
        │   └── T7: Filter (buang watch_duration = 0)
        └── LOAD: Simpan 7 tabel ke PostgreSQL

STEP 4: python 03_tiktok_reporting.py
        └── Query PostgreSQL → 7 chart/visualisasi
```
