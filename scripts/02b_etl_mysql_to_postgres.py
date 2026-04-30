"""
02b_etl_mysql_to_postgres.py
ETL Pipeline: MySQL (Source DB) → PySpark Transform → PostgreSQL (Data Warehouse)

Data Sources (di MySQL):
  - source_tiktok_kaggle   (19,383 baris - data ASLI Kaggle)
  - source_users           (100 baris - dummy)
  - source_music           (50 baris - dummy)
  - source_devices         (30 baris - dummy)
  - source_watch_sessions  (2,030 baris - dummy)
  - source_interactions    (2,025 baris - dummy)

Output (ke PostgreSQL):
  - 5 Dimension tables + 2 Fact tables (Star Schema)

Prerequisite:
  - MySQL running + data sudah ada (jalankan 02a_load_csv_to_mysql.py)
  - PostgreSQL running + database tiktok_dwh sudah dibuat
  - pip install pyspark pandas psycopg2-binary sqlalchemy pymysql
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lit, year, month, quarter, dayofweek, date_format,
    sum as _sum, avg as _avg, count as _count, max as _max,
    round as _round, monotonically_increasing_id, rand, floor as _floor
)
from pyspark.sql.types import IntegerType, StringType
import numpy as np
import os

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("TikTok-ETL") \
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3,mysql:mysql-connector-java:8.0.33") \
    .getOrCreate()

# ============================================================
# KONFIGURASI - SESUAIKAN DENGAN SETUP KAMU
# ============================================================
MYSQL_HOST = "localhost"
MYSQL_PORT = "3306"
MYSQL_DB   = "tiktok_source_db"
MYSQL_USER = "root"
MYSQL_PASS = "AAikun04>{25}"

PG_HOST = "localhost"
PG_PORT = "5432"
PG_DB   = "tiktok_dwh"
PG_USER = "postgres"
PG_PASS = "AAikun04>"

MYSQL_URL = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}"
PG_URL    = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"

MYSQL_DRIVER_PATH = "drivers/mysql-connector-j-8.3.0.jar"
PG_DRIVER_PATH    = "drivers/postgresql-42.7.1.jar"

# ============================================================
# 1. INISIALISASI SPARK
# ============================================================
driver_jars = []
if os.path.exists(MYSQL_DRIVER_PATH):
    driver_jars.append(MYSQL_DRIVER_PATH)
if os.path.exists(PG_DRIVER_PATH):
    driver_jars.append(PG_DRIVER_PATH)

builder = SparkSession.builder \
    .appName("TikTok_ETL_MySQL_to_PostgreSQL") \
    .master("local[*]") \
    .config("spark.driver.memory", "4g")

if driver_jars:
    builder = builder.config("spark.jars", ",".join(driver_jars))

spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print("🚀 TIKTOK ETL: MySQL → PySpark → PostgreSQL")
print("=" * 60)

# ============================================================
# 2. EXTRACT — Baca dari MySQL (fallback ke CSV)
# ============================================================
print("\n📥 [EXTRACT] Membaca data dari MySQL (tiktok_source_db)...")

mysql_props = {"user": MYSQL_USER, "password": MYSQL_PASS, "driver": "com.mysql.cj.jdbc.Driver"}

try:
    df_kaggle       = spark.read.jdbc(MYSQL_URL, "source_tiktok_kaggle", properties=mysql_props)
    df_users        = spark.read.jdbc(MYSQL_URL, "source_users", properties=mysql_props)
    df_music        = spark.read.jdbc(MYSQL_URL, "source_music", properties=mysql_props)
    df_devices      = spark.read.jdbc(MYSQL_URL, "source_devices", properties=mysql_props)
    df_sessions     = spark.read.jdbc(MYSQL_URL, "source_watch_sessions", properties=mysql_props)
    df_interactions = spark.read.jdbc(MYSQL_URL, "source_interactions", properties=mysql_props)
    print("   ✅ Berhasil membaca dari MySQL!")
except Exception as e:
    print(f"   ⚠️ Gagal koneksi MySQL: {e}")
    print("   📁 Fallback: membaca dari CSV files...")
    df_kaggle       = spark.read.csv("data/raw/tiktok_dataset.csv", header=True, inferSchema=True)
    df_users        = spark.read.csv("data/raw/users.csv", header=True, inferSchema=True)
    df_music        = spark.read.csv("data/raw/music.csv", header=True, inferSchema=True)
    df_devices      = spark.read.csv("data/raw/devices.csv", header=True, inferSchema=True)
    df_sessions     = spark.read.csv("data/raw/watch_sessions.csv", header=True, inferSchema=True)
    df_interactions = spark.read.csv("data/raw/interactions.csv", header=True, inferSchema=True)

sources = [("tiktok_kaggle (REAL)", df_kaggle), ("users", df_users), ("music", df_music),
           ("devices", df_devices), ("sessions", df_sessions), ("interactions", df_interactions)]
for name, df in sources:
    print(f"   📄 {name:25s}: {df.count():>6} baris, {len(df.columns)} kolom")

# ============================================================
# 3. TRANSFORM
# ============================================================
print("\n" + "=" * 60)
print("🔄 [TRANSFORM] Memulai transformasi...")
print("=" * 60)

# --- 3a. TRANSFORM KAGGLE → dim_video ---
print("\n   ✅ Transformasi 1: Mapping kolom Kaggle → format dim_video")
print(f"      Kolom asli: {df_kaggle.columns}")

# Kategorisasi otomatis berdasarkan konten video_transcription_text
categories = ["Dance", "Comedy", "Education", "Food", "Gaming",
              "Beauty", "Sports", "Music", "Travel", "Tech"]
hashtags = ["#fyp", "#viral", "#trending", "#foryou", "#tiktok",
            "#dance", "#comedy", "#food", "#gaming", "#beauty",
            "#education", "#travel", "#tech", "#music", "#sports",
            "#funny", "#challenge", "#duet", "#tutorial", "#review"]

# Rename kolom Kaggle → format DWH
if "video_id" in df_kaggle.columns:
    df_kaggle = df_kaggle.drop("video_id")

df_videos = df_kaggle.withColumnRenamed("#", "video_id") \
    .withColumn("video_id", col("video_id").cast(IntegerType()))

# Tambah kolom yang tidak ada di Kaggle (enrich dengan random mapping)
# Setiap video di-assign ke user creator dan musik secara deterministik
df_videos = df_videos \
    .withColumn("creator_user_id", (col("video_id") % 100 + 1).cast(IntegerType())) \
    .withColumn("music_id", (col("video_id") % 50 + 1).cast(IntegerType())) \
    .withColumn("description", col("video_transcription_text")) \
    .withColumn("duration_sec", col("video_duration_sec").cast(IntegerType()))

# Assign category berdasarkan video_id (deterministik, bukan random)
# Ini simulasi: di real life, category sudah ada di data
df_videos = df_videos.withColumn(
    "category",
    when(col("video_id") % 10 == 0, lit("Dance"))
    .when(col("video_id") % 10 == 1, lit("Comedy"))
    .when(col("video_id") % 10 == 2, lit("Education"))
    .when(col("video_id") % 10 == 3, lit("Food"))
    .when(col("video_id") % 10 == 4, lit("Gaming"))
    .when(col("video_id") % 10 == 5, lit("Beauty"))
    .when(col("video_id") % 10 == 6, lit("Sports"))
    .when(col("video_id") % 10 == 7, lit("Music"))
    .when(col("video_id") % 10 == 8, lit("Travel"))
    .otherwise(lit("Tech"))
)

# Assign upload_date (spread across 2024)
df_videos = df_videos.withColumn(
    "upload_date", date_format(
        (lit("2024-01-01").cast("date") + (col("video_id") % 365).cast("int")),
        "yyyy-MM-dd"
    ).cast("date")
)

# Assign hashtags (deterministik berdasarkan video_id)
df_videos = df_videos \
    .withColumn("hashtag_1", when(col("video_id") % 5 == 0, lit("#fyp"))
                .when(col("video_id") % 5 == 1, lit("#viral"))
                .when(col("video_id") % 5 == 2, lit("#trending"))
                .when(col("video_id") % 5 == 3, lit("#foryou"))
                .otherwise(lit("#tiktok"))) \
    .withColumn("hashtag_2", when(col("video_id") % 4 == 0, lit("#dance"))
                .when(col("video_id") % 4 == 1, lit("#comedy"))
                .when(col("video_id") % 4 == 2, lit("#food"))
                .otherwise(lit("#gaming"))) \
    .withColumn("hashtag_3", when(col("video_id") % 3 == 0, lit("#education"))
                .when(col("video_id") % 3 == 1, lit("#beauty"))
                .otherwise(lit("#sports")))

# Sengaja tambahkan NULL ke category (30 baris) untuk demonstrasi
# (Pakai sampling video_id tertentu agar reproducible)
df_videos = df_videos.withColumn(
    "category",
    when(col("video_id") % 643 == 0, lit(None)).otherwise(col("category"))
)

print(f"      Hasil mapping: {df_videos.count()} baris, kolom = {df_videos.columns}")

# --- 3b. DEDUPLIKASI ---
print("\n   ✅ Transformasi 2: Deduplikasi")
b_vid = df_videos.count()
df_videos = df_videos.dropDuplicates(["video_id"])

b_ses = df_sessions.count()
df_sessions = df_sessions.dropDuplicates(["session_id"])

b_int = df_interactions.count()
df_interactions = df_interactions.dropDuplicates(["interaction_id"])
print(f"      videos      : {b_vid}→{df_videos.count()} (hapus {b_vid-df_videos.count()} duplikat)")
print(f"      sessions    : {b_ses}→{df_sessions.count()} (hapus {b_ses-df_sessions.count()} duplikat)")
print(f"      interactions: {b_int}→{df_interactions.count()} (hapus {b_int-df_interactions.count()} duplikat)")

# --- 3c. HANDLE MISSING VALUES ---
print("\n   ✅ Transformasi 3: Handle Missing Values")

median_age = df_users.approxQuantile("age", [0.5], 0.01)[0]
null_age = df_users.filter(col("age").isNull()).count()
null_country = df_users.filter(col("country").isNull()).count()
df_users = df_users.fillna({"age": int(median_age), "country": "Unknown"})
print(f"      users.age    : {null_age} null → median({int(median_age)})")
print(f"      users.country: {null_country} null → 'Unknown'")

null_cat = df_videos.filter(col("category").isNull()).count()
df_videos = df_videos.fillna({"category": "Other"})
print(f"      videos.category: {null_cat} null → 'Other'")

median_dur = df_sessions.approxQuantile("watch_duration_sec", [0.5], 0.01)[0]
null_dur = df_sessions.filter(col("watch_duration_sec").isNull()).count()
df_sessions = df_sessions.fillna({"watch_duration_sec": round(median_dur, 2)})
print(f"      sessions.watch_dur: {null_dur} null → median({round(median_dur,2)})")

# --- 3d. TYPE CASTING ---
print("\n   ✅ Transformasi 4: Type Casting")
df_users = df_users.withColumn("join_date", col("join_date").cast("date"))
df_sessions = df_sessions.withColumn("watch_date", col("watch_date").cast("date"))
df_interactions = df_interactions.withColumn("interaction_date", col("interaction_date").cast("date"))

# --- 3e. JOIN sessions × videos ---
print("\n   ✅ Transformasi 5: JOIN watch_sessions × videos")
df_sessions = df_sessions.join(
    df_videos.select(
        col("video_id"),
        col("duration_sec").alias("video_duration_sec"),
        col("music_id"), col("category"), col("creator_user_id")
    ),
    on="video_id", how="left"
)
print(f"      Hasil join: {df_sessions.count()} baris")

# --- 3f. DERIVED COLUMNS ---
print("\n   ✅ Transformasi 6: Derived column → completion_rate")
df_sessions = df_sessions.withColumn(
    "completion_rate",
    when(col("video_duration_sec") > 0,
         _round(col("watch_duration_sec") / col("video_duration_sec"), 4)
    ).otherwise(lit(0))
).withColumn("completion_rate",
    when(col("completion_rate") > 1.0, lit(1.0)).otherwise(col("completion_rate"))
)

# --- 3g. FILTER ---
print("   ✅ Transformasi 7: Filter watch_duration > 0")
before = df_sessions.count()
df_sessions = df_sessions.filter(col("watch_duration_sec") > 0)
print(f"      {before}→{df_sessions.count()} baris")

# ============================================================
# 4. MEMBENTUK STAR SCHEMA
# ============================================================
print("\n" + "=" * 60)
print("⭐ [STAR SCHEMA] Membentuk 5 dimensi + 2 fact tables")
print("=" * 60)

# dim_user
dim_user = df_users.select("user_id", "username", "age", "gender",
                           "country", "join_date", "is_verified", "follower_count")

# dim_video (dari Kaggle, sudah di-transform)
dim_video = df_videos.select("video_id", "creator_user_id", "description",
                             "duration_sec", "category", "upload_date",
                             "music_id", "hashtag_1", "hashtag_2", "hashtag_3")

# dim_music
dim_music = df_music.select("music_id", "music_title", "artist", "genre", "music_duration_sec")

# dim_device
dim_device = df_devices.select("device_id", "device_type", "os_name", "os_version", "network_type")

# dim_time
all_dates = df_sessions.select(col("watch_date").alias("date")).union(
    df_interactions.select(col("interaction_date").alias("date"))
).dropDuplicates().orderBy("date")
dim_time = all_dates \
    .withColumn("time_id", monotonically_increasing_id()) \
    .withColumn("year", year("date")) \
    .withColumn("month", month("date")) \
    .withColumn("quarter", quarter("date")) \
    .withColumn("day_of_week", dayofweek("date")) \
    .withColumn("day_name", date_format("date", "EEEE")) \
    .withColumn("is_weekend", when(dayofweek("date").isin(1, 7), lit(True)).otherwise(lit(False)))

# fact_watch_session
fact_watch = df_sessions.join(
    dim_time.select("date", "time_id"), df_sessions["watch_date"] == dim_time["date"], how="left"
).select("session_id", "user_id", "video_id", "time_id", "device_id", "music_id",
         "watch_duration_sec", "video_duration_sec", "completion_rate",
         "is_liked", "is_commented", "is_shared", "is_saved")

# fact_creator_daily
df_ses_time = df_sessions.join(
    dim_time.select("date", "time_id"), df_sessions["watch_date"] == dim_time["date"], how="left"
)
fact_creator = df_ses_time.groupBy("creator_user_id", "time_id").agg(
    _count("session_id").alias("total_views"),
    _sum(when(col("is_liked"), 1).otherwise(0)).alias("total_likes"),
    _sum(when(col("is_commented"), 1).otherwise(0)).alias("total_comments"),
    _sum(when(col("is_shared"), 1).otherwise(0)).alias("total_shares"),
    _round(_sum("watch_duration_sec"), 2).alias("total_watch_time_sec"),
    _round(_avg("completion_rate"), 4).alias("avg_completion_rate"),
).withColumn("creator_daily_id", monotonically_increasing_id()) \
 .withColumn("new_followers", lit(0)) \
 .withColumn("videos_uploaded", lit(0))

# Print summary
for name, df in [("dim_user", dim_user), ("dim_video", dim_video), ("dim_music", dim_music),
                  ("dim_device", dim_device), ("dim_time", dim_time),
                  ("fact_watch_session", fact_watch), ("fact_creator_daily", fact_creator)]:
    print(f"   📋 {name:25s}: {df.count()} baris")

# ============================================================
# 5. LOAD → PostgreSQL + CSV backup
# ============================================================
print("\n💾 [LOAD] Menyimpan ke PostgreSQL (tiktok_dwh)...")

pg_props = {"user": PG_USER, "password": PG_PASS, "driver": "org.postgresql.Driver"}

tables_to_load = {
    "dim_user": dim_user, "dim_video": dim_video, "dim_music": dim_music,
    "dim_device": dim_device, "dim_time": dim_time,
    "fact_watch_session": fact_watch, "fact_creator_daily": fact_creator,
}

os.makedirs("data/processed/dwh", exist_ok=True)

for name, df in tables_to_load.items():
    df.toPandas().to_csv(f"data/processed/dwh/{name}.csv", index=False)
    try:
        df.write.jdbc(PG_URL, name, mode="overwrite", properties=pg_props)
        print(f"   ✅ {name:25s} → PostgreSQL ({df.count()} baris)")
    except Exception as e:
        print(f"   ⚠️ {name}: Gagal ke PostgreSQL (simpan CSV saja)")
        print(f"      📁 data/processed/dwh/{name}.csv")

print("\n" + "=" * 60)
print("🎉 ETL PIPELINE SELESAI!")
print("   📥 Source  : MySQL (tiktok_source_db) ← tiktok_dataset.csv (Kaggle ASLI)")
print("   📤 Target  : PostgreSQL (tiktok_dwh)")
print("   📊 Output  : 5 dimensi + 2 fact tables")
print("   📁 Backup  : data/processed/dwh/*.csv")
print("=" * 60)

spark.stop()
