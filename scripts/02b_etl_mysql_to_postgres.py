"""
02b_etl_mysql_to_postgres.py
ETL Pipeline: MySQL (Source DB) → PySpark Transform → PostgreSQL (Data Warehouse)

Alur:
  1. EXTRACT dari MySQL (phpMyAdmin) - tiktok_source_db
  2. TRANSFORM dengan PySpark (dedup, null, join, derive, filter, aggregate)
  3. LOAD ke PostgreSQL - tiktok_dwh (Star Schema: 5 dim + 2 fact)

Prerequisite:
  - MySQL running + data sudah ada (jalankan 02a_load_csv_to_mysql.py)
  - PostgreSQL running
  - pip install pyspark pandas psycopg2-binary sqlalchemy pymysql
  - Download JDBC drivers:
    • MySQL: https://dev.mysql.com/downloads/connector/j/
    • PostgreSQL: https://jdbc.postgresql.org/download/
    Taruh di folder drivers/ atau sesuaikan path di bawah
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lit, year, month, quarter, dayofweek, date_format,
    sum as _sum, avg as _avg, count as _count,
    round as _round, monotonically_increasing_id
)

import os

# ============================================================
# KONFIGURASI - SESUAIKAN DENGAN SETUP KAMU
# ============================================================
# MySQL
MYSQL_HOST = "localhost"
MYSQL_PORT = "3306"
MYSQL_DB   = "tiktok_source_db"
MYSQL_USER = "root"
MYSQL_PASS = ""

# PostgreSQL
PG_HOST = "localhost"
PG_PORT = "5432"
PG_DB   = "tiktok_dwh"
PG_USER = "postgres"
PG_PASS = "postgres"

# JDBC URLs
MYSQL_URL = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}"
PG_URL    = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"

# JDBC Driver paths — sesuaikan lokasi file .jar
# Download dari:
#   MySQL: https://dev.mysql.com/downloads/connector/j/
#   PostgreSQL: https://jdbc.postgresql.org/download/
MYSQL_DRIVER_PATH = "drivers/mysql-connector-j-8.3.0.jar"
PG_DRIVER_PATH    = "drivers/postgresql-42.7.1.jar"

# ============================================================
# 1. INISIALISASI SPARK
# ============================================================
# Cek apakah driver JAR tersedia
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
# 2. EXTRACT — Baca dari MySQL
# ============================================================
print("\n📥 [EXTRACT] Membaca data dari MySQL (tiktok_source_db)...")

mysql_props = {"user": MYSQL_USER, "password": MYSQL_PASS, "driver": "com.mysql.cj.jdbc.Driver"}

# Coba baca dari MySQL; jika gagal, fallback ke CSV
try:
    df_users        = spark.read.jdbc(MYSQL_URL, "source_users", properties=mysql_props)
    df_videos       = spark.read.jdbc(MYSQL_URL, "source_videos", properties=mysql_props)
    df_music        = spark.read.jdbc(MYSQL_URL, "source_music", properties=mysql_props)
    df_devices      = spark.read.jdbc(MYSQL_URL, "source_devices", properties=mysql_props)
    df_sessions     = spark.read.jdbc(MYSQL_URL, "source_watch_sessions", properties=mysql_props)
    df_interactions = spark.read.jdbc(MYSQL_URL, "source_interactions", properties=mysql_props)
    print("   ✅ Berhasil membaca dari MySQL!")
except Exception as e:
    print(f"   ⚠️ Gagal koneksi MySQL: {e}")
    print("   📁 Fallback: membaca dari CSV files...")
    df_users        = spark.read.csv("data/raw/users.csv", header=True, inferSchema=True)
    df_videos       = spark.read.csv("data/raw/videos.csv", header=True, inferSchema=True)
    df_music        = spark.read.csv("data/raw/music.csv", header=True, inferSchema=True)
    df_devices      = spark.read.csv("data/raw/devices.csv", header=True, inferSchema=True)
    df_sessions     = spark.read.csv("data/raw/watch_sessions.csv", header=True, inferSchema=True)
    df_interactions = spark.read.csv("data/raw/interactions.csv", header=True, inferSchema=True)

sources = [("users", df_users), ("videos", df_videos), ("music", df_music),
           ("devices", df_devices), ("sessions", df_sessions), ("interactions", df_interactions)]
for name, df in sources:
    print(f"   📄 {name:20s}: {df.count():>5} baris, {len(df.columns)} kolom")

# ============================================================
# 3. TRANSFORM (sama seperti sebelumnya)
# ============================================================
print("\n🔄 [TRANSFORM] Memulai transformasi...")

# 3a. Deduplikasi
print("   ✅ 1. Deduplikasi")
b_vid, b_ses, b_int = df_videos.count(), df_sessions.count(), df_interactions.count()
df_videos = df_videos.dropDuplicates(["video_id"])
df_sessions = df_sessions.dropDuplicates(["session_id"])
df_interactions = df_interactions.dropDuplicates(["interaction_id"])
print(f"      videos: {b_vid}→{df_videos.count()}, sessions: {b_ses}→{df_sessions.count()}, interactions: {b_int}→{df_interactions.count()}")

# 3b. Missing Values
print("   ✅ 2. Handle Missing Values")
median_age = df_users.approxQuantile("age", [0.5], 0.01)[0]
df_users = df_users.fillna({"age": int(median_age), "country": "Unknown"})
df_videos = df_videos.fillna({"category": "Other"})
median_dur = df_sessions.approxQuantile("watch_duration_sec", [0.5], 0.01)[0]
df_sessions = df_sessions.fillna({"watch_duration_sec": round(median_dur, 2)})

# 3c. Type Casting
print("   ✅ 3. Type Casting")
df_users = df_users.withColumn("join_date", col("join_date").cast("date"))
df_videos = df_videos.withColumn("upload_date", col("upload_date").cast("date"))
df_sessions = df_sessions.withColumn("watch_date", col("watch_date").cast("date"))
df_interactions = df_interactions.withColumn("interaction_date", col("interaction_date").cast("date"))

# 3d. JOIN sessions × videos
print("   ✅ 4. JOIN sessions × videos")
df_sessions = df_sessions.join(
    df_videos.select(col("video_id"), col("duration_sec").alias("video_duration_sec"),
                     col("music_id"), col("category"), col("creator_user_id")),
    on="video_id", how="left"
)

# 3e. Derived Columns
print("   ✅ 5. Derived: completion_rate")
df_sessions = df_sessions.withColumn(
    "completion_rate",
    when(col("video_duration_sec") > 0,
         _round(col("watch_duration_sec") / col("video_duration_sec"), 4)
    ).otherwise(lit(0))
).withColumn("completion_rate",
    when(col("completion_rate") > 1.0, lit(1.0)).otherwise(col("completion_rate"))
)

# 3f. Filter
print("   ✅ 6. Filter watch_duration > 0")
df_sessions = df_sessions.filter(col("watch_duration_sec") > 0)

# ============================================================
# 4. MEMBENTUK STAR SCHEMA
# ============================================================
print("\n⭐ [STAR SCHEMA] Membentuk dimensi + fact tables...")

dim_user = df_users.select("user_id", "username", "age", "gender",
                           "country", "join_date", "is_verified", "follower_count")

dim_video = df_videos.select("video_id", "creator_user_id", "description",
                             "duration_sec", "category", "upload_date",
                             "music_id", "hashtag_1", "hashtag_2", "hashtag_3")

dim_music = df_music.select("music_id", "music_title", "artist", "genre", "music_duration_sec")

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

for name, df in [("dim_user", dim_user), ("dim_video", dim_video), ("dim_music", dim_music),
                  ("dim_device", dim_device), ("dim_time", dim_time),
                  ("fact_watch_session", fact_watch), ("fact_creator_daily", fact_creator)]:
    print(f"   📋 {name:25s}: {df.count()} baris")

# ============================================================
# 5. LOAD — Simpan ke PostgreSQL + CSV backup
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
    # Simpan ke CSV (backup / untuk reporting)
    df.toPandas().to_csv(f"data/processed/dwh/{name}.csv", index=False)

    # Simpan ke PostgreSQL
    try:
        df.write.jdbc(PG_URL, name, mode="overwrite", properties=pg_props)
        print(f"   ✅ {name:25s} → PostgreSQL ({df.count()} baris)")
    except Exception as e:
        print(f"   ⚠️ {name}: Gagal ke PostgreSQL ({e})")
        print(f"      📁 Tersimpan di CSV: data/processed/dwh/{name}.csv")

print("\n" + "=" * 60)
print("🎉 ETL PIPELINE SELESAI!")
print("   📥 Source  : MySQL (tiktok_source_db)")
print("   📤 Target  : PostgreSQL (tiktok_dwh)")
print("   📊 Output  : 5 dimensi + 2 fact tables")
print("   📁 Backup  : data/processed/dwh/*.csv")
print("=" * 60)

spark.stop()
