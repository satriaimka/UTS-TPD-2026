"""
02_etl_pyspark.py
ETL Pipeline TikTok Data Warehouse menggunakan PySpark
Input:  data/raw/*.csv (6 file)
Output: data/processed/dwh/ (5 dim tables + 2 fact tables)
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lit, year, month, quarter, dayofweek, date_format,
    sum as _sum, avg as _avg, count as _count,
    round as _round, monotonically_increasing_id
)
from pyspark.sql.types import *
import os

# ============================================================
# 1. INISIALISASI SPARK SESSION
# ============================================================
spark = SparkSession.builder \
    .appName("TikTok_ETL_Pipeline") \
    .master("local[*]") \
    .config("spark.driver.memory", "4g") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print("🚀 TIKTOK ETL PIPELINE - PySpark")
print("=" * 60)

# ============================================================
# 2. EXTRACT - Baca dari 6 sumber data
# ============================================================
print("\n📥 [EXTRACT] Membaca data dari 6 sumber...")

df_users = spark.read.csv("data/raw/users.csv", header=True, inferSchema=True)
df_videos = spark.read.csv("data/raw/tiktok_dataset.csv", header=True, inferSchema=True)
df_music = spark.read.csv("data/raw/music.csv", header=True, inferSchema=True)
df_devices = spark.read.csv("data/raw/devices.csv", header=True, inferSchema=True)
df_sessions = spark.read.csv("data/raw/watch_sessions.csv", header=True, inferSchema=True)
df_interactions = spark.read.csv("data/raw/interactions.csv", header=True, inferSchema=True)

sources = [("users", df_users), ("videos", df_videos), ("music", df_music),
           ("devices", df_devices), ("watch_sessions", df_sessions), ("interactions", df_interactions)]
for name, df in sources:
    print(f"   📄 {name:20s}: {df.count():>5} baris, {len(df.columns)} kolom")

# ============================================================
# 3. TRANSFORM
# ============================================================
print("\n" + "=" * 60)
print("🔄 [TRANSFORM] Memulai proses transformasi...")
print("=" * 60)

# --- 3a. DEDUPLIKASI ---
print("\n   ✅ Transformasi 1: Deduplikasi")
for name, key in [("videos", "video_id"), ("watch_sessions", "session_id"), ("interactions", "interaction_id")]:
    df = locals()[f"df_{name}" if name != "watch_sessions" else "df_sessions" if name == "watch_sessions" else f"df_{name}"]

b_vid = df_videos.count()
b_ses = df_sessions.count()
b_int = df_interactions.count()
df_videos = df_videos.dropDuplicates(["video_id"])
df_sessions = df_sessions.dropDuplicates(["session_id"])
df_interactions = df_interactions.dropDuplicates(["interaction_id"])
print(f"      videos       : {b_vid} → {df_videos.count()} (hapus {b_vid - df_videos.count()} duplikat)")
print(f"      sessions     : {b_ses} → {df_sessions.count()} (hapus {b_ses - df_sessions.count()} duplikat)")
print(f"      interactions : {b_int} → {df_interactions.count()} (hapus {b_int - df_interactions.count()} duplikat)")

# --- 3b. HANDLE MISSING VALUES ---
print("\n   ✅ Transformasi 2: Handle Missing Values")

# Users: isi age dengan median, country dengan 'Unknown'
median_age = df_users.approxQuantile("age", [0.5], 0.01)[0]
null_age = df_users.filter(col("age").isNull()).count()
null_country = df_users.filter(col("country").isNull()).count()
df_users = df_users.fillna({"age": int(median_age), "country": "Unknown"})
print(f"      users.age     : {null_age} null → diisi median ({int(median_age)})")
print(f"      users.country : {null_country} null → diisi 'Unknown'")

# Videos: isi category dengan 'Other'
null_cat = df_videos.filter(col("category").isNull()).count()
df_videos = df_videos.fillna({"category": "Other"})
print(f"      videos.category: {null_cat} null → diisi 'Other'")

# Sessions: isi watch_duration dengan median
median_dur = df_sessions.approxQuantile("watch_duration_sec", [0.5], 0.01)[0]
null_dur = df_sessions.filter(col("watch_duration_sec").isNull()).count()
df_sessions = df_sessions.fillna({"watch_duration_sec": round(median_dur, 2)})
print(f"      sessions.watch_duration: {null_dur} null → diisi median ({round(median_dur, 2)})")

# --- 3c. TYPE CASTING ---
print("\n   ✅ Transformasi 3: Type Casting")
df_users = df_users.withColumn("join_date", col("join_date").cast("date"))
df_videos = df_videos.withColumn("upload_date", col("upload_date").cast("date"))
df_sessions = df_sessions.withColumn("watch_date", col("watch_date").cast("date"))
df_interactions = df_interactions.withColumn("interaction_date", col("interaction_date").cast("date"))
print("      Konversi string → date pada join_date, upload_date, watch_date, interaction_date")

# --- 3d. JOIN sessions × videos (untuk dapatkan durasi video & metadata) ---
print("\n   ✅ Transformasi 4: JOIN watch_sessions × videos")
df_sessions = df_sessions.join(
    df_videos.select(
        col("video_id"),
        col("duration_sec").alias("video_duration_sec"),
        col("music_id"),
        col("category"),
        col("creator_user_id")
    ),
    on="video_id",
    how="left"
)
print(f"      Hasil join: {df_sessions.count()} baris")

# --- 3e. DERIVED COLUMNS ---
print("\n   ✅ Transformasi 5: Derived Columns")
# Hitung completion_rate
df_sessions = df_sessions.withColumn(
    "completion_rate",
    when(col("video_duration_sec") > 0,
         _round(col("watch_duration_sec") / col("video_duration_sec"), 4)
    ).otherwise(lit(0))
)
# Cap completion_rate di 1.0
df_sessions = df_sessions.withColumn(
    "completion_rate",
    when(col("completion_rate") > 1.0, lit(1.0)).otherwise(col("completion_rate"))
)
print("      completion_rate = watch_duration / video_duration (capped at 1.0)")

# --- 3f. FILTERING ---
print("\n   ✅ Transformasi 6: Filtering")
before = df_sessions.count()
df_sessions = df_sessions.filter(col("watch_duration_sec") > 0)
print(f"      Filter watch_duration > 0: {before} → {df_sessions.count()} baris")

# ============================================================
# 4. MEMBENTUK STAR SCHEMA
# ============================================================
print("\n" + "=" * 60)
print("⭐ [STAR SCHEMA] Membentuk tabel dimensi dan fact")
print("=" * 60)

# --- dim_user ---
dim_user = df_users.select("user_id", "username", "age", "gender",
                           "country", "join_date", "is_verified", "follower_count")
print(f"\n   📋 dim_user     : {dim_user.count()} baris")
dim_user.show(5, truncate=False)

# --- dim_video ---
dim_video = df_videos.select("video_id", "creator_user_id", "description",
                             "duration_sec", "category", "upload_date",
                             "music_id", "hashtag_1", "hashtag_2", "hashtag_3")
print(f"   📋 dim_video    : {dim_video.count()} baris")
dim_video.show(5, truncate=False)

# --- dim_music ---
dim_music = df_music.select("music_id", "music_title", "artist", "genre", "music_duration_sec")
print(f"   📋 dim_music    : {dim_music.count()} baris")
dim_music.show(5, truncate=False)

# --- dim_device ---
dim_device = df_devices.select("device_id", "device_type", "os_name", "os_version", "network_type")
print(f"   📋 dim_device   : {dim_device.count()} baris")
dim_device.show(5, truncate=False)

# --- dim_time ---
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
print(f"   📋 dim_time     : {dim_time.count()} baris")
dim_time.show(5, truncate=False)

# --- fact_watch_session ---
print("\n   🏗️ Building fact_watch_session...")
fact_watch = df_sessions.join(
    dim_time.select("date", "time_id"),
    df_sessions["watch_date"] == dim_time["date"],
    how="left"
).select(
    col("session_id"), col("user_id"), col("video_id"),
    col("time_id"), col("device_id"), col("music_id"),
    col("watch_duration_sec"), col("video_duration_sec"),
    col("completion_rate"),
    col("is_liked"), col("is_commented"), col("is_shared"), col("is_saved")
)
print(f"   📋 fact_watch_session : {fact_watch.count()} baris")
fact_watch.show(5, truncate=False)

# --- fact_creator_daily (agregasi dari sessions) ---
print("\n   🏗️ Building fact_creator_daily...")
df_ses_time = df_sessions.join(
    dim_time.select("date", "time_id"),
    df_sessions["watch_date"] == dim_time["date"],
    how="left"
)

fact_creator = df_ses_time.groupBy("creator_user_id", "time_id").agg(
    _count("session_id").alias("total_views"),
    _sum(when(col("is_liked"), 1).otherwise(0)).alias("total_likes"),
    _sum(when(col("is_commented"), 1).otherwise(0)).alias("total_comments"),
    _sum(when(col("is_shared"), 1).otherwise(0)).alias("total_shares"),
    _round(_sum("watch_duration_sec"), 2).alias("total_watch_time_sec"),
    _round(_avg("completion_rate"), 4).alias("avg_completion_rate"),
)
fact_creator = fact_creator.withColumn("creator_daily_id", monotonically_increasing_id())
fact_creator = fact_creator.withColumn("new_followers", lit(0))
fact_creator = fact_creator.withColumn("videos_uploaded", lit(0))
print(f"   📋 fact_creator_daily : {fact_creator.count()} baris")
fact_creator.show(5, truncate=False)

# ============================================================
# 5. LOAD - Simpan ke Data Warehouse
# ============================================================
print("\n" + "=" * 60)
print("💾 [LOAD] Menyimpan ke Data Warehouse...")
print("=" * 60)

os.makedirs("data/processed/dwh", exist_ok=True)

tables = {
    "dim_user": dim_user,
    "dim_video": dim_video,
    "dim_music": dim_music,
    "dim_device": dim_device,
    "dim_time": dim_time,
    "fact_watch_session": fact_watch,
    "fact_creator_daily": fact_creator,
}

for name, df in tables.items():
    # Simpan sebagai Parquet (format DWH)
    df.write.mode("overwrite").parquet(f"data/processed/dwh/{name}")
    # Simpan juga sebagai CSV (untuk review/screenshot)
    df.toPandas().to_csv(f"data/processed/dwh/{name}.csv", index=False)
    print(f"   ✅ {name:25s} → {df.count():>5} baris (Parquet + CSV)")

print("\n" + "=" * 60)
print("🎉 ETL PIPELINE SELESAI!")
print("   📂 Output: data/processed/dwh/")
print("   📊 7 tabel: 5 dimensi + 2 fact")
print("=" * 60)

spark.stop()
