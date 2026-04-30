from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lit, year, month, quarter, dayofweek, date_format,
    sum as _sum, avg as _avg, count as _count, max as _max,
    round as _round, monotonically_increasing_id, coalesce
)
from pyspark.sql.types import *

import os
from pyspark.sql import SparkSession

# Set HADOOP_HOME secara manual di dalam script
os.environ["HADOOP_HOME"] = r"C:\hadoop"
# Tambahkan path bin ke PATH sistem
os.environ["PATH"] += os.pathsep + r"C:\hadoop\bin"

spark = SparkSession.builder \
    .appName("TikTokETL") \
    .config("spark.driver.extraJavaOptions", "--add-opens=java.base/java.nio=ALL-UNNAMED") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("=" * 60)
print("🚀 TIKTOK ETL PIPELINE - PySpark")
print("=" * 60)

# ============================================================
# 2. EXTRACT
# ============================================================
print("\n📥 [EXTRACT] Membaca data dari 6 sumber...")
df_users = spark.read.csv("data/raw/users.csv", header=True, inferSchema=True)
df_videos = spark.read.csv("data/raw/videos.csv", header=True, inferSchema=True)
df_music = spark.read.csv("data/raw/music.csv", header=True, inferSchema=True)
df_devices = spark.read.csv("data/raw/devices.csv", header=True, inferSchema=True)
df_sessions = spark.read.csv("data/raw/watch_sessions.csv", header=True, inferSchema=True)
df_interactions = spark.read.csv("data/raw/interactions.csv", header=True, inferSchema=True)

for name, df in [("users", df_users), ("videos", df_videos), ("music", df_music),
                  ("devices", df_devices), ("sessions", df_sessions), ("interactions", df_interactions)]:
    print(f"   {name}: {df.count()} baris, {len(df.columns)} kolom")

# ============================================================
# 3. TRANSFORM
# ============================================================
print("\n🔄 [TRANSFORM] Memulai transformasi...")

# --- 3a. DEDUPLIKASI ---
print("\n   ✅ 3a. Deduplikasi...")
b_vid = df_videos.count()
b_ses = df_sessions.count()
b_int = df_interactions.count()
df_videos = df_videos.dropDuplicates(["video_id"])
df_sessions = df_sessions.dropDuplicates(["session_id"])
df_interactions = df_interactions.dropDuplicates(["interaction_id"])
print(f"      videos: {b_vid} → {df_videos.count()}")
print(f"      sessions: {b_ses} → {df_sessions.count()}")
print(f"      interactions: {b_int} → {df_interactions.count()}")

# --- 3b. MISSING VALUES ---
print("   ✅ 3b. Handle missing values...")
# Users: isi age dengan median, country dengan 'Unknown'
median_age = df_users.approxQuantile("age", [0.5], 0.01)[0]
df_users = df_users.fillna({"age": int(median_age), "country": "Unknown"})
# Videos: isi category dengan 'Other'
df_videos = df_videos.fillna({"category": "Other"})
# Sessions: isi watch_duration dengan median
median_dur = df_sessions.approxQuantile("watch_duration_sec", [0.5], 0.01)[0]
df_sessions = df_sessions.fillna({"watch_duration_sec": round(median_dur, 2)})
print(f"      Median age: {median_age}, Median watch_dur: {round(median_dur,2)}")

# --- 3c. TYPE CASTING ---
print("   ✅ 3c. Type casting...")
df_users = df_users.withColumn("join_date", col("join_date").cast("date"))
df_videos = df_videos.withColumn("upload_date", col("upload_date").cast("date"))
df_sessions = df_sessions.withColumn("watch_date", col("watch_date").cast("date"))
df_interactions = df_interactions.withColumn("interaction_date", col("interaction_date").cast("date"))

# --- 3d. DERIVED COLUMNS ---
print("   ✅ 3d. Derived columns...")
# Hitung completion_rate
df_sessions = df_sessions.join(
    df_videos.select("video_id", col("duration_sec").alias("video_duration_sec")),
    on="video_id", how="left"
)
df_sessions = df_sessions.withColumn(
    "completion_rate",
    when(col("video_duration_sec") > 0,
         _round(col("watch_duration_sec") / col("video_duration_sec"), 4)
    ).otherwise(0)
)
# Cap completion_rate di 1.0
df_sessions = df_sessions.withColumn(
    "completion_rate",
    when(col("completion_rate") > 1.0, 1.0).otherwise(col("completion_rate"))
)

# --- 3e. FILTER ---
print("   ✅ 3e. Filtering...")
df_sessions = df_sessions.filter(col("watch_duration_sec") > 0)
print(f"      Sessions setelah filter: {df_sessions.count()}")

# --- 3f. JOIN sessions + videos untuk dapatkan music_id ---
print("   ✅ 3f. Join sessions dengan video metadata...")
df_sessions = df_sessions.join(
    df_videos.select("video_id", "music_id", "category", "creator_user_id"),
    on="video_id", how="left"
)

# ============================================================
# 4. MEMBENTUK STAR SCHEMA
# ============================================================
print("\n⭐ [LOAD] Membentuk Star Schema...")

# --- dim_user ---
dim_user = df_users.select("user_id", "username", "age", "gender",
                           "country", "join_date", "is_verified", "follower_count")
print(f"   dim_user: {dim_user.count()} baris")

# --- dim_video ---
dim_video = df_videos.select("video_id", "creator_user_id", "description",
                             "duration_sec", "category", "upload_date",
                             "hashtag_1", "hashtag_2", "hashtag_3")
print(f"   dim_video: {dim_video.count()} baris")

# --- dim_music ---
dim_music = df_music.select("music_id", "music_title", "artist", "genre", "music_duration_sec")
print(f"   dim_music: {dim_music.count()} baris")

# --- dim_device ---
dim_device = df_devices.select("device_id", "device_type", "os_name", "os_version", "network_type")
print(f"   dim_device: {dim_device.count()} baris")

# --- dim_time ---
all_dates = df_sessions.select(col("watch_date").alias("date")).union(
    df_interactions.select(col("interaction_date").alias("date"))
).dropDuplicates()
dim_time = all_dates.withColumn("time_id", monotonically_increasing_id()) \
    .withColumn("year", year("date")) \
    .withColumn("month", month("date")) \
    .withColumn("quarter", quarter("date")) \
    .withColumn("day_of_week", dayofweek("date")) \
    .withColumn("day_name", date_format("date", "EEEE")) \
    .withColumn("is_weekend", when(dayofweek("date").isin(1, 7), True).otherwise(False))
print(f"   dim_time: {dim_time.count()} baris")

# --- fact_watch_session ---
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
print(f"   fact_watch_session: {fact_watch.count()} baris")

# --- fact_creator_daily (agregasi dari sessions + interactions) ---
creator_sessions = df_sessions.join(
    dim_time.select("date", "time_id"),
    df_sessions["watch_date"] == dim_time["date"], how="left"
).groupBy("creator_user_id", "time_id").agg(
    _count("session_id").alias("total_views"),
    _sum(when(col("is_liked"), 1).otherwise(0)).alias("total_likes"),
    _sum(when(col("is_commented"), 1).otherwise(0)).alias("total_comments"),
    _sum(when(col("is_shared"), 1).otherwise(0)).alias("total_shares"),
    _round(_sum("watch_duration_sec"), 2).alias("total_watch_time_sec"),
    _round(_avg("completion_rate"), 4).alias("avg_completion_rate"),
)
# Hitung videos_uploaded per creator per hari
videos_per_day = df_videos.join(
    dim_time.select("date", "time_id"),
    df_videos["upload_date"] == dim_time["date"], how="left"
).groupBy(col("creator_user_id"), col("time_id")).agg(
    _count("video_id").alias("videos_uploaded")
)
fact_creator = creator_sessions.join(
    videos_per_day, on=["creator_user_id", "time_id"], how="left"
).fillna({"videos_uploaded": 0})
fact_creator = fact_creator.withColumn("new_followers", lit(0))  # placeholder
fact_creator = fact_creator.withColumn("creator_daily_id", monotonically_increasing_id())
print(f"   fact_creator_daily: {fact_creator.count()} baris")

# ============================================================
# 5. SIMPAN KE DATA WAREHOUSE
# ============================================================
print("\n💾 [LOAD] Menyimpan ke DWH...")
os.makedirs("data/processed/dwh", exist_ok=True)

tables = {
    "dim_user": dim_user, "dim_video": dim_video, "dim_music": dim_music,
    "dim_device": dim_device, "dim_time": dim_time,
    "fact_watch_session": fact_watch, "fact_creator_daily": fact_creator,
}
for name, df in tables.items():
    df.write.mode("overwrite").parquet(f"data/processed/dwh/{name}")
    df.toPandas().to_csv(f"data/processed/dwh/{name}.csv", index=False)
    print(f"   ✅ {name} saved ({df.count()} baris)")

print("\n" + "=" * 60)
print("🎉 ETL PIPELINE SELESAI! Data Warehouse siap digunakan.")
print("=" * 60)
spark.stop()