# 🔧 Panduan ETL TikTok dengan PySpark (Lengkap)

## Langkah 1: Instalasi

```bash
pip install pyspark pandas numpy matplotlib seaborn
```

> Pastikan **Java JDK 8 atau 11** sudah terinstall. Download dari https://adoptium.net/ dan set `JAVA_HOME`.

---

## Langkah 2: Generate Data Dummy

Simpan sebagai `scripts/01_generate_tiktok_data.py` lalu jalankan:

```python
import pandas as pd
import numpy as np
import os
from datetime import datetime, timedelta

np.random.seed(42)
os.makedirs("data/raw", exist_ok=True)

# ============================================================
# SOURCE 1: USERS (100 baris)
# ============================================================
countries = ["Indonesia", "United States", "India", "Brazil", "Japan",
             "Germany", "United Kingdom", "South Korea", "Mexico", "Thailand"]
genders = ["Male", "Female", "Other"]

users = []
for i in range(1, 101):
    join_date = datetime(2020, 1, 1) + timedelta(days=np.random.randint(0, 1800))
    users.append({
        "user_id": i,
        "username": f"user_{i:03d}",
        "age": np.random.randint(13, 55),
        "gender": np.random.choice(genders, p=[0.45, 0.45, 0.1]),
        "country": np.random.choice(countries),
        "join_date": join_date.strftime("%Y-%m-%d"),
        "is_verified": np.random.choice([True, False], p=[0.15, 0.85]),
        "follower_count": int(np.random.lognormal(7, 2.5)),
    })
df_users = pd.DataFrame(users)
# Tambah missing values
df_users.loc[np.random.choice(df_users.index, 5, replace=False), "age"] = np.nan
df_users.loc[np.random.choice(df_users.index, 3, replace=False), "country"] = np.nan
df_users.to_csv("data/raw/users.csv", index=False)
print(f"✅ users.csv: {len(df_users)} baris")

# ============================================================
# SOURCE 2: MUSIC (50 baris)
# ============================================================
genres = ["Pop", "Hip-Hop", "EDM", "Rock", "R&B", "K-Pop", "Latin", "Indie", "Classical", "Jazz"]
artists = ["Artist_A", "Artist_B", "Artist_C", "Artist_D", "Artist_E",
           "Artist_F", "Artist_G", "Artist_H", "Artist_I", "Artist_J"]

music = []
for i in range(1, 51):
    music.append({
        "music_id": i,
        "music_title": f"Sound_{i:03d}",
        "artist": np.random.choice(artists),
        "genre": np.random.choice(genres),
        "music_duration_sec": np.random.randint(15, 180),
    })
df_music = pd.DataFrame(music)
df_music.to_csv("data/raw/music.csv", index=False)
print(f"✅ music.csv: {len(df_music)} baris")

# ============================================================
# SOURCE 3: VIDEOS (200 baris)
# ============================================================
categories = ["Dance", "Comedy", "Education", "Food", "Gaming",
              "Beauty", "Sports", "Music", "Travel", "Tech"]
hashtags_pool = ["#fyp", "#viral", "#trending", "#foryou", "#tiktok",
                 "#dance", "#comedy", "#food", "#gaming", "#beauty",
                 "#education", "#travel", "#tech", "#music", "#sports",
                 "#funny", "#challenge", "#duet", "#tutorial", "#review"]

videos = []
for i in range(1, 201):
    creator_id = np.random.randint(1, 101)
    upload_date = datetime(2024, 1, 1) + timedelta(days=np.random.randint(0, 365))
    selected_hashtags = np.random.choice(hashtags_pool, 3, replace=False)
    videos.append({
        "video_id": i,
        "creator_user_id": creator_id,
        "description": f"Video konten {np.random.choice(categories).lower()} #{i}",
        "duration_sec": np.random.choice([15, 30, 60, 90, 120, 180]),
        "category": np.random.choice(categories),
        "upload_date": upload_date.strftime("%Y-%m-%d"),
        "music_id": np.random.randint(1, 51),
        "hashtag_1": selected_hashtags[0],
        "hashtag_2": selected_hashtags[1],
        "hashtag_3": selected_hashtags[2],
    })
df_videos = pd.DataFrame(videos)
# Tambah duplikat
dup = df_videos.sample(10)
df_videos = pd.concat([df_videos, dup], ignore_index=True)
df_videos.loc[np.random.choice(df_videos.index, 8, replace=False), "category"] = np.nan
df_videos.to_csv("data/raw/videos.csv", index=False)
print(f"✅ videos.csv: {len(df_videos)} baris (termasuk duplikat)")

# ============================================================
# SOURCE 4: DEVICES (30 baris)
# ============================================================
devices = []
device_configs = [
    ("Smartphone", "Android", "13"), ("Smartphone", "Android", "14"),
    ("Smartphone", "Android", "12"), ("Smartphone", "iOS", "17"),
    ("Smartphone", "iOS", "16"), ("Smartphone", "iOS", "15"),
    ("Tablet", "Android", "13"), ("Tablet", "iOS", "17"),
    ("Tablet", "Android", "14"), ("Tablet", "iPadOS", "17"),
]
networks = ["WiFi", "4G", "5G", "3G"]
for i in range(1, 31):
    cfg = device_configs[i % len(device_configs)]
    devices.append({
        "device_id": i,
        "device_type": cfg[0],
        "os_name": cfg[1],
        "os_version": cfg[2],
        "network_type": np.random.choice(networks, p=[0.4, 0.35, 0.2, 0.05]),
    })
df_devices = pd.DataFrame(devices)
df_devices.to_csv("data/raw/devices.csv", index=False)
print(f"✅ devices.csv: {len(df_devices)} baris")

# ============================================================
# SOURCE 5: WATCH SESSIONS (500 baris)
# ============================================================
sessions = []
for i in range(1, 501):
    uid = np.random.randint(1, 101)
    vid = np.random.randint(1, 201)
    video_dur = df_videos[df_videos["video_id"] == vid]["duration_sec"].values
    video_dur = video_dur[0] if len(video_dur) > 0 else 60
    watch_dur = min(np.random.exponential(video_dur * 0.7), video_dur * 1.1)
    watch_date = datetime(2024, 1, 1) + timedelta(days=np.random.randint(0, 365))
    sessions.append({
        "session_id": i,
        "user_id": uid,
        "video_id": vid,
        "device_id": np.random.randint(1, 31),
        "watch_date": watch_date.strftime("%Y-%m-%d"),
        "watch_duration_sec": round(watch_dur, 2),
        "is_liked": np.random.choice([True, False], p=[0.25, 0.75]),
        "is_commented": np.random.choice([True, False], p=[0.08, 0.92]),
        "is_shared": np.random.choice([True, False], p=[0.05, 0.95]),
        "is_saved": np.random.choice([True, False], p=[0.10, 0.90]),
    })
df_sessions = pd.DataFrame(sessions)
# Tambah missing dan duplikat
df_sessions.loc[np.random.choice(df_sessions.index, 15, replace=False), "watch_duration_sec"] = np.nan
dup = df_sessions.sample(12)
df_sessions = pd.concat([df_sessions, dup], ignore_index=True)
df_sessions.to_csv("data/raw/watch_sessions.csv", index=False)
print(f"✅ watch_sessions.csv: {len(df_sessions)} baris (termasuk duplikat)")

# ============================================================
# SOURCE 6: INTERACTIONS (500 baris) - sumber data ke-2
# ============================================================
action_types = ["like", "comment", "share", "save", "follow"]
interactions = []
for i in range(1, 501):
    uid = np.random.randint(1, 101)
    vid = np.random.randint(1, 201)
    act_date = datetime(2024, 1, 1) + timedelta(days=np.random.randint(0, 365))
    interactions.append({
        "interaction_id": i,
        "user_id": uid,
        "video_id": vid,
        "action_type": np.random.choice(action_types, p=[0.40, 0.20, 0.15, 0.15, 0.10]),
        "interaction_date": act_date.strftime("%Y-%m-%d"),
        "comment_text": f"Komentar contoh {i}" if np.random.random() < 0.2 else None,
    })
df_interactions = pd.DataFrame(interactions)
dup = df_interactions.sample(8)
df_interactions = pd.concat([df_interactions, dup], ignore_index=True)
df_interactions.to_csv("data/raw/interactions.csv", index=False)
print(f"✅ interactions.csv: {len(df_interactions)} baris (termasuk duplikat)")

print("\n🎉 Semua data dummy berhasil di-generate di folder data/raw/")
```

---

## Langkah 3: ETL Pipeline PySpark

Simpan sebagai `scripts/02_etl_pyspark.py`:

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lit, year, month, quarter, dayofweek, date_format,
    sum as _sum, avg as _avg, count as _count, max as _max,
    round as _round, monotonically_increasing_id, coalesce
)
from pyspark.sql.types import *
import os

# ============================================================
# 1. INISIALISASI SPARK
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
```

---

## Langkah 4: OLAP & Reporting

Simpan sebagai `scripts/03_tiktok_reporting.py`:

```python
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import seaborn as sns
import os

os.makedirs("screenshots", exist_ok=True)
sns.set_theme(style="whitegrid", font_scale=1.1)

# Load DWH tables
fact_watch = pd.read_csv("data/processed/dwh/fact_watch_session.csv")
fact_creator = pd.read_csv("data/processed/dwh/fact_creator_daily.csv")
dim_user = pd.read_csv("data/processed/dwh/dim_user.csv")
dim_video = pd.read_csv("data/processed/dwh/dim_video.csv")
dim_music = pd.read_csv("data/processed/dwh/dim_music.csv")
dim_time = pd.read_csv("data/processed/dwh/dim_time.csv")
dim_device = pd.read_csv("data/processed/dwh/dim_device.csv")

# Join untuk analisis
df = fact_watch.merge(dim_user, on="user_id", how="left") \
    .merge(dim_video, on="video_id", how="left") \
    .merge(dim_music, on="music_id", how="left") \
    .merge(dim_time, on="time_id", how="left") \
    .merge(dim_device, on="device_id", how="left")
print(f"📊 Data gabungan: {len(df)} baris, {len(df.columns)} kolom")

# ============================================================
# REPORT 1: Top 10 Video Terpopuler (Views)
# ============================================================
top_videos = df.groupby("video_id").agg(
    total_views=("session_id", "count"),
    total_likes=("is_liked", "sum")
).sort_values("total_views", ascending=False).head(10)

fig, ax = plt.subplots(figsize=(12, 6))
colors = sns.color_palette("magma", 10)
ax.barh(range(len(top_videos)), top_videos["total_views"], color=colors)
ax.set_yticks(range(len(top_videos)))
ax.set_yticklabels([f"Video {vid}" for vid in top_videos.index])
ax.set_title("🎬 Top 10 Video dengan Views Terbanyak", fontsize=14, fontweight="bold")
ax.set_xlabel("Jumlah Views")
ax.invert_yaxis()
plt.tight_layout()
plt.savefig("screenshots/report_01_top_videos.png", dpi=150)
plt.close()
print("✅ Report 1: Top 10 Videos saved")

# ============================================================
# REPORT 2: Tren Watch Time Bulanan
# ============================================================
monthly = df.groupby("month")["watch_duration_sec"].sum().reset_index()
monthly["watch_hours"] = monthly["watch_duration_sec"] / 3600

fig, ax = plt.subplots(figsize=(12, 6))
ax.plot(monthly["month"], monthly["watch_hours"], marker="o", linewidth=2.5,
        color="#e74c3c", markersize=8)
ax.fill_between(monthly["month"], monthly["watch_hours"], alpha=0.15, color="#e74c3c")
ax.set_title("⏱️ Tren Total Watch Time per Bulan (2024)", fontsize=14, fontweight="bold")
ax.set_xlabel("Bulan")
ax.set_ylabel("Total Watch Time (Jam)")
ax.set_xticks(range(1, 13))
ax.set_xticklabels(["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"])
plt.tight_layout()
plt.savefig("screenshots/report_02_trend_watchtime.png", dpi=150)
plt.close()
print("✅ Report 2: Trend Watch Time saved")

# ============================================================
# REPORT 3: Distribusi Kategori Video (Pie)
# ============================================================
cat_dist = df.groupby("category")["session_id"].count().sort_values(ascending=False)

fig, ax = plt.subplots(figsize=(9, 9))
colors_pie = sns.color_palette("Set2", len(cat_dist))
wedges, texts, autotexts = ax.pie(cat_dist, labels=cat_dist.index, autopct="%1.1f%%",
                                   colors=colors_pie, startangle=90, textprops={"fontsize": 10})
ax.set_title("📱 Distribusi Kategori Video yang Ditonton", fontsize=14, fontweight="bold")
plt.tight_layout()
plt.savefig("screenshots/report_03_category_pie.png", dpi=150)
plt.close()
print("✅ Report 3: Category Pie saved")

# ============================================================
# REPORT 4: Engagement per Hari dalam Seminggu (Heatmap)
# ============================================================
engagement = df.groupby("day_name").agg(
    likes=("is_liked", "sum"),
    comments=("is_commented", "sum"),
    shares=("is_shared", "sum"),
    saves=("is_saved", "sum"),
)
day_order = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
engagement = engagement.reindex([d for d in day_order if d in engagement.index])

fig, ax = plt.subplots(figsize=(10, 6))
sns.heatmap(engagement, annot=True, fmt=".0f", cmap="YlOrRd", ax=ax, linewidths=0.5)
ax.set_title("🔥 Engagement per Hari dalam Seminggu", fontsize=14, fontweight="bold")
ax.set_ylabel("")
plt.tight_layout()
plt.savefig("screenshots/report_04_engagement_heatmap.png", dpi=150)
plt.close()
print("✅ Report 4: Engagement Heatmap saved")

# ============================================================
# REPORT 5: Like/Comment/Share per Kategori (Grouped Bar)
# ============================================================
eng_cat = df.groupby("category").agg(
    Likes=("is_liked", "sum"),
    Comments=("is_commented", "sum"),
    Shares=("is_shared", "sum"),
).sort_values("Likes", ascending=False)

fig, ax = plt.subplots(figsize=(14, 6))
eng_cat.plot(kind="bar", ax=ax, color=["#e74c3c", "#3498db", "#2ecc71"])
ax.set_title("📊 Engagement per Kategori Video", fontsize=14, fontweight="bold")
ax.set_xlabel("Kategori")
ax.set_ylabel("Jumlah")
ax.legend(title="Tipe Interaksi")
plt.xticks(rotation=45)
plt.tight_layout()
plt.savefig("screenshots/report_05_engagement_category.png", dpi=150)
plt.close()
print("✅ Report 5: Engagement per Category saved")

# ============================================================
# REPORT 6: Distribusi Device OS (Stacked Bar per Country)
# ============================================================
dev_country = df.groupby(["country", "os_name"])["session_id"].count().reset_index()
dev_country.columns = ["country", "os_name", "sessions"]
pivot_dev = dev_country.pivot(index="country", columns="os_name", values="sessions").fillna(0)

fig, ax = plt.subplots(figsize=(12, 6))
pivot_dev.plot(kind="bar", stacked=True, ax=ax, color=["#2ecc71", "#3498db", "#e74c3c", "#f39c12"])
ax.set_title("📱 Distribusi Perangkat per Negara", fontsize=14, fontweight="bold")
ax.set_xlabel("Negara")
ax.set_ylabel("Jumlah Sesi")
ax.legend(title="OS")
plt.xticks(rotation=45)
plt.tight_layout()
plt.savefig("screenshots/report_06_device_country.png", dpi=150)
plt.close()
print("✅ Report 6: Device per Country saved")

# ============================================================
# REPORT 7: Completion Rate vs Genre Musik
# ============================================================
genre_comp = df.groupby("genre")["completion_rate"].mean().sort_values(ascending=False)

fig, ax = plt.subplots(figsize=(12, 6))
colors_bar = sns.color_palette("coolwarm", len(genre_comp))
genre_comp.plot(kind="bar", ax=ax, color=colors_bar)
ax.set_title("🎵 Rata-rata Completion Rate per Genre Musik", fontsize=14, fontweight="bold")
ax.set_xlabel("Genre Musik")
ax.set_ylabel("Avg Completion Rate")
ax.axhline(y=genre_comp.mean(), color="red", linestyle="--", label=f"Mean: {genre_comp.mean():.2f}")
ax.legend()
plt.xticks(rotation=45)
plt.tight_layout()
plt.savefig("screenshots/report_07_completion_genre.png", dpi=150)
plt.close()
print("✅ Report 7: Completion Rate per Genre saved")

print("\n🎉 Semua report (7 chart) berhasil disimpan di folder screenshots/")
```

---

## Langkah 5: Menjalankan Semua

```bash
# Masuk ke folder proyek
cd "d:\STIS\Semester 6\TPD\UTS"

# 1. Generate data dummy (~1.380 baris dari 6 file)
python scripts/01_generate_tiktok_data.py

# 2. Jalankan ETL PySpark (Extract → Transform → Load ke DWH)
python scripts/02_etl_pyspark.py

# 3. Generate 7 report OLAP
python scripts/03_tiktok_reporting.py

# 4. Cek hasil:
#    data/processed/dwh/  → 7 tabel (5 dim + 2 fact) dalam CSV & Parquet
#    screenshots/         → 7 file PNG chart/grafik
```
