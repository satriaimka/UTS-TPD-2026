"""
01_generate_tiktok_data.py
Generate data dummy TikTok + integrasi data asli Kaggle untuk Data Warehouse

DATA SOURCES:
  - Source 1 (REAL)  : data/raw/tiktok_dataset.csv  (Kaggle - 19,383 baris)
  - Source 2 (DUMMY) : users, music, devices, watch_sessions, interactions

Output: data/raw/ (7 file CSV total)
"""
import pandas as pd
import numpy as np
import os
from datetime import datetime, timedelta

np.random.seed(42)
os.makedirs("data/raw", exist_ok=True)

print("=" * 60)
print("🎵 TIKTOK DATA GENERATOR (Real + Dummy)")
print("=" * 60)

# ============================================================
# SOURCE 1 (REAL): Kaggle TikTok Dataset → videos.csv
# ============================================================
print("\n📥 [SOURCE 1 - REAL] Loading Kaggle TikTok Dataset...")
kaggle_df = pd.read_csv("data/raw/tiktok_dataset.csv")
print(f"   Raw: {len(kaggle_df)} baris, {len(kaggle_df.columns)} kolom")
print(f"   Kolom: {list(kaggle_df.columns)}")

# Ambil 500 baris secara random untuk ukuran yang manageable
kaggle_sample = kaggle_df.sample(n=500, random_state=42).reset_index(drop=True)

# Transform Kaggle data → format videos.csv
categories = ["Dance", "Comedy", "Education", "Food", "Gaming",
              "Beauty", "Sports", "Music", "Travel", "Tech"]
hashtags_pool = ["#fyp", "#viral", "#trending", "#foryou", "#tiktok",
                 "#dance", "#comedy", "#food", "#gaming", "#beauty",
                 "#education", "#travel", "#tech", "#music", "#sports",
                 "#funny", "#challenge", "#duet", "#tutorial", "#review"]

videos = []
for idx, row in kaggle_sample.iterrows():
    vid = idx + 1
    creator_id = np.random.randint(1, 101)
    upload_date = datetime(2024, 1, 1) + timedelta(days=np.random.randint(0, 365))
    selected_hashtags = np.random.choice(hashtags_pool, 3, replace=False)

    videos.append({
        "video_id": vid,
        "creator_user_id": creator_id,
        "description": str(row.get("video_transcription_text", ""))[:100],
        "duration_sec": int(row.get("video_duration_sec", 30)),
        "category": np.random.choice(categories),
        "upload_date": upload_date.strftime("%Y-%m-%d"),
        "music_id": np.random.randint(1, 51),
        "hashtag_1": selected_hashtags[0],
        "hashtag_2": selected_hashtags[1],
        "hashtag_3": selected_hashtags[2],
        # Kolom tambahan dari data asli Kaggle
        "claim_status": row.get("claim_status", ""),
        "verified_status": row.get("verified_status", ""),
        "author_ban_status": row.get("author_ban_status", ""),
        "kaggle_view_count": row.get("video_view_count", 0),
        "kaggle_like_count": row.get("video_like_count", 0),
        "kaggle_share_count": row.get("video_share_count", 0),
        "kaggle_download_count": row.get("video_download_count", 0),
        "kaggle_comment_count": row.get("video_comment_count", 0),
    })

df_videos = pd.DataFrame(videos)
# Tambah 10 duplikat (untuk demonstrasi transformasi)
dup_rows = df_videos.sample(10, random_state=42)
df_videos = pd.concat([df_videos, dup_rows], ignore_index=True)
# Tambah 8 null pada category
df_videos.loc[np.random.choice(df_videos.index, 8, replace=False), "category"] = np.nan
df_videos.to_csv("data/raw/videos.csv", index=False)
print(f"✅ videos.csv          : {len(df_videos)} baris (500 dari Kaggle + 10 duplikat, 8 null)")

# ============================================================
# SOURCE 2 (DUMMY): Users - 100 baris
# ============================================================
print("\n📥 [SOURCE 2 - DUMMY] Generating user behavior data...")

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
df_users.loc[np.random.choice(df_users.index, 5, replace=False), "age"] = np.nan
df_users.loc[np.random.choice(df_users.index, 3, replace=False), "country"] = np.nan
df_users.to_csv("data/raw/users.csv", index=False)
print(f"✅ users.csv           : {len(df_users)} baris (8 null values)")

# ============================================================
# SOURCE 2 (DUMMY): Music - 50 baris
# ============================================================
genres = ["Pop", "Hip-Hop", "EDM", "Rock", "R&B", "K-Pop", "Latin", "Indie", "Dangdut", "Jazz"]
artists = ["Ariana Grande", "Drake", "BTS", "Taylor Swift", "Bad Bunny",
           "BLACKPINK", "The Weeknd", "Dua Lipa", "Rizky Febian", "Tiara Andini"]

music = []
for i in range(1, 51):
    music.append({
        "music_id": i,
        "music_title": f"Sound_{i:03d}_{np.random.choice(['remix', 'original', 'cover', 'mashup'])}",
        "artist": np.random.choice(artists),
        "genre": np.random.choice(genres),
        "music_duration_sec": np.random.randint(15, 180),
    })
df_music = pd.DataFrame(music)
df_music.to_csv("data/raw/music.csv", index=False)
print(f"✅ music.csv           : {len(df_music)} baris")

# ============================================================
# SOURCE 2 (DUMMY): Devices - 30 baris
# ============================================================
device_configs = [
    ("Smartphone", "Android", "14"), ("Smartphone", "Android", "13"),
    ("Smartphone", "Android", "12"), ("Smartphone", "Android", "11"),
    ("Smartphone", "iOS", "17.4"), ("Smartphone", "iOS", "17.0"),
    ("Smartphone", "iOS", "16.6"), ("Smartphone", "iOS", "16.0"),
    ("Tablet", "Android", "14"), ("Tablet", "Android", "13"),
    ("Tablet", "iPadOS", "17.4"), ("Tablet", "iPadOS", "16.6"),
]
networks = ["WiFi", "4G", "5G", "3G"]

devices = []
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
print(f"✅ devices.csv         : {len(df_devices)} baris")

# ============================================================
# SOURCE 2 (DUMMY): Watch Sessions - 500 baris
# ============================================================
sessions = []
for i in range(1, 501):
    uid = np.random.randint(1, 101)
    vid = np.random.randint(1, 501)  # video_id 1-500, sesuai Kaggle sample
    # Ambil durasi video
    video_dur_arr = df_videos[df_videos["video_id"] == vid]["duration_sec"].values
    video_dur = int(video_dur_arr[0]) if len(video_dur_arr) > 0 else 30

    watch_dur = min(np.random.exponential(video_dur * 0.6), video_dur * 1.05)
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
df_sessions.loc[np.random.choice(df_sessions.index, 15, replace=False), "watch_duration_sec"] = np.nan
dup_rows = df_sessions.sample(12, random_state=42)
df_sessions = pd.concat([df_sessions, dup_rows], ignore_index=True)
df_sessions.to_csv("data/raw/watch_sessions.csv", index=False)
print(f"✅ watch_sessions.csv  : {len(df_sessions)} baris (12 duplikat, 15 null)")

# ============================================================
# SOURCE 2 (DUMMY): Interactions - 500 baris
# ============================================================
action_types = ["like", "comment", "share", "save", "follow"]
sample_comments = [
    "Keren banget!", "Mantap!", "Tutorial yang bagus", "LOL 😂",
    "Suka banget kontennya", "Kapan part 2?", "Relate banget",
    "Bikin ngakak", "Informatif!", "Pengen coba juga",
    "Kok bisa sih?", "Ajarin dong", "Next konten apa?",
    "Underrated creator", "FYP dong!", None, None, None, None, None
]

interactions = []
for i in range(1, 501):
    uid = np.random.randint(1, 101)
    vid = np.random.randint(1, 501)
    act_date = datetime(2024, 1, 1) + timedelta(days=np.random.randint(0, 365))
    action = np.random.choice(action_types, p=[0.40, 0.20, 0.15, 0.15, 0.10])
    interactions.append({
        "interaction_id": i,
        "user_id": uid,
        "video_id": vid,
        "action_type": action,
        "interaction_date": act_date.strftime("%Y-%m-%d"),
        "comment_text": np.random.choice(sample_comments) if action == "comment" else None,
    })
df_interactions = pd.DataFrame(interactions)
dup_rows = df_interactions.sample(8, random_state=42)
df_interactions = pd.concat([df_interactions, dup_rows], ignore_index=True)
df_interactions.to_csv("data/raw/interactions.csv", index=False)
print(f"✅ interactions.csv    : {len(df_interactions)} baris (8 duplikat)")

# ============================================================
# SUMMARY
# ============================================================
total = len(df_users) + len(df_videos) + len(df_music) + len(df_devices) + len(df_sessions) + len(df_interactions)
print("\n" + "=" * 60)
print(f"🎉 TOTAL: {total} baris dari 6 file CSV + 1 file Kaggle asli")
print("=" * 60)
print(f"\n📊 Sumber Data:")
print(f"   🌐 SOURCE 1 (REAL)  : tiktok_dataset.csv (Kaggle) → 500 baris di-sample → videos.csv")
print(f"   🔧 SOURCE 2 (DUMMY) : users, music, devices, watch_sessions, interactions")
print(f"\n📂 Output folder: data/raw/")
for f in sorted(os.listdir("data/raw")):
    size = os.path.getsize(f"data/raw/{f}")
    print(f"   📄 {f:30s} ({size:>10,} bytes)")
