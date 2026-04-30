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