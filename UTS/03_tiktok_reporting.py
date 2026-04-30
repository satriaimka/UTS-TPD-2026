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