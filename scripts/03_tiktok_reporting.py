"""
03_tiktok_reporting.py
OLAP & Reporting - Generate 7 visualisasi dari Data Warehouse TikTok
Input:  data/processed/dwh/*.csv
Output: screenshots/*.png
"""
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import seaborn as sns
import os

os.makedirs("screenshots", exist_ok=True)
sns.set_theme(style="whitegrid", font_scale=1.1)
plt.rcParams['figure.facecolor'] = 'white'

print("=" * 60)
print("📊 TIKTOK OLAP REPORTING")
print("=" * 60)

# --- Load semua tabel dari DWH ---
print("\n📥 Loading Data Warehouse tables...")
fact_watch = pd.read_csv("data/processed/dwh/fact_watch_session.csv")
fact_creator = pd.read_csv("data/processed/dwh/fact_creator_daily.csv")
dim_user = pd.read_csv("data/processed/dwh/dim_user.csv")
dim_video = pd.read_csv("data/processed/dwh/dim_video.csv")
dim_music = pd.read_csv("data/processed/dwh/dim_music.csv")
dim_time = pd.read_csv("data/processed/dwh/dim_time.csv")
dim_device = pd.read_csv("data/processed/dwh/dim_device.csv")

print(f"   fact_watch_session : {len(fact_watch)} baris")
print(f"   fact_creator_daily : {len(fact_creator)} baris")
print(f"   dim_user           : {len(dim_user)} baris")
print(f"   dim_video          : {len(dim_video)} baris")
print(f"   dim_music          : {len(dim_music)} baris")
print(f"   dim_time           : {len(dim_time)} baris")
print(f"   dim_device         : {len(dim_device)} baris")

# --- Join untuk analisis ---
df = fact_watch \
    .merge(dim_user, on="user_id", how="left") \
    .merge(dim_video, on="video_id", how="left", suffixes=("", "_vid")) \
    .merge(dim_music, on="music_id", how="left") \
    .merge(dim_time, on="time_id", how="left") \
    .merge(dim_device, on="device_id", how="left")

print(f"\n   📊 Data gabungan: {len(df)} baris, {len(df.columns)} kolom")

# ============================================================
# REPORT 1: Top 10 Video Terpopuler (Horizontal Bar)
# ============================================================
print("\n🎬 Generating Report 1: Top 10 Video Terpopuler...")
top_videos = df.groupby("video_id").agg(
    total_views=("session_id", "count"),
    total_likes=("is_liked", "sum"),
    avg_completion=("completion_rate", "mean")
).sort_values("total_views", ascending=False).head(10)

fig, ax = plt.subplots(figsize=(12, 6))
colors = sns.color_palette("magma", 10)
bars = ax.barh(range(len(top_videos)), top_videos["total_views"], color=colors)
ax.set_yticks(range(len(top_videos)))
ax.set_yticklabels([f"Video #{vid}" for vid in top_videos.index])
ax.set_title("🎬 Top 10 Video dengan Views Terbanyak", fontsize=15, fontweight="bold", pad=15)
ax.set_xlabel("Jumlah Views (Sesi Menonton)", fontsize=12)
ax.invert_yaxis()
# Tambah label value
for bar, val in zip(bars, top_videos["total_views"]):
    ax.text(bar.get_width() + 0.1, bar.get_y() + bar.get_height()/2,
            f'{int(val)}', va='center', fontsize=10, fontweight='bold')
plt.tight_layout()
plt.savefig("screenshots/report_01_top_videos.png", dpi=150, bbox_inches='tight')
plt.close()
print("   ✅ Saved: screenshots/report_01_top_videos.png")

# ============================================================
# REPORT 2: Tren Watch Time Bulanan (Line + Area)
# ============================================================
print("⏱️  Generating Report 2: Tren Watch Time Bulanan...")
monthly = df.groupby("month")["watch_duration_sec"].sum().reset_index()
monthly["watch_hours"] = monthly["watch_duration_sec"] / 3600

fig, ax = plt.subplots(figsize=(12, 6))
ax.plot(monthly["month"], monthly["watch_hours"], marker="o", linewidth=2.5,
        color="#e74c3c", markersize=8, markerfacecolor="white", markeredgewidth=2)
ax.fill_between(monthly["month"], monthly["watch_hours"], alpha=0.15, color="#e74c3c")
ax.set_title("⏱️ Tren Total Watch Time per Bulan (2024)", fontsize=15, fontweight="bold", pad=15)
ax.set_xlabel("Bulan", fontsize=12)
ax.set_ylabel("Total Watch Time (Jam)", fontsize=12)
ax.set_xticks(range(1, 13))
ax.set_xticklabels(["Jan","Feb","Mar","Apr","Mei","Jun","Jul","Ags","Sep","Okt","Nov","Des"])
ax.grid(True, alpha=0.3)
plt.tight_layout()
plt.savefig("screenshots/report_02_trend_watchtime.png", dpi=150, bbox_inches='tight')
plt.close()
print("   ✅ Saved: screenshots/report_02_trend_watchtime.png")

# ============================================================
# REPORT 3: Distribusi Kategori Video (Pie Chart)
# ============================================================
print("📱 Generating Report 3: Distribusi Kategori Video...")
cat_dist = df.groupby("category")["session_id"].count().sort_values(ascending=False)

fig, ax = plt.subplots(figsize=(9, 9))
colors_pie = sns.color_palette("Set2", len(cat_dist))
wedges, texts, autotexts = ax.pie(
    cat_dist, labels=cat_dist.index, autopct="%1.1f%%",
    colors=colors_pie, startangle=90, textprops={"fontsize": 11},
    pctdistance=0.85
)
for autotext in autotexts:
    autotext.set_fontweight('bold')
centre_circle = plt.Circle((0, 0), 0.55, fc='white')
ax.add_artist(centre_circle)
ax.set_title("📱 Distribusi Kategori Video yang Ditonton", fontsize=15, fontweight="bold", pad=15)
plt.tight_layout()
plt.savefig("screenshots/report_03_category_pie.png", dpi=150, bbox_inches='tight')
plt.close()
print("   ✅ Saved: screenshots/report_03_category_pie.png")

# ============================================================
# REPORT 4: Engagement per Hari (Heatmap)
# ============================================================
print("🔥 Generating Report 4: Engagement Heatmap...")
engagement = df.groupby("day_name").agg(
    Likes=("is_liked", "sum"),
    Comments=("is_commented", "sum"),
    Shares=("is_shared", "sum"),
    Saves=("is_saved", "sum"),
)
day_order = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
engagement = engagement.reindex([d for d in day_order if d in engagement.index])

fig, ax = plt.subplots(figsize=(10, 6))
sns.heatmap(engagement, annot=True, fmt=".0f", cmap="YlOrRd", ax=ax,
            linewidths=1, linecolor="white", cbar_kws={"label": "Jumlah Interaksi"})
ax.set_title("🔥 Engagement per Hari dalam Seminggu", fontsize=15, fontweight="bold", pad=15)
ax.set_ylabel("")
ax.set_xticklabels(ax.get_xticklabels(), fontsize=12)
ax.set_yticklabels(ax.get_yticklabels(), fontsize=11, rotation=0)
plt.tight_layout()
plt.savefig("screenshots/report_04_engagement_heatmap.png", dpi=150, bbox_inches='tight')
plt.close()
print("   ✅ Saved: screenshots/report_04_engagement_heatmap.png")

# ============================================================
# REPORT 5: Engagement per Kategori (Grouped Bar)
# ============================================================
print("📊 Generating Report 5: Engagement per Kategori...")
eng_cat = df.groupby("category").agg(
    Likes=("is_liked", "sum"),
    Comments=("is_commented", "sum"),
    Shares=("is_shared", "sum"),
).sort_values("Likes", ascending=False)

fig, ax = plt.subplots(figsize=(14, 6))
x = range(len(eng_cat))
width = 0.25
ax.bar([i - width for i in x], eng_cat["Likes"], width, label="Likes", color="#e74c3c")
ax.bar(x, eng_cat["Comments"], width, label="Comments", color="#3498db")
ax.bar([i + width for i in x], eng_cat["Shares"], width, label="Shares", color="#2ecc71")
ax.set_xticks(x)
ax.set_xticklabels(eng_cat.index, rotation=45, ha="right")
ax.set_title("📊 Perbandingan Engagement per Kategori Video", fontsize=15, fontweight="bold", pad=15)
ax.set_xlabel("Kategori", fontsize=12)
ax.set_ylabel("Jumlah", fontsize=12)
ax.legend(title="Tipe Interaksi", fontsize=11)
ax.grid(axis="y", alpha=0.3)
plt.tight_layout()
plt.savefig("screenshots/report_05_engagement_category.png", dpi=150, bbox_inches='tight')
plt.close()
print("   ✅ Saved: screenshots/report_05_engagement_category.png")

# ============================================================
# REPORT 6: Distribusi Device OS per Negara (Stacked Bar)
# ============================================================
print("📱 Generating Report 6: Distribusi Device per Negara...")
dev_country = df.groupby(["country", "os_name"])["session_id"].count().reset_index()
dev_country.columns = ["country", "os_name", "sessions"]
pivot_dev = dev_country.pivot(index="country", columns="os_name", values="sessions").fillna(0)

fig, ax = plt.subplots(figsize=(12, 6))
pivot_dev.plot(kind="bar", stacked=True, ax=ax,
               color=["#2ecc71", "#3498db", "#e74c3c", "#f39c12"][:len(pivot_dev.columns)])
ax.set_title("📱 Distribusi Sistem Operasi per Negara", fontsize=15, fontweight="bold", pad=15)
ax.set_xlabel("Negara", fontsize=12)
ax.set_ylabel("Jumlah Sesi Menonton", fontsize=12)
ax.legend(title="Sistem Operasi", fontsize=10)
plt.xticks(rotation=45, ha="right")
ax.grid(axis="y", alpha=0.3)
plt.tight_layout()
plt.savefig("screenshots/report_06_device_country.png", dpi=150, bbox_inches='tight')
plt.close()
print("   ✅ Saved: screenshots/report_06_device_country.png")

# ============================================================
# REPORT 7: Completion Rate per Genre Musik (Bar + Mean Line)
# ============================================================
print("🎵 Generating Report 7: Completion Rate per Genre...")
genre_comp = df.groupby("genre")["completion_rate"].mean().sort_values(ascending=False)

fig, ax = plt.subplots(figsize=(12, 6))
colors_bar = sns.color_palette("coolwarm", len(genre_comp))
bars = ax.bar(range(len(genre_comp)), genre_comp.values, color=colors_bar)
ax.set_xticks(range(len(genre_comp)))
ax.set_xticklabels(genre_comp.index, rotation=45, ha="right")
ax.set_title("🎵 Rata-rata Completion Rate per Genre Musik", fontsize=15, fontweight="bold", pad=15)
ax.set_xlabel("Genre Musik", fontsize=12)
ax.set_ylabel("Avg Completion Rate", fontsize=12)
mean_val = genre_comp.mean()
ax.axhline(y=mean_val, color="red", linestyle="--", linewidth=1.5,
           label=f"Mean: {mean_val:.3f}")
ax.legend(fontsize=11)
ax.grid(axis="y", alpha=0.3)
# Tambah value labels
for bar, val in zip(bars, genre_comp.values):
    ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.005,
            f'{val:.3f}', ha='center', va='bottom', fontsize=9, fontweight='bold')
plt.tight_layout()
plt.savefig("screenshots/report_07_completion_genre.png", dpi=150, bbox_inches='tight')
plt.close()
print("   ✅ Saved: screenshots/report_07_completion_genre.png")

# ============================================================
# SUMMARY
# ============================================================
print("\n" + "=" * 60)
print("🎉 SEMUA REPORT BERHASIL DI-GENERATE!")
print("=" * 60)
print(f"   📂 Output folder: screenshots/")
print(f"   📊 Total: 7 chart/grafik")
print()
for f in sorted(os.listdir("screenshots")):
    if f.endswith(".png"):
        size = os.path.getsize(f"screenshots/{f}")
        print(f"   🖼️  {f:45s} ({size:,} bytes)")
