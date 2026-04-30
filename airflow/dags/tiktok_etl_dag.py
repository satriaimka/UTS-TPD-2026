"""
tiktok_etl_dag.py
Apache Airflow DAG untuk ETL Pipeline TikTok Data Warehouse
10 Task: 6 Extract (paralel) → Clean → Enrich → Load → Report
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import pandas as pd
import numpy as np
import os
import logging

logger = logging.getLogger(__name__)

# ============================================================
# PATH CONFIGURATION - Sesuaikan dengan environment
# ============================================================
# Untuk Docker:
BASE_PATH = os.environ.get("TIKTOK_DATA_PATH", "/opt/airflow/data")
# Untuk local Windows (uncomment):
# BASE_PATH = r"d:\STIS\Semester 6\TPD\UTS\data"

RAW = os.path.join(BASE_PATH, "raw")
STAGING = os.path.join(BASE_PATH, "staging")
DWH = os.path.join(BASE_PATH, "processed", "dwh")
REPORT_DIR = os.path.join(BASE_PATH, "..", "screenshots")

default_args = {
    "owner": "kelompok_8",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


# ============================================================
# EXTRACT TASKS (6 task paralel)
# ============================================================
def extract_users(**ctx):
    """Extract data profil pengguna dari CSV"""
    os.makedirs(STAGING, exist_ok=True)
    df = pd.read_csv(os.path.join(RAW, "users.csv"))
    df.to_parquet(os.path.join(STAGING, "users.parquet"), index=False)
    logger.info(f"📥 users: {len(df)} rows extracted")


def extract_videos(**ctx):
    """Extract metadata video dari CSV"""
    os.makedirs(STAGING, exist_ok=True)
    df = pd.read_csv(os.path.join(RAW, "videos.csv"))
    df.to_parquet(os.path.join(STAGING, "videos.parquet"), index=False)
    logger.info(f"📥 videos: {len(df)} rows extracted")


def extract_music(**ctx):
    """Extract data musik/sound dari CSV"""
    os.makedirs(STAGING, exist_ok=True)
    df = pd.read_csv(os.path.join(RAW, "music.csv"))
    df.to_parquet(os.path.join(STAGING, "music.parquet"), index=False)
    logger.info(f"📥 music: {len(df)} rows extracted")


def extract_devices(**ctx):
    """Extract data perangkat dari CSV"""
    os.makedirs(STAGING, exist_ok=True)
    df = pd.read_csv(os.path.join(RAW, "devices.csv"))
    df.to_parquet(os.path.join(STAGING, "devices.parquet"), index=False)
    logger.info(f"📥 devices: {len(df)} rows extracted")


def extract_sessions(**ctx):
    """Extract log sesi menonton dari CSV"""
    os.makedirs(STAGING, exist_ok=True)
    df = pd.read_csv(os.path.join(RAW, "watch_sessions.csv"))
    df.to_parquet(os.path.join(STAGING, "sessions.parquet"), index=False)
    logger.info(f"📥 sessions: {len(df)} rows extracted")


def extract_interactions(**ctx):
    """Extract log interaksi dari CSV"""
    os.makedirs(STAGING, exist_ok=True)
    df = pd.read_csv(os.path.join(RAW, "interactions.csv"))
    df.to_parquet(os.path.join(STAGING, "interactions.parquet"), index=False)
    logger.info(f"📥 interactions: {len(df)} rows extracted")


# ============================================================
# TRANSFORM TASKS
# ============================================================
def transform_clean(**ctx):
    """Deduplikasi dan handle missing values pada semua data"""
    logger.info("🔄 Transform: Cleaning data...")

    # Users — isi null
    df_users = pd.read_parquet(os.path.join(STAGING, "users.parquet"))
    median_age = df_users["age"].median()
    df_users["age"] = df_users["age"].fillna(median_age)
    df_users["country"] = df_users["country"].fillna("Unknown")
    df_users.to_parquet(os.path.join(STAGING, "users_clean.parquet"), index=False)
    logger.info(f"   Users: age null→median({median_age}), country null→Unknown")

    # Videos — dedup + isi null
    df_vid = pd.read_parquet(os.path.join(STAGING, "videos.parquet"))
    before = len(df_vid)
    df_vid = df_vid.drop_duplicates(subset=["video_id"])
    df_vid["category"] = df_vid["category"].fillna("Other")
    df_vid.to_parquet(os.path.join(STAGING, "videos_clean.parquet"), index=False)
    logger.info(f"   Videos: dedup {before}→{len(df_vid)}, category null→Other")

    # Sessions — dedup + isi null
    df_ses = pd.read_parquet(os.path.join(STAGING, "sessions.parquet"))
    before = len(df_ses)
    df_ses = df_ses.drop_duplicates(subset=["session_id"])
    median_dur = df_ses["watch_duration_sec"].median()
    df_ses["watch_duration_sec"] = df_ses["watch_duration_sec"].fillna(median_dur)
    df_ses.to_parquet(os.path.join(STAGING, "sessions_clean.parquet"), index=False)
    logger.info(f"   Sessions: dedup {before}→{len(df_ses)}, duration null→median({median_dur:.2f})")

    # Interactions — dedup
    df_int = pd.read_parquet(os.path.join(STAGING, "interactions.parquet"))
    before = len(df_int)
    df_int = df_int.drop_duplicates(subset=["interaction_id"])
    df_int.to_parquet(os.path.join(STAGING, "interactions_clean.parquet"), index=False)
    logger.info(f"   Interactions: dedup {before}→{len(df_int)}")


def transform_enrich(**ctx):
    """Join, derived columns, filter"""
    logger.info("🔄 Transform: Enriching data...")

    df_ses = pd.read_parquet(os.path.join(STAGING, "sessions_clean.parquet"))
    df_vid = pd.read_parquet(os.path.join(STAGING, "videos_clean.parquet"))

    # Join sessions × videos
    df_ses = df_ses.merge(
        df_vid[["video_id", "duration_sec", "music_id", "category", "creator_user_id"]],
        on="video_id", how="left"
    )

    # Derived: completion_rate (capped at 1.0)
    df_ses["completion_rate"] = np.where(
        df_ses["duration_sec"] > 0,
        (df_ses["watch_duration_sec"] / df_ses["duration_sec"]).clip(0, 1).round(4),
        0
    )

    # Filter: watch_duration > 0
    before = len(df_ses)
    df_ses = df_ses[df_ses["watch_duration_sec"] > 0]
    logger.info(f"   Enriched: {len(df_ses)} rows (filtered from {before})")

    df_ses.to_parquet(os.path.join(STAGING, "sessions_enriched.parquet"), index=False)


def load_star_schema(**ctx):
    """Bentuk star schema (5 dim + 2 fact) dan simpan ke DWH"""
    logger.info("⭐ Loading star schema to DWH...")
    os.makedirs(DWH, exist_ok=True)

    # Load staging data
    df_users = pd.read_parquet(os.path.join(STAGING, "users_clean.parquet"))
    df_vid = pd.read_parquet(os.path.join(STAGING, "videos_clean.parquet"))
    df_music = pd.read_parquet(os.path.join(STAGING, "music.parquet"))
    df_dev = pd.read_parquet(os.path.join(STAGING, "devices.parquet"))
    df_ses = pd.read_parquet(os.path.join(STAGING, "sessions_enriched.parquet"))
    df_int = pd.read_parquet(os.path.join(STAGING, "interactions_clean.parquet"))

    # dim_user
    dim_user = df_users[["user_id", "username", "age", "gender", "country",
                         "join_date", "is_verified", "follower_count"]]
    dim_user.to_csv(os.path.join(DWH, "dim_user.csv"), index=False)

    # dim_video
    dim_video = df_vid[["video_id", "creator_user_id", "description", "duration_sec",
                        "category", "upload_date", "music_id",
                        "hashtag_1", "hashtag_2", "hashtag_3"]]
    dim_video.to_csv(os.path.join(DWH, "dim_video.csv"), index=False)

    # dim_music
    dim_music = df_music[["music_id", "music_title", "artist", "genre", "music_duration_sec"]]
    dim_music.to_csv(os.path.join(DWH, "dim_music.csv"), index=False)

    # dim_device
    dim_device = df_dev[["device_id", "device_type", "os_name", "os_version", "network_type"]]
    dim_device.to_csv(os.path.join(DWH, "dim_device.csv"), index=False)

    # dim_time
    all_dates = pd.concat([
        df_ses["watch_date"].rename("date"),
        df_int["interaction_date"].rename("date"),
    ]).dropna().drop_duplicates().sort_values().reset_index(drop=True)

    dim_time = pd.DataFrame({"date": pd.to_datetime(all_dates)})
    dim_time["time_id"] = dim_time.index
    dim_time["year"] = dim_time["date"].dt.year
    dim_time["month"] = dim_time["date"].dt.month
    dim_time["quarter"] = dim_time["date"].dt.quarter
    dim_time["day_of_week"] = dim_time["date"].dt.dayofweek + 1
    dim_time["day_name"] = dim_time["date"].dt.day_name()
    dim_time["is_weekend"] = dim_time["day_of_week"].isin([6, 7])
    dim_time.to_csv(os.path.join(DWH, "dim_time.csv"), index=False)

    # fact_watch_session
    df_ses["watch_date"] = pd.to_datetime(df_ses["watch_date"])
    time_map = dim_time[["date", "time_id"]].copy()
    time_map["date"] = pd.to_datetime(time_map["date"])
    fact_watch = df_ses.merge(time_map, left_on="watch_date", right_on="date", how="left")
    fact_watch = fact_watch[["session_id", "user_id", "video_id", "time_id",
                             "device_id", "music_id", "watch_duration_sec",
                             "duration_sec", "completion_rate",
                             "is_liked", "is_commented", "is_shared", "is_saved"]]
    fact_watch.columns = ["session_id", "user_id", "video_id", "time_id",
                          "device_id", "music_id", "watch_duration_sec",
                          "video_duration_sec", "completion_rate",
                          "is_liked", "is_commented", "is_shared", "is_saved"]
    fact_watch.to_csv(os.path.join(DWH, "fact_watch_session.csv"), index=False)

    # fact_creator_daily
    creator = df_ses.merge(time_map, left_on="watch_date", right_on="date", how="left")
    fact_cr = creator.groupby(["creator_user_id", "time_id"]).agg(
        total_views=("session_id", "count"),
        total_likes=("is_liked", "sum"),
        total_comments=("is_commented", "sum"),
        total_shares=("is_shared", "sum"),
        total_watch_time_sec=("watch_duration_sec", "sum"),
        avg_completion_rate=("completion_rate", "mean"),
    ).reset_index()
    fact_cr["new_followers"] = 0
    fact_cr["videos_uploaded"] = 0
    fact_cr["creator_daily_id"] = range(len(fact_cr))
    fact_cr.to_csv(os.path.join(DWH, "fact_creator_daily.csv"), index=False)

    logger.info(f"✅ dim_user:{len(dim_user)}, dim_video:{len(dim_video)}, "
                f"dim_music:{len(dim_music)}, dim_device:{len(dim_device)}, dim_time:{len(dim_time)}")
    logger.info(f"✅ fact_watch:{len(fact_watch)}, fact_creator:{len(fact_cr)}")


def generate_reports(**ctx):
    """Generate OLAP charts dari DWH"""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import seaborn as sns

    os.makedirs(REPORT_DIR, exist_ok=True)
    sns.set_theme(style="whitegrid")

    fact = pd.read_csv(os.path.join(DWH, "fact_watch_session.csv"))
    dim_video = pd.read_csv(os.path.join(DWH, "dim_video.csv"))
    dim_time = pd.read_csv(os.path.join(DWH, "dim_time.csv"))
    dim_user = pd.read_csv(os.path.join(DWH, "dim_user.csv"))

    df = fact.merge(dim_video, on="video_id", how="left") \
             .merge(dim_time, on="time_id", how="left") \
             .merge(dim_user, on="user_id", how="left")

    # Report 1: Top 10 Videos
    top = df.groupby("video_id")["session_id"].count().sort_values(ascending=False).head(10)
    fig, ax = plt.subplots(figsize=(10, 5))
    top.plot(kind="barh", ax=ax, color=sns.color_palette("magma", 10))
    ax.set_title("Top 10 Video Terpopuler", fontweight="bold")
    ax.invert_yaxis()
    plt.tight_layout()
    plt.savefig(os.path.join(REPORT_DIR, "report_01_top_videos.png"), dpi=150)
    plt.close()

    # Report 2: Category Pie
    cat = df.groupby("category")["session_id"].count()
    fig, ax = plt.subplots(figsize=(8, 8))
    ax.pie(cat, labels=cat.index, autopct="%1.1f%%", colors=sns.color_palette("Set2"))
    ax.set_title("Distribusi Kategori Video", fontweight="bold")
    plt.tight_layout()
    plt.savefig(os.path.join(REPORT_DIR, "report_02_category.png"), dpi=150)
    plt.close()

    # Report 3: Monthly Trend
    monthly = df.groupby("month")["watch_duration_sec"].sum() / 3600
    fig, ax = plt.subplots(figsize=(10, 5))
    monthly.plot(kind="line", marker="o", ax=ax, color="#e74c3c")
    ax.set_title("Tren Watch Time Bulanan (Jam)", fontweight="bold")
    plt.tight_layout()
    plt.savefig(os.path.join(REPORT_DIR, "report_03_trend.png"), dpi=150)
    plt.close()

    logger.info("✅ All 3 reports generated in screenshots/")


# ============================================================
# DAG DEFINITION
# ============================================================
with DAG(
    dag_id="tiktok_etl_pipeline",
    default_args=default_args,
    description="TikTok ETL: 6 Sources → Clean → Enrich → Star Schema DWH → OLAP Reports",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["uts", "tpd", "tiktok", "kelompok_8"],
) as dag:

    # EXTRACT (6 task paralel)
    t_users = PythonOperator(task_id="extract_users", python_callable=extract_users)
    t_videos = PythonOperator(task_id="extract_videos", python_callable=extract_videos)
    t_music = PythonOperator(task_id="extract_music", python_callable=extract_music)
    t_devices = PythonOperator(task_id="extract_devices", python_callable=extract_devices)
    t_sessions = PythonOperator(task_id="extract_sessions", python_callable=extract_sessions)
    t_interactions = PythonOperator(task_id="extract_interactions", python_callable=extract_interactions)

    # TRANSFORM (2 task sequential)
    t_clean = PythonOperator(task_id="transform_clean", python_callable=transform_clean)
    t_enrich = PythonOperator(task_id="transform_enrich", python_callable=transform_enrich)

    # LOAD
    t_load = PythonOperator(task_id="load_star_schema", python_callable=load_star_schema)

    # REPORT
    t_report = PythonOperator(task_id="generate_reports", python_callable=generate_reports)

    # DEPENDENCY GRAPH
    # 6 extract paralel → clean → enrich → load → reports
    [t_users, t_videos, t_music, t_devices, t_sessions, t_interactions] >> t_clean
    t_clean >> t_enrich >> t_load >> t_report
