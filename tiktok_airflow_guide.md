# 🔧 Panduan ETL TikTok dengan Apache Airflow

## Langkah 1: Instalasi Airflow

### Opsi A: Docker (Recommended untuk Windows)

```bash
# 1. Install Docker Desktop dari https://www.docker.com/products/docker-desktop

# 2. Buat folder proyek Airflow
mkdir tiktok-airflow && cd tiktok-airflow

# 3. Download docker-compose.yaml resmi Airflow
curl -LfO "https://airflow.apache.org/docs/apache-airflow/2.8.1/docker-compose.yaml"

# 4. Buat folder yang diperlukan
mkdir -p ./dags ./logs ./plugins ./config ./data/raw ./data/processed/dwh ./data/staging

# 5. Set environment
echo -e "AIRFLOW_UID=50000" > .env

# 6. Inisialisasi dan jalankan
docker compose up airflow-init
docker compose up -d

# 7. Akses http://localhost:8080 (login: airflow / airflow)
```

### Opsi B: WSL / Linux

```bash
pip install apache-airflow==2.8.1 pandas numpy matplotlib seaborn pyarrow
airflow db init
airflow users create --username admin --firstname Admin --lastname User \
    --role Admin --email admin@example.com --password admin
export AIRFLOW_HOME=~/airflow
```

---

## Langkah 2: Siapkan Data

Copy semua file CSV dari `data/raw/` ke folder Airflow:
```bash
# Jika Docker, mount folder data atau copy ke container
cp -r data/raw/* ./data/raw/
```

> Jika belum generate data, jalankan dulu `python scripts/01_generate_tiktok_data.py`

---

## Langkah 3: Buat DAG File

Simpan sebagai `airflow/dags/tiktok_etl_dag.py` (atau `./dags/tiktok_etl_dag.py` jika Docker):

```python
"""
TikTok ETL DAG - Apache Airflow
Pipeline: Extract (6 sources) → Transform (clean + enrich) → Load (star schema) → Report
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

# Sesuaikan path ini
BASE_PATH = os.environ.get("TIKTOK_DATA_PATH", "/opt/airflow/data")
RAW = os.path.join(BASE_PATH, "raw")
STAGING = os.path.join(BASE_PATH, "staging")
DWH = os.path.join(BASE_PATH, "processed/dwh")
REPORT = os.path.join(BASE_PATH, "../screenshots")

default_args = {
    "owner": "kelompok_8",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

# ============================================================
# EXTRACT FUNCTIONS
# ============================================================
def extract_users(**kwargs):
    os.makedirs(STAGING, exist_ok=True)
    df = pd.read_csv(f"{RAW}/users.csv")
    logger.info(f"📥 Extracted users: {len(df)} rows")
    df.to_parquet(f"{STAGING}/users.parquet", index=False)

def extract_videos(**kwargs):
    os.makedirs(STAGING, exist_ok=True)
    df = pd.read_csv(f"{RAW}/videos.csv")
    logger.info(f"📥 Extracted videos: {len(df)} rows")
    df.to_parquet(f"{STAGING}/videos.parquet", index=False)

def extract_music(**kwargs):
    os.makedirs(STAGING, exist_ok=True)
    df = pd.read_csv(f"{RAW}/music.csv")
    logger.info(f"📥 Extracted music: {len(df)} rows")
    df.to_parquet(f"{STAGING}/music.parquet", index=False)

def extract_devices(**kwargs):
    os.makedirs(STAGING, exist_ok=True)
    df = pd.read_csv(f"{RAW}/devices.csv")
    logger.info(f"📥 Extracted devices: {len(df)} rows")
    df.to_parquet(f"{STAGING}/devices.parquet", index=False)

def extract_sessions(**kwargs):
    os.makedirs(STAGING, exist_ok=True)
    df = pd.read_csv(f"{RAW}/watch_sessions.csv")
    logger.info(f"📥 Extracted sessions: {len(df)} rows")
    df.to_parquet(f"{STAGING}/sessions.parquet", index=False)

def extract_interactions(**kwargs):
    os.makedirs(STAGING, exist_ok=True)
    df = pd.read_csv(f"{RAW}/interactions.csv")
    logger.info(f"📥 Extracted interactions: {len(df)} rows")
    df.to_parquet(f"{STAGING}/interactions.parquet", index=False)

# ============================================================
# TRANSFORM FUNCTIONS
# ============================================================
def transform_clean(**kwargs):
    """Deduplikasi dan handle missing values"""
    logger.info("🔄 Transform: Cleaning...")

    # Users
    df_users = pd.read_parquet(f"{STAGING}/users.parquet")
    median_age = df_users["age"].median()
    df_users["age"] = df_users["age"].fillna(median_age)
    df_users["country"] = df_users["country"].fillna("Unknown")
    df_users.to_parquet(f"{STAGING}/users_clean.parquet", index=False)
    logger.info(f"   Users cleaned: median_age={median_age}")

    # Videos
    df_vid = pd.read_parquet(f"{STAGING}/videos.parquet")
    before = len(df_vid)
    df_vid = df_vid.drop_duplicates(subset=["video_id"])
    df_vid["category"] = df_vid["category"].fillna("Other")
    df_vid.to_parquet(f"{STAGING}/videos_clean.parquet", index=False)
    logger.info(f"   Videos dedup: {before} → {len(df_vid)}")

    # Sessions
    df_ses = pd.read_parquet(f"{STAGING}/sessions.parquet")
    before = len(df_ses)
    df_ses = df_ses.drop_duplicates(subset=["session_id"])
    median_dur = df_ses["watch_duration_sec"].median()
    df_ses["watch_duration_sec"] = df_ses["watch_duration_sec"].fillna(median_dur)
    df_ses.to_parquet(f"{STAGING}/sessions_clean.parquet", index=False)
    logger.info(f"   Sessions dedup: {before} → {len(df_ses)}")

    # Interactions
    df_int = pd.read_parquet(f"{STAGING}/interactions.parquet")
    before = len(df_int)
    df_int = df_int.drop_duplicates(subset=["interaction_id"])
    df_int.to_parquet(f"{STAGING}/interactions_clean.parquet", index=False)
    logger.info(f"   Interactions dedup: {before} → {len(df_int)}")


def transform_enrich(**kwargs):
    """Join, derived columns, filter"""
    logger.info("🔄 Transform: Enriching...")

    df_ses = pd.read_parquet(f"{STAGING}/sessions_clean.parquet")
    df_vid = pd.read_parquet(f"{STAGING}/videos_clean.parquet")

    # Join sessions + videos untuk dapatkan durasi video dan metadata
    df_ses = df_ses.merge(
        df_vid[["video_id", "duration_sec", "music_id", "category", "creator_user_id"]],
        on="video_id", how="left"
    )

    # Derived: completion_rate
    df_ses["completion_rate"] = np.where(
        df_ses["duration_sec"] > 0,
        (df_ses["watch_duration_sec"] / df_ses["duration_sec"]).clip(0, 1).round(4),
        0
    )

    # Filter: watch_duration > 0
    df_ses = df_ses[df_ses["watch_duration_sec"] > 0]
    logger.info(f"   Enriched sessions: {len(df_ses)} rows")

    df_ses.to_parquet(f"{STAGING}/sessions_enriched.parquet", index=False)


def load_star_schema(**kwargs):
    """Bentuk star schema dan simpan ke DWH"""
    logger.info("⭐ Loading star schema...")
    os.makedirs(DWH, exist_ok=True)

    df_users = pd.read_parquet(f"{STAGING}/users_clean.parquet")
    df_vid = pd.read_parquet(f"{STAGING}/videos_clean.parquet")
    df_music = pd.read_parquet(f"{STAGING}/music.parquet")
    df_dev = pd.read_parquet(f"{STAGING}/devices.parquet")
    df_ses = pd.read_parquet(f"{STAGING}/sessions_enriched.parquet")
    df_int = pd.read_parquet(f"{STAGING}/interactions_clean.parquet")

    # === dim_user ===
    dim_user = df_users[["user_id","username","age","gender","country",
                         "join_date","is_verified","follower_count"]]
    dim_user.to_csv(f"{DWH}/dim_user.csv", index=False)

    # === dim_video ===
    dim_video = df_vid[["video_id","creator_user_id","description","duration_sec",
                        "category","upload_date","hashtag_1","hashtag_2","hashtag_3"]]
    dim_video.to_csv(f"{DWH}/dim_video.csv", index=False)

    # === dim_music ===
    dim_music = df_music[["music_id","music_title","artist","genre","music_duration_sec"]]
    dim_music.to_csv(f"{DWH}/dim_music.csv", index=False)

    # === dim_device ===
    dim_device = df_dev[["device_id","device_type","os_name","os_version","network_type"]]
    dim_device.to_csv(f"{DWH}/dim_device.csv", index=False)

    # === dim_time ===
    all_dates = pd.concat([
        df_ses["watch_date"].rename("date"),
        df_int["interaction_date"].rename("date"),
    ]).dropna().drop_duplicates().sort_values().reset_index(drop=True)

    dim_time = pd.DataFrame({"date": all_dates})
    dim_time["time_id"] = dim_time.index
    dim_time["date"] = pd.to_datetime(dim_time["date"])
    dim_time["year"] = dim_time["date"].dt.year
    dim_time["month"] = dim_time["date"].dt.month
    dim_time["quarter"] = dim_time["date"].dt.quarter
    dim_time["day_of_week"] = dim_time["date"].dt.dayofweek + 1
    dim_time["day_name"] = dim_time["date"].dt.day_name()
    dim_time["is_weekend"] = dim_time["day_of_week"].isin([6, 7])
    dim_time.to_csv(f"{DWH}/dim_time.csv", index=False)

    # === fact_watch_session ===
    df_ses["watch_date"] = pd.to_datetime(df_ses["watch_date"])
    dim_time_map = dim_time[["date", "time_id"]]
    dim_time_map["date"] = pd.to_datetime(dim_time_map["date"])
    fact_watch = df_ses.merge(dim_time_map, left_on="watch_date", right_on="date", how="left")
    fact_watch = fact_watch[["session_id","user_id","video_id","time_id","device_id",
                             "music_id","watch_duration_sec","duration_sec",
                             "completion_rate","is_liked","is_commented","is_shared","is_saved"]]
    fact_watch.columns = ["session_id","user_id","video_id","time_id","device_id",
                          "music_id","watch_duration_sec","video_duration_sec",
                          "completion_rate","is_liked","is_commented","is_shared","is_saved"]
    fact_watch.to_csv(f"{DWH}/fact_watch_session.csv", index=False)

    # === fact_creator_daily ===
    df_ses_with_time = df_ses.merge(dim_time_map, left_on="watch_date", right_on="date", how="left")
    creator_agg = df_ses_with_time.groupby(["creator_user_id", "time_id"]).agg(
        total_views=("session_id", "count"),
        total_likes=("is_liked", "sum"),
        total_comments=("is_commented", "sum"),
        total_shares=("is_shared", "sum"),
        total_watch_time_sec=("watch_duration_sec", "sum"),
        avg_completion_rate=("completion_rate", "mean"),
    ).reset_index()
    creator_agg["new_followers"] = 0
    creator_agg["videos_uploaded"] = 0
    creator_agg["creator_daily_id"] = range(len(creator_agg))
    creator_agg.to_csv(f"{DWH}/fact_creator_daily.csv", index=False)

    logger.info(f"   ✅ dim_user: {len(dim_user)}, dim_video: {len(dim_video)}")
    logger.info(f"   ✅ dim_music: {len(dim_music)}, dim_device: {len(dim_device)}")
    logger.info(f"   ✅ dim_time: {len(dim_time)}")
    logger.info(f"   ✅ fact_watch_session: {len(fact_watch)}")
    logger.info(f"   ✅ fact_creator_daily: {len(creator_agg)}")


def generate_reports(**kwargs):
    """Generate OLAP charts"""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import seaborn as sns

    os.makedirs(REPORT, exist_ok=True)
    sns.set_theme(style="whitegrid")

    fact = pd.read_csv(f"{DWH}/fact_watch_session.csv")
    dim_user = pd.read_csv(f"{DWH}/dim_user.csv")
    dim_video = pd.read_csv(f"{DWH}/dim_video.csv")
    dim_time = pd.read_csv(f"{DWH}/dim_time.csv")

    df = fact.merge(dim_video, on="video_id", how="left") \
             .merge(dim_time, on="time_id", how="left") \
             .merge(dim_user, on="user_id", how="left")

    # Report 1: Top Videos
    top = df.groupby("video_id")["session_id"].count().sort_values(ascending=False).head(10)
    fig, ax = plt.subplots(figsize=(10, 5))
    top.plot(kind="barh", ax=ax, color=sns.color_palette("magma", 10))
    ax.set_title("Top 10 Video Terpopuler")
    ax.invert_yaxis()
    plt.tight_layout()
    plt.savefig(f"{REPORT}/report_01_top_videos.png", dpi=150)
    plt.close()

    # Report 2: Category distribution
    cat = df.groupby("category")["session_id"].count()
    fig, ax = plt.subplots(figsize=(8, 8))
    ax.pie(cat, labels=cat.index, autopct="%1.1f%%", colors=sns.color_palette("Set2"))
    ax.set_title("Distribusi Kategori Video")
    plt.tight_layout()
    plt.savefig(f"{REPORT}/report_02_category.png", dpi=150)
    plt.close()

    # Report 3: Monthly trend
    monthly = df.groupby("month")["watch_duration_sec"].sum() / 3600
    fig, ax = plt.subplots(figsize=(10, 5))
    monthly.plot(kind="line", marker="o", ax=ax, color="#e74c3c")
    ax.set_title("Tren Watch Time Bulanan (Jam)")
    plt.tight_layout()
    plt.savefig(f"{REPORT}/report_03_trend.png", dpi=150)
    plt.close()

    logger.info("✅ Reports generated!")


# ============================================================
# DAG DEFINITION
# ============================================================
with DAG(
    dag_id="tiktok_etl_pipeline",
    default_args=default_args,
    description="TikTok ETL: 6 Sources → DWH (Star Schema) → OLAP Reports",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["uts", "tpd", "tiktok"],
) as dag:

    # EXTRACT (6 tasks paralel)
    t_users = PythonOperator(task_id="extract_users", python_callable=extract_users)
    t_videos = PythonOperator(task_id="extract_videos", python_callable=extract_videos)
    t_music = PythonOperator(task_id="extract_music", python_callable=extract_music)
    t_devices = PythonOperator(task_id="extract_devices", python_callable=extract_devices)
    t_sessions = PythonOperator(task_id="extract_sessions", python_callable=extract_sessions)
    t_interactions = PythonOperator(task_id="extract_interactions", python_callable=extract_interactions)

    # TRANSFORM
    t_clean = PythonOperator(task_id="transform_clean", python_callable=transform_clean)
    t_enrich = PythonOperator(task_id="transform_enrich", python_callable=transform_enrich)

    # LOAD
    t_load = PythonOperator(task_id="load_star_schema", python_callable=load_star_schema)

    # REPORT
    t_report = PythonOperator(task_id="generate_reports", python_callable=generate_reports)

    # DEPENDENCY GRAPH:
    # extract_users      ─┐
    # extract_videos     ─┤
    # extract_music      ─┼─► transform_clean ─► transform_enrich ─► load ─► reports
    # extract_devices    ─┤
    # extract_sessions   ─┤
    # extract_interactions┘

    [t_users, t_videos, t_music, t_devices, t_sessions, t_interactions] >> t_clean
    t_clean >> t_enrich >> t_load >> t_report
```

---

## Langkah 4: Visualisasi DAG di Airflow

Setelah DAG berhasil dijalankan, DAG Graph View akan terlihat seperti:

```
extract_users        ─┐
extract_videos       ─┤
extract_music        ─┼─► transform_clean ─► transform_enrich ─► load_star_schema ─► generate_reports
extract_devices      ─┤
extract_sessions     ─┤
extract_interactions ─┘
```

**Screenshot yang perlu diambil**:
1. DAG Graph View (semua task hijau = success)
2. DAG Tree View
3. Log dari masing-masing task (opsional, tapi bagus untuk laporan)

---

## Langkah 5: Menjalankan DAG

### Docker:
```bash
# Copy DAG dan data ke folder yang di-mount
cp airflow/dags/tiktok_etl_dag.py ./dags/
cp -r data/raw/* ./data/raw/

# Pastikan Airflow sudah running
docker compose up -d

# Buka http://localhost:8080
# Login: airflow / airflow
# Cari DAG "tiktok_etl_pipeline" → klik toggle ON → Trigger DAG
```

### Local (WSL/Linux):
```bash
# Terminal 1
airflow webserver --port 8080

# Terminal 2
airflow scheduler

# Buka http://localhost:8080 → Trigger DAG
```

---

## Perbedaan PySpark vs Airflow

| Aspek | PySpark (Standalone) | Airflow (Orchestrated) |
|-------|---------------------|----------------------|
| **Eksekusi** | Run script langsung | Dijadwalkan via DAG |
| **Monitoring** | Output terminal | Web UI visual |
| **Retry** | Manual | Otomatis (configurable) |
| **Dependency** | Implisit (urutan kode) | Eksplisit (operator graph) |
| **Scalability** | Distributed compute | Workflow orchestration |
| **Best For** | Data processing besar | Scheduling & monitoring |

> 💡 **Kombinasi terbaik**: Gunakan **Airflow** sebagai orchestrator yang menjadwalkan **PySpark jobs** melalui `SparkSubmitOperator` atau `BashOperator`.
