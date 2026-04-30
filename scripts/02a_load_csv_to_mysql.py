"""
02a_load_csv_to_mysql.py
Load data CSV mentah ke MySQL (phpMyAdmin) sebagai Source Database
Jalankan SEBELUM ETL pipeline

Prerequisite:
  - MySQL sudah running (XAMPP / Laragon / standalone)
  - pip install pymysql sqlalchemy pandas
  - Database tiktok_source_db sudah dibuat (atau akan dibuat otomatis)
"""
import pandas as pd
from sqlalchemy import create_engine, text
import os

# ============================================================
# KONFIGURASI - Sesuaikan dengan setup kamu
# ============================================================
MYSQL_USER = "root"
MYSQL_PASSWORD = "AAikun04>{25}"          # Kosong jika pakai XAMPP default
MYSQL_HOST = "localhost"
MYSQL_PORT = 3306
MYSQL_DB = "tiktok_source_db"

# ============================================================
# KONEKSI
# ============================================================
print("=" * 60)
print("📥 LOAD CSV → MySQL (phpMyAdmin)")
print("=" * 60)

# Buat koneksi tanpa database dulu untuk CREATE DATABASE
engine_no_db = create_engine(
    f"mysql+pymysql://{MYSQL_USER}:{MYSQL_PASSWORD}@{MYSQL_HOST}:{MYSQL_PORT}/"
)
with engine_no_db.connect() as conn:
    conn.execute(text(f"CREATE DATABASE IF NOT EXISTS {MYSQL_DB}"))
    print(f"✅ Database '{MYSQL_DB}' ready")

# Koneksi ke database
engine = create_engine(
    f"mysql+pymysql://{MYSQL_USER}:{MYSQL_PASSWORD}@{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}"
)

# ============================================================
# LOAD CSV → MySQL
# ============================================================
tables = {
    "source_tiktok_kaggle":     "data/raw/tiktok_dataset.csv",
    "source_users":            "data/raw/users.csv",
    "source_music":            "data/raw/music.csv",
    "source_devices":          "data/raw/devices.csv",
    "source_watch_sessions":   "data/raw/watch_sessions.csv",
    "source_interactions":     "data/raw/interactions.csv",
}

print()
for table_name, csv_path in tables.items():
    if not os.path.exists(csv_path):
        print(f"   ❌ {csv_path} tidak ditemukan! Jalankan 01_generate_tiktok_data.py dulu")
        continue

    df = pd.read_csv(csv_path)
    df.to_sql(table_name, engine, if_exists="replace", index=False)
    print(f"   ✅ {table_name:30s} → {len(df):>5} baris loaded to MySQL")

# ============================================================
# VERIFIKASI
# ============================================================
print("\n📊 Verifikasi data di MySQL:")
with engine.connect() as conn:
    for table_name in tables.keys():
        result = conn.execute(text(f"SELECT COUNT(*) FROM {table_name}"))
        count = result.scalar()
        print(f"   {table_name:30s} : {count} baris")

print("\n🎉 Semua data berhasil di-load ke MySQL!")
print(f"   Buka phpMyAdmin → database '{MYSQL_DB}' untuk melihat data")

engine.dispose()
