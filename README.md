# 🌍 Analisis Data Energi & Emisi Karbon Global

## Pipeline: Data Source → ETL (PySpark + Airflow) → Data Warehouse → OLAP/Report

---

## 📌 Latar Belakang & Skenario

Perubahan iklim dan transisi energi merupakan isu global yang krusial. Proyek ini membangun **data warehouse** untuk menganalisis hubungan antara **konsumsi energi** dan **emisi karbon** di berbagai negara, sehingga dapat menghasilkan insight tentang tren energi global, kontribusi emisi per negara, dan efisiensi energi.

**Skenario bisnis**: Sebuah lembaga riset energi internasional ingin menganalisis:
1. Tren konsumsi energi per negara dan per jenis energi (fossil, renewables, nuclear)
2. Hubungan antara konsumsi energi dengan emisi CO2
3. Perbandingan efisiensi energi antar wilayah/benua
4. Kontribusi masing-masing negara terhadap emisi global

---

## 📌 Sumber Data (Minimal 2 Sumber)

| No | Sumber | Dataset | Format | Link |
|----|--------|---------|--------|------|
| 1 | Kaggle | World Energy Consumption (Our World in Data) | CSV | [Link](https://www.kaggle.com/datasets/pralabhpoudel/world-energy-consumption) |
| 2 | Kaggle | CO2 and Greenhouse Gas Emissions | CSV | [Link](https://www.kaggle.com/datasets/srikantsahu/co2-and-ghg-emission-data) |
| 3 | Manual/Dummy | Data Mapping Negara ke Region/Benua | CSV | Dibuat sendiri |

---

## 📌 Desain Star Schema (Data Warehouse)

```
                    ┌──────────────┐
                    │  dim_country │
                    │──────────────│
                    │ country_id   │
                    │ country_name │
                    │ iso_code     │
                    │ region       │
                    │ continent    │
                    │ population   │
                    │ gdp          │
                    └──────┬───────┘
                           │
┌──────────────┐    ┌──────┴────────────────┐    ┌─────────────────┐
│  dim_time    │    │  fact_energy_emissions │    │ dim_energy_type │
│──────────────│    │───────────────────────│    │─────────────────│
│ time_id      │◄───│ time_id               │───►│ energy_type_id  │
│ year         │    │ country_id            │    │ energy_name     │
│ decade       │    │ energy_type_id        │    │ category        │
│ century      │    │ consumption_twh       │    │ is_renewable    │
│ is_21st_cent │    │ production_twh        │    └─────────────────┘
└──────────────┘    │ co2_emissions_mt      │
                    │ co2_per_capita        │
                    │ energy_per_capita     │
                    │ share_of_global_pct   │
                    └───────────────────────┘
```

**Fact Table**: `fact_energy_emissions` — menyimpan metrik konsumsi, produksi, emisi CO2
**Dimension Tables**: `dim_country`, `dim_time`, `dim_energy_type`

---

## 📌 Struktur File Proyek

```
UTS/
├── README.md                    # Dokumentasi utama (file ini)
├── data/
│   ├── raw/                     # Data mentah dari sumber
│   │   ├── world_energy.csv
│   │   ├── co2_emissions.csv
│   │   └── country_mapping.csv
│   └── processed/               # Data hasil transformasi
├── scripts/
│   ├── 01_generate_dummy_data.py
│   ├── 02_etl_pyspark.py        # Pipeline PySpark
│   └── 03_reporting.py          # OLAP & Visualisasi
├── airflow/
│   └── dags/
│       └── energy_etl_dag.py    # DAG Airflow
├── guide_pyspark.md             # Panduan lengkap PySpark
├── guide_airflow.md             # Panduan lengkap Airflow
├── screenshots/                 # Folder screenshot untuk laporan
└── laporan.md                   # Template laporan
```

---

## 📌 Panduan Implementasi

Baca file berikut secara berurutan:

1. **[guide_pyspark.md](./guide_pyspark.md)** — Implementasi lengkap ETL menggunakan PySpark
2. **[guide_airflow.md](./guide_airflow.md)** — Implementasi lengkap ETL menggunakan Airflow
3. **[laporan.md](./laporan.md)** — Template laporan UTS

---

## 📌 Proses Transformasi yang Dilakukan

| No | Transformasi | Deskripsi |
|----|-------------|-----------|
| 1 | Join | Menggabungkan data energi dengan data emisi CO2 berdasarkan negara & tahun |
| 2 | Join | Menggabungkan dengan mapping region/benua |
| 3 | Deduplikasi | Menghapus baris duplikat dari kedua sumber |
| 4 | Missing Value | Mengisi nilai null dengan 0 atau median |
| 5 | Filtering | Memfilter data hanya tahun 1990-2023 |
| 6 | Aggregasi | Menghitung total, rata-rata, dan share per negara/region |
| 7 | Derived Column | Menghitung energi per kapita, CO2 per kapita |
| 8 | Type Casting | Konversi tipe data yang sesuai |
| 9 | Normalisasi | Membentuk tabel dimensi dari data mentah (denormalized → star schema) |

---

## 📌 Output OLAP/Report

1. **Bar Chart**: Top 10 negara penghasil emisi CO2
2. **Line Chart**: Tren konsumsi energi global (1990-2023)
3. **Pie Chart**: Komposisi jenis energi global (fossil vs renewable vs nuclear)
4. **Heatmap**: Emisi CO2 per kapita per benua per dekade
5. **Grouped Bar**: Perbandingan energi terbarukan vs fosil per region
