# Ocean Data Engineering Pipeline (ARGO)

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![SQL Server](https://img.shields.io/badge/SQL%20Server-2022-CC2927?logo=microsoftsqlserver&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-sqlserver-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-Orchestration-017CEE?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?logo=streamlit&logoColor=white)

An end-to-end **Data Engineering Pipeline** for oceanographic **ARGO** float profile data. It extracts scientific **NetCDF (`*_prof.nc`)** files from **Ifremer GDAC** (or local offline archives), validates and cleans measurements using ARGO Quality Control (QC) standards, models them into a **Star Schema** in **SQL Server (`OceanDB`)** (with **SQLite** support for local testing), builds tested analytics marts with **dbt**, orchestrates weekly runs via **Apache Airflow**, and visualizes trajectories and depth profiles in an interactive **Streamlit + Folium + Plotly** dashboard.

![ARGO Ocean Data Engineering Pipeline Infographic](docs/argo_infographic.jpg)

---

## Architecture

```mermaid
flowchart LR
    SRC["Ifremer GDAC / Local NetCDF<br/>(data/floats/*_prof.nc)"]
    P1["Phase 1: argo_phase1.py<br/>Extract, Decode & QC Clean"]
    CSV["data/processed/<br/>readings_clean.csv"]
    P2["Phase 2: argo_phase2.py<br/>Star Schema & Bulk Load"]
    DWH[("SQL Server: OceanDB<br/>(or SQLite ocean_test.db)")]
    DBT["dbt_ocean/<br/>SQL Mart Views & Tests"]
    DASH["Phase 3: argo_dashboard.py<br/>Streamlit + Folium + Plotly"]
    AF["Apache Airflow DAG<br/>(@weekly: Extract → Load → dbt → Quality Check)"]

    SRC --> P1
    P1 --> CSV
    P1 --> P2
    P2 --> DWH
    DWH --> DBT
    DWH --> DASH
    AF -. orchestrates .-> P1
    AF -. orchestrates .-> P2
    AF -. orchestrates .-> DBT
```

---

## Data Warehouse Design (Star Schema)

The pipeline transforms flattened profile measurements into **4 Dimension tables** and **1 Fact table** in `OceanDB`:

```mermaid
erDiagram
    DimFloat ||--o{ FactOceanReadings : "FloatKey"
    DimTime ||--o{ FactOceanReadings : "TimeKey"
    DimLocation ||--o{ FactOceanReadings : "LocationKey"
    DimDepthLayer ||--o{ FactOceanReadings : "DepthLayerKey"

    DimFloat {
        int FloatKey PK
        varchar FloatId UK
    }
    DimTime {
        int TimeKey PK
        date FullDate
        smallint Year
        smallint Quarter
        smallint Month
        varchar MonthName
        smallint Day
    }
    DimLocation {
        int LocationKey PK
        float Latitude
        float Longitude
        varchar Hemisphere
    }
    DimDepthLayer {
        int DepthLayerKey PK
        varchar LayerName
        float MinPressureDbar
        float MaxPressureDbar
    }
    FactOceanReadings {
        bigint ReadingKey PK
        int FloatKey FK
        int TimeKey FK
        int LocationKey FK
        int DepthLayerKey FK
        int CycleNumber
        datetime ProfileTime
        float PressureDbar
        float TemperatureC
        float SalinityPsu
    }
```

### Ocean Depth Layers (`DimDepthLayer`)

| `DepthLayerKey` | Layer Name | Pressure Range (dbar ≈ meters) |
| :-: | :--- | :--- |
| `1` | Epipelagic | `0 – 200` |
| `2` | Mesopelagic | `200 – 1,000` |
| `3` | Bathypelagic | `1,000 – 4,000` |
| `4` | Abyssopelagic | `4,000 – 12,000` |

---

## Project Structure

```text
ocean-argo-project/
├── argo_phase1.py                 # Phase 1: NetCDF extraction, decoding & ARGO QC filtering
├── argo_phase2.py                 # Phase 2: Star Schema transformation, bulk load & verification
├── argo_dashboard.py              # Phase 3: Interactive Streamlit + Folium + Plotly dashboard
├── requirements.txt               # Python dependencies
├── Dockerfile                     # Container image (Python 3.11 + Microsoft ODBC Driver 18)
├── docker-compose.yml             # SQL Server 2022 + Pipeline job + Dashboard services
├── docker-compose.airflow.yml     # Standalone Apache Airflow container setup
├── .env.example                   # Environment variable template
├── airflow/
│   └── dags/
│       └── argo_pipeline_dag.py   # Weekly Airflow DAG (extract → load → dbt → quality_check)
├── dbt_ocean/
│   ├── dbt_project.yml            # dbt project configuration
│   ├── profiles.yml               # SQL Server connection profile (env-var driven)
│   └── models/
│       ├── sources.yml            # Star Schema source definitions
│       └── marts/
│           ├── mart_layer_year_summary.sql  # Yearly depth-layer temperature & salinity mart
│           └── schema.yml                   # dbt column tests (not_null)
└── data/
    ├── floats/                    # Local offline ARGO NetCDF files (*_prof.nc)
    └── processed/                 # Cleaned CSV output (readings_clean.csv)
```

---

## Key Engineering Highlights

| Area | Design Choice | Why It Matters |
| :--- | :--- | :--- |
| **Scientific Data Quality** | Prefer calibrated `*_ADJUSTED` values; filter strictly to ARGO QC flags `1` (Good) and `2` (Probably Good). | Eliminates sensor drift and invalid ocean measurements before warehousing. |
| **Performance** | Vectorised NumPy/Pandas flattening + SQLAlchemy `to_sql(..., chunksize=50_000)` with `pyodbc` `fast_executemany=True`. | Processes 1M+ readings cleanly without row-by-row Python loops. |
| **Fault Tolerance** | Per-file error isolation in Phase 1; structured `StepError` with actionable ODBC/SQL hints in Phase 2. | One corrupt NetCDF file never breaks the run, and DB failures surface clear root causes in Airflow logs. |
| **Data Safety** | Explicit overwrite confirmation on SQL Server (`--overwrite` or `ARGO_OVERWRITE=1` for automated runs) + SQL Server bound to `127.0.0.1:1433`. | Prevents accidental table drops and avoids exposing the database port on external networks. |
| **Dashboard Efficiency** | Star-schema aggregations pushed down to SQL (`SQL_PROFILES`, `SQL_DEPTH`), weighted non-null KPIs, and dateline-aware Folium trajectories. | Pulls lightweight aggregated frames instead of millions of raw rows, with accurate averages and map rendering. |
| **Analytics & Orchestration** | Versioned SQL marts + tests in **dbt**; weekly scheduling, retries, and referential integrity (`orphans == 0`) in **Airflow**. | Repeatable, testable, production-style data pipeline. |

---

## Quick Start

### Data Input (Offline or Online)
- **Offline (Recommended):** Place ARGO `*_prof.nc` files inside `data/floats/`. The pipeline automatically reads them without network access.
- **Online Fallback:** If `data/floats/` is empty, `argo_phase1.py` downloads floats listed in `FLOATS` from Ifremer GDAC with local caching and atomic file writes.

---

### Option 1: Run with Docker Compose (Recommended)

1. Create your `.env` file from `.env.example` and set a strong password:
   ```powershell
   copy .env.example .env
   # Edit .env and set MSSQL_SA_PASSWORD=<YourStrongPassword>
   ```
2. Start SQL Server, run the ETL pipeline, and launch the dashboard:
   ```powershell
   docker compose up -d sqlserver
   docker compose run --rm pipeline
   docker compose up dashboard
   ```
3. Open the dashboard at **http://localhost:8501**.

> **Note:** SQL Server is exposed only on `127.0.0.1:1433` so you can connect locally via SSMS or dbt without exposing it to your local network.

---

### Option 2: Run Locally on Windows (Without Docker)

1. Install dependencies:
   ```powershell
   pip install -r requirements.txt
   ```
2. Run the ETL pipeline:
   - **Against SQL Server (`OceanDB`):**
     ```powershell
     python argo_phase2.py              # prompts for database name confirmation
     python argo_phase2.py --overwrite  # non-interactive mode for automation
     ```
   - **Quick local test with SQLite (`ocean_test.db`):**
     ```powershell
     python argo_phase2.py --sqlite
     ```
3. Launch the Streamlit dashboard:
   ```powershell
   # For SQL Server:
   streamlit run argo_dashboard.py

   # For SQLite:
   $env:ARGO_USE_SQLITE = "1"
   streamlit run argo_dashboard.py
   ```

---

### Option 3: Run dbt Models & Tests

Install `dbt-sqlserver`, set your SQL Server credentials via environment variables, and run:

```powershell
pip install dbt-sqlserver
$env:DBT_PASSWORD = "<YourStrongPassword>"
# Optional overrides (defaults: 127.0.0.1, sa, OceanDB, ODBC Driver 17 for SQL Server):
# $env:DBT_SERVER = "127.0.0.1"
# $env:DBT_DRIVER = "ODBC Driver 18 for SQL Server"

cd dbt_ocean
dbt run --profiles-dir .
dbt test --profiles-dir .
```

---

### Option 4: Run Apache Airflow

#### Using Docker Compose
```powershell
docker compose -f docker-compose.airflow.yml up
```
Open **http://localhost:8080** (`admin` / `admin`), enable the **`argo_ocean_pipeline`** DAG, and trigger a run.

#### Locally on Windows (CMD / PowerShell)
```powershell
pip install "apache-airflow==3.3.2"
$env:AIRFLOW_HOME = "$env:USERPROFILE\airflow"
$env:AIRFLOW__CORE__DAGS_FOLDER = "C:\path\to\ocean-argo-project\airflow\dags"
$env:ARGO_HOME = "C:\path\to\ocean-argo-project"
$env:ARGO_DB_URL = "sqlite:///C:/path/to/ocean-argo-project/ocean_test.db"  # or mssql+pyodbc://...
$env:ARGO_OVERWRITE = "1"   # required on SQL Server for automated table refresh
$env:ARGO_SKIP_DBT = "1"    # marks dbt task as 'skipped' when running SQLite locally

airflow db migrate
airflow standalone
```

---

## Configuration Reference

| Variable | Default | Description |
| :--- | :--- | :--- |
| `MSSQL_SA_PASSWORD` | *(required in Docker)* | SQL Server `sa` password used by `docker-compose.yml` |
| `ARGO_DB_URL` | *(Windows Auth to `localhost/OceanDB`)* | Full SQLAlchemy connection string (SQL Server or SQLite) |
| `ARGO_SERVER` | `localhost` | SQL Server host/instance when `ARGO_DB_URL` is not set (e.g., `localhost\SQLEXPRESS`) |
| `ARGO_ODBC_DRIVER` | `ODBC Driver 18 for SQL Server` | ODBC driver name for local `pyodbc` connections |
| `ARGO_USE_SQLITE` | *(unset)* | Set to `1` to run the dashboard or Airflow DAG against `ocean_test.db` |
| `ARGO_OVERWRITE` | *(unset)* | Set to `1` to allow non-interactive table drop/recreate on SQL Server |
| `ARGO_HOME` | `/opt/airflow/argo` | Path to the project root used by the Airflow DAG |
| `ARGO_SKIP_DBT` | *(unset)* | Set to `1` to cleanly skip the `dbt_run_and_test` Airflow task in SQLite mode |
| `DBT_PASSWORD` | *(required for dbt)* | SQL Server password used by `dbt_ocean/profiles.yml` |
| `DBT_SERVER` / `DBT_USER` / `DBT_DRIVER` / `DBT_DATABASE` | `127.0.0.1` / `sa` / `ODBC Driver 17 for SQL Server` / `OceanDB` | Optional overrides for `dbt_ocean/profiles.yml` |

---

## Verification & Troubleshooting

- **Automated Verification (`argo_phase2.py` & Airflow `quality_check`):**
  - Verifies `FactOceanReadings` is non-empty (`COUNT(*) > 0`).
  - Verifies referential integrity across dimensions (`orphans == 0`).
  - Summarizes average temperature and salinity by depth layer and year.
- **dbt Data Tests (`dbt test`):**
  - Validates `not_null` constraints on `mart_layer_year_summary` (`LayerName`, `Readings`).
- **SSL Errors During Download:**
  - TLS verification stays enabled by design. Either place local `*_prof.nc` files in `data/floats/`, update CA certificates (`pip install -U certifi`), or set `REQUESTS_CA_BUNDLE` to your corporate proxy certificate.
- **Table Overwrite Warning:**
  - `argo_phase2.py` performs a full refresh (drops and recreates the 5 Star Schema tables). Back up existing data in `OceanDB` before running with `--overwrite` or `ARGO_OVERWRITE=1`.
