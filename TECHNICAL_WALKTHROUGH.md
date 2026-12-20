# Technical Walkthrough: Beijing Air-Quality Big Data Pipeline

A simple, step-by-step record of **every technical action taken** to build this project — from reading the requirements PDF on an empty folder to having all four tasks running green inside Docker and pushed to GitHub.

---

## High-Level Architecture

```mermaid
flowchart LR
    Raw["12 Raw CSVs\n(420,768 rows)"] --> T1["Task 1: Spark SQL\nClean + Split + 6 Queries"]
    T1 -->|"2013-2016 Parquet\n(403,776 rows)"| T3["Task 3: Spark ML\nCompare & Save PipelineModel"]
    T1 -->|"2017 Parquet\n(16,992 unseen rows)"| Prod["stream_producer.py\nAtomic CSV every 2s"]
    T3 -->|"best_pm25_model"| T2["Task 2: Structured Streaming\nLive Scoring + Alerts + 6h Windows"]
    Prod --> T2
    T2 --> Out["Scored Parquet, Alerts\n& Window Stats"]
    T1 --> Rep["PIPELINE_SUMMARY.md"]
    T3 --> Rep
    Out --> Rep
    AF["Task 4: Apache Airflow\nSchedules, Orders & Monitors All"] -.-> T1
    AF -.-> T3
    AF -.-> Prod
    AF -.-> T2
    AF -.-> Rep
```

---

## Phase 1: Requirements Review & Dataset Selection

1. Read `Big Data Final Project.pdf` (2 pages, 15 marks):
   - Four connected tasks required as **one pipeline** (not separate exercises): Spark SQL (3), Structured Streaming (3), Spark ML (3), Airflow (3), plus Integration/code quality/README (3).
   - Every team needs a **unique dataset**, must explain **Spark UI**, and submits a **Git repo link** with code + README.
2. Evaluated 5 candidate domains by difficulty and setup friction, and selected the **Beijing Multi-Site Air-Quality Data (UCI Dataset #501)** because it:
   - Requires no login to download (~7.8 MB zip).
   - Has 12 uniform CSV files with real missing values (`NA`) for genuine Spark SQL cleaning.
   - Is timestamped hourly (`2013–2017`), making chronological train/test/stream splitting realistic and leakage-free.

---

## Phase 2: Checking the Machine & Choosing Docker

We audited what was installed on Windows:

| Component | Found | Decision |
|---|---|---|
| **Hardware** | 31.6 GB RAM, 12 logical CPUs, 122+ GB free on `D:` | Plenty of room for Docker containers |
| **Git** | `2.54.0.windows.1` | Ready |
| **Python** | `3.13.15` (and `py` default `3.14`) with `numpy`, `pandas`, `pyarrow`, `requests` | Good for profiling & download script, **too new** for PySpark 3.5 directly |
| **Docker & Compose** | Docker `29.6.1`, Compose `v5.3.0`, WSL 2 installed | **Best platform to run everything** |
| **Java / Spark / Hadoop / Airflow** | Missing natively | Avoided installing on Windows |

**Why Docker Compose?**
- Apache Airflow **does not run natively on Windows**.
- Running Spark natively on Windows requires JDK 17 + Hadoop `winutils.exe` DLLs + downgrading Python to `3.10`/`3.11`.
- Docker Compose runs identical Linux containers (`Python 3.11 + Java 17 + PySpark 3.5.3 + Airflow 2.10.5`) so teammates and graders can reproduce the exact setup with one command.

---

## Phase 3: Downloading, Cleaning & Profiling the Dataset

1. Fetched the exact zip URL from UCI's API/page (`https://archive.ics.uci.edu/static/public/501/beijing+multi+site+air+quality+data.zip`) — the first guessed URL returned `404`.
2. Extracted into `data/raw/` and inspected every file.
   - **Important catch:** UCI's outer wrapper zip bundled **three unrelated stray files** (`data.csv`, `test.csv` containing stock OHLCV data, and `2A2478DC-...JPG`) alongside `PRSA2017_Data_20130301-20170228.zip`.
   - Removed the stray files and redundant zips so only `data/raw/PRSA_Data_20130301-20170228/PRSA_Data_*.csv` remained.
   - Wrote `scripts/download_data.py` so anyone cloning the repo fetches **only** the 12 `PRSA_Data_*.csv` files cleanly without committing raw data to Git.
3. Profiled all 12 CSVs with Python/pandas:
   - **420,768 rows × 18 columns**, 12 stations, 16 wind directions, **0** duplicate `(station, year, month, day, hour)` keys, **0** negative `PM2.5` or `RAIN` values.
   - **Missing values (`NA`):** `CO` (20,701), `O3` (13,277), `NO2` (12,116), `SO2` (9,021), `PM2.5` (8,739), `PM10` (6,449), `wd` (1,822), `DEWP` (403), `TEMP` (398), `PRES` (393), `RAIN` (390), `WSPM` (318).
   - **Sensor anomaly found:** **`PM10 < PM2.5` in 21,312 rows** (~5%). Physically `PM2.5` is part of `PM10`; rather than deleting valid pollution data and biasing averages, we decided to **keep and flag** those rows.
   - **Chronological split chosen (no data leakage):**
     - `2013–2016` (**403,776 rows**): historical batch analytics (`2013–2015` = ML train, `2016` = ML test).
     - `2017` Jan–Feb (**16,992 rows**): completely unseen data held out to simulate live streaming.
4. Created runtime directories: `data/{processed,analytics,models,stream_input,stream_output,checkpoints,reports}`, `spark-events`, `logs`, `plugins`.

---

## Phase 4: Building the Docker Compose Stack

Before writing Dockerfiles, we verified version compatibility: **Airflow `2.10.5-python3.11`**, **PySpark `3.5.3`**, **Java `17`**, and **`numpy < 2`** all work cleanly together without `PYTHON_VERSION_MISMATCH`.

Files created:
- **`docker/spark/Dockerfile`**
  - Base: `python:3.11-slim-bookworm`
  - Installs `openjdk-17-jre-headless`, `procps`, `curl`, and creates a portable `/usr/lib/jvm/default-java` symlink (works on both `amd64` and `arm64`).
  - Installs `pyspark==3.5.3`, `numpy==1.26.4`, `pandas==2.2.3`, `pyarrow==17.0.0`.
  - Symlinks the installed `pyspark` package to `/opt/spark` and adds `/opt/spark/bin` to `PATH`.
  - Copies `spark-defaults.conf` to `/opt/spark-conf/`.
  - Creates user `spark` with **UID `50000` / GID `0`** to match Airflow's user (explained in Phase 7).
- **`docker/spark/spark-defaults.conf`**
  - Sets `spark.master spark://spark-master:7077`
  - Turns on **event logging** (`spark.eventLog.enabled true`, `file:///opt/project/spark-events`) so the **Spark History Server** keeps every finished job's UI permanently.
  - Tunes for a local 1-worker Docker container: `spark.sql.shuffle.partitions 8` (instead of Spark's default `200`), `spark.default.parallelism 8`, `spark.cores.max 4`, `2g` driver/executor memory, `KryoSerializer`, and `UTC` session timezone.
- **`docker/airflow/Dockerfile`**
  - Base: `apache/airflow:2.10.5-python3.11`
  - Installs `openjdk-17-jre-headless` and `procps` (official Airflow images don't include Java).
  - Copies the shared `spark-defaults.conf` via Docker BuildKit `additional_contexts`.
  - Installs `pyspark==3.5.3`, `numpy>=1.24,<2`, and `pyarrow` as user `airflow`.
- **`docker-compose.yml`**
  - 7 services on bridge network `bigdata_net`, sharing bind mounts `./src`, `./data`, and `./spark-events` at identical `/opt/project/...` paths so driver and worker see the exact same files:
    - `aq-postgres` (`postgres:16-alpine`) — Airflow metadata DB + persistent volume `postgres_data`.
    - `aq-spark-master` — RPC `:7077`, **Master UI `:8080`**.
    - `aq-spark-worker` — 4 cores / 4 GB RAM, **Worker UI `:8081`**.
    - `aq-spark-history` — **History Server UI `:18080`**.
    - `aq-airflow-init` — one-shot setup creating output folders, running `airflow db migrate`, and creating `admin` / `admin`.
    - `aq-airflow-webserver` — **Airflow UI `:8088`** (remapped from `8080` to avoid colliding with Spark Master).
    - `aq-airflow-scheduler` — `LocalExecutor` running `spark-submit` and hosting the **Live Spark App UI `:4040`**.

---

## Phase 5: Writing the Connected Pipeline Code

1. **`src/config.py` (Shared Foundation)**
   - Centralizes all paths (`PROJECT_ROOT`), chronological split years (`2015`, `2016`, `2017`), EPA-style `PM2.5` breakpoints (`12.0`, `35.4`, `55.4`, `150.4`, `250.4`), and alert thresholds (`HIGH ≥ 150.5`, `CRITICAL ≥ 250.5`, `ANOMALY |err| ≥ 100.0`).
   - Defines explicit `RAW_AIR_QUALITY_SCHEMA` (18 columns).
   - `standardize_columns()` renames `PM2.5` → `pm25` (avoids dot-name bugs in SQL/ML!), lowercases headers, builds `timestamp`, `date`, `day_of_week`, `is_weekend`, and `season`.
   - `build_spark_session()` configures `spark://spark-master:7077`, `spark.driver.host=airflow-scheduler`, `spark.driver.bindAddress=0.0.0.0`, `shuffle.partitions=8`, and event logging.

2. **`src/batch_etl_sql.py` (Task 1 — Spark SQL)**
   - Reads all 12 CSVs with explicit schema and `nullValue="NA"`.
   - Counts missing values per column (`missing_values_report.csv`), deduplicates on `(station, timestamp)`, checks negative values, and flags `pm10_lt_pm25_flag = 1`.
   - Writes two **Parquet** outputs:
     - `data/processed/historical_clean/` (`2013–2016`, partitioned by `year`).
     - `data/processed/stream_source_2017/` (`2017`, raw-compatible columns so Streaming must score fresh).
   - Registers temp view `air_quality` and runs **6 Spark SQL queries** (saved as single readable CSVs in `data/analytics/`):
     - `q1_station_ranking.csv` — avg/median/p95 `PM2.5` & `% unhealthy+`
     - `q2_seasonal_trends.csv` — monthly/seasonal pollutants & temperature
     - `q3_hourly_pattern.csv` — hourly diurnal curve (weekday vs weekend)
     - `q4_weather_impact.csv` — wind-speed buckets × rainy/dry
     - `q5_worst_episodes.csv` — CTE + `RANK()` + 3-day rolling `AVG()` window
     - `q6_yoy_change.csv` — year-over-year `%` change via `LAG()`
   - Writes `data_quality_report.json`.

3. **`src/train_ml_model.py` (Task 3 — Spark ML)**
   - Reads `historical_clean/` Parquet (Task 1's output) and drops rows where target `pm25` is null.
   - Splits chronologically: Train `2013–2015` / Test `2016`.
   - Intentionally excludes `pm10` (near-duplicate of `pm25`) and `row_no` so the model acts as a real virtual sensor using gases (`so2`, `no2`, `co`, `o3`), weather, time, and station.
   - Wraps **all** preprocessing inside each Spark ML `Pipeline` so the saved model handles raw/missing live events identically to training:
     - `SQLTransformer` → fills blank categoricals with `'UNKNOWN'` and casts integer time columns to `DOUBLE` (required by PySpark's `Imputer`!).
     - `Imputer(strategy="median")` → learns medians strictly on `2013–2015`.
     - `StringIndexer(handleInvalid="keep")` → handles unseen/null categories safely.
     - `OneHotEncoder(handleInvalid="keep")` → binary columns for categories.
     - `VectorAssembler` → packs all features into one vector.
   - Trains and compares **`LinearRegression`** (baseline) vs **`GBTRegressor`** (`maxIter=40, maxDepth=6, seed=42`).
   - Evaluates with RMSE, MAE, R² (clipping predictions `≥ 0`), plus severe-smog (`≥ 150.5`) Precision, Recall, F1, and confusion matrix.
   - Saves the winner to `data/models/best_pm25_model/`, plus `model_metrics.json`, `feature_importances.csv`, and `test_predictions_sample.csv`.

4. **`src/stream_producer.py` (Simulated Live Sensor Feed)**
   - Uses `pandas` (no extra Spark JVM needed) to read `stream_source_2017/`.
   - Emits 3 hours × 12 stations = 36 rows every 2 seconds in raw header format (`PM2.5`, `NA`).
   - Writes **atomically** (`.tmp` then `os.replace` to `.csv`) so Spark never reads a half-written file.
   - Tracks progress in `.producer_offset.json` so consecutive runs advance chronologically (supports `--reset`).

5. **`src/streaming_job.py` (Task 2 — Spark Structured Streaming)**
   - Loads Task 3's saved `PipelineModel` from `data/models/best_pm25_model/`.
   - Streams arriving CSVs (`readStream`, `maxFilesPerTrigger=2`) into **two concurrent queries** (`trigger(processingTime="2 seconds")`, separate checkpoints under `data/checkpoints/`):
     - **`ml_scored_and_alerts`:** calls `model.transform()`, predicts `pm25` (even when actual `pm25` is missing!), labels `CRITICAL`/`HIGH`/`ANOMALY`/`NORMAL`, writes scored events & alerts Parquet, and prints live alert banners.
     - **`windowed_station_agg`:** uses **`withWatermark("timestamp", "6 hours")`** + 6-hour tumbling windows per station (`outputMode="update"`), writing `windowed_station_stats.csv`.
   - `--duration 75` stops gracefully for Airflow runs (leaving green status); `--duration 0` runs continuously for live demos.
   - Aggregates final summary files: `stream_run_summary.json`, `station_live_summary.csv`, and `recent_alerts.csv`.

6. **`src/generate_report.py` (Final Summary)**
   - Verifies that `data_quality_report.json`, `model_metrics.json`, and `stream_run_summary.json` all exist, then combines key metrics into `data/reports/pipeline_summary.json` and `data/reports/PIPELINE_SUMMARY.md`.

7. **`dags/air_quality_pipeline_dag.py` (Task 4 — Apache Airflow)**
   - DAG ID: `beijing_air_quality_pipeline` (`schedule="@daily"`, `catchup=False`, `max_active_runs=1`, `retries=1`, `retry_delay=30s`, `execution_timeout=15min`).
   - Dependency graph (parallel fan-out so data arrives *while* streaming listens):
     ```text
     check_raw_data >> batch_etl_sql >> train_ml_model
       >> [start_stream_producer, run_structured_streaming]
       >> generate_final_report
     ```
   - Submits Spark jobs via `BashOperator` running `spark-submit` with `spark://spark-master:7077` and `spark.driver.host=airflow-scheduler`.

8. **`README.md` & `.gitignore`**
   - `README.md` covers dataset, architecture, run commands, Web UIs, continuous demo commands, outputs, and a Spark UI guide for all 3 teammates.
   - `.gitignore` excludes `data/*`, `spark-events/`, `logs/`, `plugins/`, caches, and `Big Data Final Project.pdf`.

---

## Phase 6: Pre-Flight Validation & Docker Build

1. Ran `python -m py_compile` on all 9 Python files → exit `0`.
2. Ran `docker compose config --quiet` → exit `0`.
3. Confirmed Docker Desktop daemon was running (`29.6.1`).
4. Built and started all containers with `docker compose up --build -d` (first build took ~10m 48s downloading base images, OpenJDK 17, and PySpark wheels).

---

## Phase 7: Real Bugs Caught & Fixed During Testing

Every single bug below was caught by actually running the stack end-to-end and inspecting the logs:

1. **Missing `sbin/start-master.sh` in pip PySpark** *(caught before first build)*
   - **Cause:** `pip install pyspark` ships `bin/spark-class`, not the `sbin/` daemon scripts from the Apache tarball.
   - **Fix:** Switched `spark-master`, `spark-worker`, and `spark-history` commands in `docker-compose.yml` to invoke `/opt/spark/bin/spark-class org.apache.spark.deploy.master.Master` / `Worker` / `HistoryServer` directly (also gives clean foreground PID 1 handling).

2. **`pull access denied for beijing-aq-spark`** *(first Compose run)*
   - **Cause:** `spark-worker` and `spark-history` referenced `image: beijing-aq-spark:3.5.3` without a `build:` block, so Compose tried pulling from Docker Hub.
   - **Fix:** Added `build: { context: ./docker/spark }` to both services so Compose builds once and reuses the image across all 3 Spark services.

3. **SQL three-valued `NULL` logic dropped 36,487 valid rows** *(first `batch_etl_sql` run)*
   - **Symptom:** Logs showed `367,289` historical rows instead of `403,776`.
   - **Cause:** In SQL, `NULL < 0` evaluates to `NULL`, and `~NULL` is still `NULL`, so `df_dedup.filter(~invalid_cond)` silently dropped every row containing any `NA` sensor reading!
   - **Fix:** Changed to `df_dedup.filter(~F.coalesce(invalid_cond, F.lit(False)))` — restored all **420,768** rows.

4. **UID mismatch blocked Parquet writes (`IOException: Failed to rename` & `cannotClearOutputDirectoryError`)** *(first `batch_etl_sql` run)*
   - **Symptom:** Driver (`airflow`, UID `50000`) created `historical_clean/_temporary`, worker (`root`, UID `0`) created `task_*` subdirectories owned by `root`, so the driver couldn't rename or delete them.
   - **Fix:** Set `user: "50000:0"` on `spark-master`, `spark-worker`, and `spark-history` in `docker-compose.yml` and cleared the leftover partial folder.

5. **`KerberosAuthException / UnixPrincipal: invalid null input: name`** *(right after setting UID `50000`)*
   - **Cause:** UID `50000` had no `/etc/passwd` entry in `beijing-aq-spark`, so Java's `UnixLoginModule` failed on startup.
   - **Fix:** Added `useradd -u 50000 -g 0 -m -d /home/spark -s /bin/bash spark` + writable `/tmp/spark-work` and `/tmp/spark-local` at the bottom of `docker/spark/Dockerfile` (0.2s cached layer rebuild!). Passed `--work-dir /tmp/spark-work` to `spark-worker`.

6. **Minor test-script note:** `airflow dags state` CLI didn't match the PowerShell polling syntax during monitoring, so we verified completion via `airflow dags list-runs -o json` and `airflow tasks states-for-dag-run`.

---

## Phase 8: Final Verified End-to-End Results

After the fixes, **both** manual Airflow DAG runs succeeded **6/6 tasks green** (latest run `manual__2026-12-19T17:37:24+00:00` finished in **3m 32s**):

- `check_raw_data`: `success` (<1s)
- `batch_etl_sql`: `success` (~34s)
- `train_ml_model`: `success` (~67s)
- `start_stream_producer` & `run_structured_streaming`: `success` in parallel (~48s / ~106s)
- `generate_final_report`: `success` (<1s)

*(The earliest auto-scheduled run `scheduled__2026-12-18` remained red in Airflow history from before the UID fix.)*

**Verified metrics (`data/reports/PIPELINE_SUMMARY.md`):**
- **Task 1 (Spark SQL):** `420,768` ingested / `420,768` clean (`0` dropped), `403,776` historical (`2013–2016`), `16,992` hold-out (`2017`), `21,312` flagged `PM10 < PM2.5`. Top polluted station: **Dongsi (`85.47 µg/m³`, `53.09%` unhealthy+)**, improving `-8.14%` YoY in 2016. Calm dry air (`<1 m/s`) averaged `101.96 µg/m³` vs `26.18 µg/m³` in strong dry wind (`≥5 m/s`).
- **Task 3 (Spark ML, trained `2013–2015` = `292,150` rows, tested `2016` = `103,151` rows):**
  - **`GBTRegressor` (winner):** RMSE `37.372`, MAE `22.484`, R² `0.7563`, severe-alert (`≥150.5`) Precision `0.7605`, Recall `0.7243`, F1 `0.7420` (`TP=9,060, FP=2,853, FN=3,448, TN=87,790`).
  - `LinearRegression`: RMSE `38.985`, MAE `25.567`, R² `0.7348`, F1 `0.6942`.
  - Top features: `co_imp` (`39.4%`), `dewp_imp` (`14.9%`), `month_imp` (`13.0%`), `no2_imp` (`7.8%`), `so2_imp` (`4.0%`).
- **Task 2 (Structured Streaming, unseen Jan 1–5, 2017):** `11` scored batches, `11` window batches, **`1,440` unique events** (zero duplicates across 2 runs thanks to checkpointing), **`22` missing actual `PM2.5` readings imputed live**, `1,319` alerts (`CRITICAL: 1,080`, `HIGH: 233`, `ANOMALY: 6`), avg actual `298.49` vs avg predicted `288.63`, live MAE `89.86` (higher error due to an extreme Jan 2017 winter smog wave far above the ~80 µg/m³ historical mean).
- **Spark History Server (`:18080`):** All 6 completed Spark applications recorded cleanly (`BatchETL-SparkSQL` `31.2s`, `SparkML-Training` `63.1s`, `StructuredStreaming` `101.4s` on the latest run).
- **All Web UIs verified HTTP `200`:** `:8080` (Spark Master), `:8081` (Spark Worker), `:18080` (History Server), `:8088` (Airflow).

---

## Phase 9: Pushing to GitHub

1. Added `Big Data Final Project.pdf` to `.gitignore` so the assignment handout wouldn't be uploaded.
2. Ran `git init -b main`, staged files, verified `git diff --cached --name-only` showed only **15 clean code/config/doc files** (zero raw data, Parquet, models, or logs).
3. Committed as `998d894` (`Add end-to-end Beijing air quality big data pipeline`, `2,141` insertions).
4. Added remote `origin` and pushed `main` to https://github.com/AhmedBarin/beijing-air-quality-big-data-pipeline.

---

## Quick Reference: Running Again

*(If the Spotify stack is currently running on the same default ports, run `docker compose down` inside `D:\Work\github\big-data-project-2` first.)*

```powershell
# Start Beijing stack
cd "D:\Work\github\big data project"
docker compose up -d

# Stop Beijing stack (keeps data & Postgres history)
docker compose down
```

- **Airflow UI:** http://localhost:8088 (`admin` / `admin`) → trigger `beijing_air_quality_pipeline`
- **Spark Master UI:** http://localhost:8080
- **Spark Worker UI:** http://localhost:8081
- **Spark History Server:** http://localhost:18080
- **Live Spark App UI:** http://localhost:4040 *(while a Spark job is running)*
