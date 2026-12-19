# Beijing Multi-Site Air-Quality End-to-End Big Data Pipeline

An end-to-end connected data pipeline combining **Spark SQL**, **Spark ML**, **Spark Structured Streaming**, and **Apache Airflow** in Docker Compose, complete with **Spark UI** and **Spark History Server** monitoring.

## Dataset

- **Name:** Beijing Multi-Site Air-Quality Data (UCI Machine Learning Repository, Dataset #501)
- **Source:** https://archive.ics.uci.edu/dataset/501/beijing+multi+site+air+quality
- **Size:** 420,768 hourly observations across 12 monitoring stations (`2013-03-01` → `2017-02-28`), 18 columns (6 pollutants, 6 weather variables, timestamp fields, and station name).
- **Missing values:** Marked as `NA` in the raw CSVs and converted to `null` during Spark ingestion.
- **Chronological split (zero data leakage):**
  - `2013–2015`: Spark ML training set
  - `2016`: Spark ML held-out test/evaluation set
  - `2013–2016` (403,776 rows): Spark SQL batch analytics
  - `2017` (16,992 rows): Unseen live events replayed into Spark Structured Streaming

> Note: Raw CSV files are excluded from Git via `.gitignore`. Download them with:
> ```bash
> python scripts/download_data.py
> ```

## Pipeline Architecture

```text
check_raw_data
    └── batch_etl_sql            (Task 1: Spark SQL cleaning, quality audit, split, 6 queries)
            └── train_ml_model   (Task 3: Spark ML Pipeline comparison & save best model)
                    ├── start_stream_producer      (Replays unseen 2017 CSV batches every 2s)
                    └── run_structured_streaming   (Task 2: Live ML scoring, alerts, 6h windows)
                            └── generate_final_report
```

Every stage feeds the next:
1. **Task 1 — Batch Processing (`src/batch_etl_sql.py`)**: Reads all 12 station CSVs with an explicit schema, deduplicates, checks invalid negative readings, flags `PM10 < PM2.5` sensor anomalies (kept for transparency), splits `2013–2016` vs `2017` into Parquet, and answers 6 analytical questions using Spark SQL (aggregations, CTEs, `RANK()`, rolling `AVG()`, `LAG()`).
2. **Task 3 — Machine Learning (`src/train_ml_model.py`)**: Trains and compares `LinearRegression` vs `GBTRegressor` inside self-contained Spark ML `Pipeline`s (`SQLTransformer` → median `Imputer` → `StringIndexer` → `OneHotEncoder` → `VectorAssembler`). Excludes `PM10` so the model estimates `PM2.5` from gas sensors, weather, time, and station. Evaluates RMSE, MAE, R², and severe-smog alert F1 (`PM2.5 ≥ 150.5 µg/m³`), then saves the winning `PipelineModel` to `data/models/best_pm25_model/`.
3. **Task 2 — Real-Time Streaming (`src/stream_producer.py`, `src/streaming_job.py`)**: Atomically drops unseen 2017 CSV micro-batches into `data/stream_input/`. Structured Streaming runs two concurrent queries:
   - `ml_scored_and_alerts`: Loads Task 3's saved `PipelineModel`, predicts `PM2.5` (even when actual `PM2.5` is missing), emits `HIGH` (`≥150.5`), `CRITICAL` (`≥250.5`), and `ANOMALY` (`|actual - predicted| ≥ 100`) alerts.
   - `windowed_station_agg`: Computes event-time watermarked (`6 hours`) 6-hour tumbling window stats per station.
4. **Task 4 — Orchestration (`dags/air_quality_pipeline_dag.py`)**: Schedules (`@daily`), orders, retries, and monitors the full pipeline in Apache Airflow (`LocalExecutor` + PostgreSQL).

## Project Structure

```text
├── docker-compose.yml              # Spark cluster, History Server, Airflow + Postgres
├── docker/
│   ├── spark/                      # Python 3.11 + Java 17 + PySpark 3.5.3
│   └── airflow/                    # Airflow 2.10.5 + Java 17 + PySpark 3.5.3
├── dags/air_quality_pipeline_dag.py
├── scripts/download_data.py
└── src/
    ├── config.py                   # Shared paths, schemas, EPA thresholds, Spark builder
    ├── batch_etl_sql.py            # Task 1
    ├── train_ml_model.py           # Task 3
    ├── stream_producer.py          # 2017 live event simulator
    ├── streaming_job.py            # Task 2
    └── generate_report.py          # Consolidated summary report
```

## How to Run

### Prerequisites
- Docker Desktop (with Docker Compose v2+)
- Python 3.10+ (only to run `scripts/download_data.py` if `data/raw/` isn't populated yet)

### 1. Download the dataset
```bash
python scripts/download_data.py
```

### 2. Build and start the stack
```bash
docker compose up --build -d
```

### 3. Open the Web UIs

| Service | URL | Notes |
|---|---|---|
| **Airflow UI** | http://localhost:8088 | Login: `admin` / `admin` |
| **Spark Master UI** | http://localhost:8080 | Shows worker cores/RAM & active/completed apps |
| **Spark Worker UI** | http://localhost:8081 | Executor status & stdout/stderr logs |
| **Live Spark App UI** | http://localhost:4040 | Active while a Spark job is running |
| **Spark History Server** | http://localhost:18080 | Full Spark UI for **every finished job** |

### 4. Run the full pipeline
1. Open **Airflow UI** at http://localhost:8088.
2. Locate DAG `beijing_air_quality_pipeline` (unpaused automatically).
3. Click **Trigger DAG** (▶).
4. Watch tasks execute in order (`check_raw_data` → `batch_etl_sql` → `train_ml_model` → parallel `start_stream_producer` & `run_structured_streaming` → `generate_final_report`).

### Optional: Continuous Live Streaming Demo
After Task 1 and Task 3 have run at least once, you can run an open-ended live demo while watching **Spark UI** (`http://localhost:4040` → *Structured Streaming* tab):

```bash
# Terminal 1: start Structured Streaming in continuous mode
docker exec -it aq-airflow-scheduler bash -c "cd /opt/project && PYTHONPATH=/opt/project spark-submit --master spark://spark-master:7077 --conf spark.driver.host=airflow-scheduler --conf spark.driver.bindAddress=0.0.0.0 src/streaming_job.py --duration 0 --reset"

# Terminal 2: replay 2017 batches live (use --max-batches 0 for all 59 days)
docker exec -it aq-airflow-scheduler bash -c "cd /opt/project && PYTHONPATH=/opt/project python3 -m src.stream_producer --reset --hours-per-batch 3 --interval 2 --max-batches 40"
```

### 5. Inspect Generated Outputs
- **Task 1 (Batch & SQL):** `data/analytics/q1_station_ranking.csv` … `q6_yoy_change.csv`, `data_quality_report.json`, `missing_values_report.csv`, `data/processed/`
- **Task 3 (ML):** `data/models/model_metrics.json`, `feature_importances.csv`, `test_predictions_sample.csv`, `data/models/best_pm25_model/`
- **Task 2 (Streaming):** `data/stream_output/stream_run_summary.json`, `station_live_summary.csv`, `recent_alerts.csv`, `windowed_station_stats.csv`
- **Combined Report:** `data/reports/PIPELINE_SUMMARY.md` & `pipeline_summary.json`

### 6. Stop everything
```bash
docker compose down
```

## Spark UI Guide (For Team Demo)

Open **http://localhost:4040** during a run (or **http://localhost:18080** afterwards to inspect completed runs):

- **Jobs tab:** Each Spark *action* (`count()`, `write()`, `fit()`, `collect()`) creates a job. Look at job duration and succeeded/failed tasks.
- **Stages tab:** Spark splits jobs into stages wherever a **shuffle** happens (e.g., `groupBy`, `dropDuplicates`, `orderBy`, `JOIN`). Notice **Shuffle Read / Write** bytes and task duration skew.
- **DAG Visualization (inside a Job/Stage):** Shows wide vs. narrow transformations and confirms `spark.sql.shuffle.partitions=8` instead of the default `200`.
- **SQL / DataFrame tab:** Inspects Catalyst physical execution plans (filter pushdown, Parquet scans, `HashAggregate`, `Sort`, `Window`).
- **Structured Streaming tab:** Live during Task 2 — shows both `ml_scored_and_alerts` and `windowed_station_agg` with input rate, processing rate, batch duration, and event-time watermark.
- **Storage & Executors tabs:** Shows cached DataFrames (`df_enriched.cache()`, `train_df.cache()`, `test_df.cache()`), memory usage, and GC/task time on the 4-core worker.

## Team Participation Notes
This pipeline uses classic **US EPA 24-hour PM2.5 breakpoints** applied hourly solely for consistent alerting and categorization across SQL, ML evaluation, and Streaming. All outputs are designed to be easy for every team member to inspect, modify, and explain end-to-end.
