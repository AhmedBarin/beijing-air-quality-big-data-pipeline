"""Task 4: Apache Airflow DAG orchestrating the full connected pipeline.

Pipeline flow:
    check_raw_data
        >> batch_etl_sql                 (Task 1: Spark SQL cleaning + analytics + split)
        >> train_ml_model                (Task 3: Spark ML train/eval/save PipelineModel)
        >> [start_stream_producer,       (Feeds unseen 2017 micro-batches every 2s)
            run_structured_streaming]    (Task 2: Live ML scoring, alerts, 6h windows)
        >> generate_final_report         (Validates outputs & writes PIPELINE_SUMMARY.md)
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PROJECT_ROOT = "/opt/project"
RAW_DATA_DIR = Path(PROJECT_ROOT) / "data" / "raw" / "PRSA_Data_20130301-20170228"

SPARK_SUBMIT_CMD = (
    "spark-submit "
    "--master ${SPARK_MASTER_URL:-spark://spark-master:7077} "
    "--conf spark.driver.host=${SPARK_DRIVER_HOST:-airflow-scheduler} "
    "--conf spark.driver.bindAddress=0.0.0.0 "
    "--conf spark.eventLog.enabled=true "
    "--conf spark.eventLog.dir=file:///opt/project/spark-events "
    "--conf spark.sql.shuffle.partitions=8 "
    "--conf spark.cores.max=4 "
    "--conf spark.driver.memory=2g "
    "--conf spark.executor.memory=2g"
)


def verify_raw_dataset() -> None:
    files = sorted(RAW_DATA_DIR.glob("PRSA_Data_*.csv"))
    if len(files) != 12:
        raise FileNotFoundError(
            f"Expected 12 PRSA_Data_*.csv files in {RAW_DATA_DIR}, found {len(files)}."
        )
    total_bytes = sum(f.stat().st_size for f in files)
    print(f"Verified {len(files)} raw station CSV files ({total_bytes:,} bytes total).")


default_args = {
    "owner": "big-data-team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=15),
}

with DAG(
    dag_id="beijing_air_quality_pipeline",
    description="Connected Spark SQL, Spark ML, and Structured Streaming pipeline",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["big-data", "spark-sql", "spark-ml", "streaming", "air-quality"],
    doc_md=__doc__,
) as dag:
    check_raw_data = PythonOperator(
        task_id="check_raw_data",
        python_callable=verify_raw_dataset,
    )

    batch_etl_sql = BashOperator(
        task_id="batch_etl_sql",
        bash_command=(
            f"cd {PROJECT_ROOT} && PYTHONPATH={PROJECT_ROOT} "
            f"{SPARK_SUBMIT_CMD} {PROJECT_ROOT}/src/batch_etl_sql.py"
        ),
    )

    train_ml_model = BashOperator(
        task_id="train_ml_model",
        bash_command=(
            f"cd {PROJECT_ROOT} && PYTHONPATH={PROJECT_ROOT} "
            f"{SPARK_SUBMIT_CMD} {PROJECT_ROOT}/src/train_ml_model.py"
        ),
    )

    start_stream_producer = BashOperator(
        task_id="start_stream_producer",
        bash_command=(
            f"cd {PROJECT_ROOT} && PYTHONPATH={PROJECT_ROOT} "
            "python3 -m src.stream_producer "
            "--initial-delay 8 --hours-per-batch 3 --interval 2 --max-batches 20"
        ),
    )

    run_structured_streaming = BashOperator(
        task_id="run_structured_streaming",
        bash_command=(
            f"cd {PROJECT_ROOT} && PYTHONPATH={PROJECT_ROOT} "
            f"{SPARK_SUBMIT_CMD} {PROJECT_ROOT}/src/streaming_job.py "
            "--duration 75 --trigger '2 seconds' --max-files-per-trigger 2"
        ),
    )

    generate_final_report = BashOperator(
        task_id="generate_final_report",
        bash_command=(
            f"cd {PROJECT_ROOT} && PYTHONPATH={PROJECT_ROOT} "
            "python3 -m src.generate_report"
        ),
    )

    (
        check_raw_data
        >> batch_etl_sql
        >> train_ml_model
        >> [start_stream_producer, run_structured_streaming]
        >> generate_final_report
    )
