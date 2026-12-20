from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

ROOT = "/opt/project"
RAW_DIR = Path(ROOT) / "data" / "raw" / "PRSA_Data_20130301-20170228"

SPARK_SUBMIT = (
    "spark-submit --master ${SPARK_MASTER_URL:-spark://spark-master:7077} "
    "--conf spark.driver.host=${SPARK_DRIVER_HOST:-airflow-scheduler} "
    "--conf spark.driver.bindAddress=0.0.0.0 "
    "--conf spark.eventLog.enabled=true "
    "--conf spark.eventLog.dir=file:///opt/project/spark-events "
    "--conf spark.sql.shuffle.partitions=8 --conf spark.cores.max=4 "
    "--conf spark.driver.memory=2g --conf spark.executor.memory=2g"
)


def check_files():
    files = list(RAW_DIR.glob("PRSA_Data_*.csv"))
    assert len(files) == 12, f"Expected 12 CSVs in {RAW_DIR}, found {len(files)}"
    print(f"Found {len(files)} raw station CSV files.")


with DAG(
    dag_id="beijing_air_quality_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "big-data-team", "retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["big-data", "spark", "air-quality"],
) as dag:
    check = PythonOperator(task_id="check_raw_data", python_callable=check_files)

    batch = BashOperator(
        task_id="batch_etl_sql",
        bash_command=f"cd {ROOT} && PYTHONPATH={ROOT} {SPARK_SUBMIT} {ROOT}/src/batch_etl_sql.py",
    )
    ml = BashOperator(
        task_id="train_ml_model",
        bash_command=f"cd {ROOT} && PYTHONPATH={ROOT} {SPARK_SUBMIT} {ROOT}/src/train_ml_model.py",
    )
    producer = BashOperator(
        task_id="start_stream_producer",
        bash_command=f"cd {ROOT} && PYTHONPATH={ROOT} python3 -m src.stream_producer --initial-delay 8 --hours-per-batch 3 --interval 2 --max-batches 20",
    )
    streaming = BashOperator(
        task_id="run_structured_streaming",
        bash_command=f"cd {ROOT} && PYTHONPATH={ROOT} {SPARK_SUBMIT} {ROOT}/src/streaming_job.py --duration 75 --trigger '2 seconds' --max-files-per-trigger 2",
    )
    report = BashOperator(
        task_id="generate_final_report",
        bash_command=f"cd {ROOT} && PYTHONPATH={ROOT} python3 -m src.generate_report",
    )

    check >> batch >> ml >> [producer, streaming] >> report
