"""Shared configuration, schemas, thresholds, and Spark session factory."""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Paths (default to /opt/project inside Docker; fallback to repo root locally)
PROJECT_ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parent.parent))
DATA_DIR = PROJECT_ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw" / "PRSA_Data_20130301-20170228"
PROCESSED_DIR = DATA_DIR / "processed"
HISTORICAL_CLEAN_PATH = PROCESSED_DIR / "historical_clean"
STREAM_SOURCE_PATH = PROCESSED_DIR / "stream_source_2017"
ANALYTICS_DIR = DATA_DIR / "analytics"
MODELS_DIR = DATA_DIR / "models"
BEST_MODEL_PATH = MODELS_DIR / "best_pm25_model"
STREAM_INPUT_DIR = DATA_DIR / "stream_input"
STREAM_OUTPUT_DIR = DATA_DIR / "stream_output"
CHECKPOINTS_DIR = DATA_DIR / "checkpoints"
REPORTS_DIR = DATA_DIR / "reports"
SPARK_EVENTS_DIR = PROJECT_ROOT / "spark-events"

# Chronological split (zero data leakage)
TRAIN_END_YEAR = 2015      # 2013-03 -> 2015-12
TEST_YEAR = 2016           # 2016-01 -> 2016-12
STREAM_YEAR = 2017         # 2017-01 -> 2017-02 (unseen live stream replay)

# Classic US EPA 24-hour PM2.5 breakpoints (ug/m^3), applied hourly for alerting
PM25_GOOD_MAX = 12.0
PM25_MODERATE_MAX = 35.4
PM25_USG_MAX = 55.4
PM25_UNHEALTHY_MAX = 150.4
PM25_VERY_UNHEALTHY_MAX = 250.4

HIGH_ALERT_PM25 = 150.5       # Very Unhealthy
CRITICAL_ALERT_PM25 = 250.5   # Hazardous
ANOMALY_ERROR_PM25 = 100.0    # Large |actual - predicted| divergence

# Raw schema matching UCI PRSA_Data_*.csv files (note literal "PM2.5" header)
RAW_AIR_QUALITY_SCHEMA = StructType(
    [
        StructField("No", IntegerType(), True),
        StructField("year", IntegerType(), True),
        StructField("month", IntegerType(), True),
        StructField("day", IntegerType(), True),
        StructField("hour", IntegerType(), True),
        StructField("PM2.5", DoubleType(), True),
        StructField("PM10", DoubleType(), True),
        StructField("SO2", DoubleType(), True),
        StructField("NO2", DoubleType(), True),
        StructField("CO", DoubleType(), True),
        StructField("O3", DoubleType(), True),
        StructField("TEMP", DoubleType(), True),
        StructField("PRES", DoubleType(), True),
        StructField("DEWP", DoubleType(), True),
        StructField("RAIN", DoubleType(), True),
        StructField("wd", StringType(), True),
        StructField("WSPM", DoubleType(), True),
        StructField("station", StringType(), True),
    ]
)

RENAME_MAP = {
    "No": "row_no",
    "PM2.5": "pm25",
    "PM10": "pm10",
    "SO2": "so2",
    "NO2": "no2",
    "CO": "co",
    "O3": "o3",
    "TEMP": "temp",
    "PRES": "pres",
    "DEWP": "dewp",
    "RAIN": "rain",
    "WSPM": "wspm",
}

# Clean numeric columns used in analytics & validation
POLLUTANT_COLS = ["pm25", "pm10", "so2", "no2", "co", "o3"]
WEATHER_COLS = ["temp", "pres", "dewp", "rain", "wspm"]

# ML features (PM10 is intentionally excluded so the model estimates PM2.5
# from gas sensors, weather, time, and station rather than a near-duplicate reading)
ML_CATEGORICAL_COLS = ["station", "wd", "season"]
ML_NUMERIC_COLS = [
    "so2",
    "no2",
    "co",
    "o3",
    "temp",
    "pres",
    "dewp",
    "rain",
    "wspm",
    "month",
    "hour",
    "day_of_week",
    "is_weekend",
]
ML_TARGET_COL = "pm25"


def standardize_columns(df):
    """Rename raw UCI headers to lowercase SQL/ML-safe names and add time features."""
    for old_name, new_name in RENAME_MAP.items():
        if old_name in df.columns:
            df = df.withColumnRenamed(old_name, new_name)

    return (
        df.withColumn("station", F.trim(F.col("station")))
        .withColumn("wd", F.trim(F.col("wd")))
        .withColumn(
            "timestamp",
            F.make_timestamp(
                F.col("year"),
                F.col("month"),
                F.col("day"),
                F.col("hour"),
                F.lit(0),
                F.lit(0.0),
            ),
        )
        .withColumn("date", F.to_date(F.col("timestamp")))
        .withColumn("day_of_week", F.dayofweek(F.col("timestamp")))
        .withColumn(
            "is_weekend",
            F.when(F.col("day_of_week").isin(1, 7), F.lit(1)).otherwise(F.lit(0)),
        )
        .withColumn(
            "season",
            F.when(F.col("month").isin(12, 1, 2), F.lit("Winter"))
            .when(F.col("month").isin(3, 4, 5), F.lit("Spring"))
            .when(F.col("month").isin(6, 7, 8), F.lit("Summer"))
            .otherwise(F.lit("Autumn")),
        )
    )


def pm25_category_expr(col_name: str):
    """Return a Spark Column mapping a PM2.5 value to an EPA-style category."""
    c = F.col(col_name)
    return (
        F.when(c.isNull(), F.lit("Unknown"))
        .when(c <= PM25_GOOD_MAX, F.lit("Good"))
        .when(c <= PM25_MODERATE_MAX, F.lit("Moderate"))
        .when(c <= PM25_USG_MAX, F.lit("Unhealthy for Sensitive"))
        .when(c <= PM25_UNHEALTHY_MAX, F.lit("Unhealthy"))
        .when(c <= PM25_VERY_UNHEALTHY_MAX, F.lit("Very Unhealthy"))
        .otherwise(F.lit("Hazardous"))
    )


def build_spark_session(app_name: str) -> SparkSession:
    """Create a SparkSession configured for Docker standalone cluster or local mode."""
    master_url = os.environ.get("SPARK_MASTER_URL", "local[*]")
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master_url)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", f"file://{SPARK_EVENTS_DIR}")
    )

    driver_host = os.environ.get("SPARK_DRIVER_HOST")
    if driver_host and master_url.startswith("spark://"):
        builder = builder.config("spark.driver.host", driver_host).config(
            "spark.driver.bindAddress", "0.0.0.0"
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
