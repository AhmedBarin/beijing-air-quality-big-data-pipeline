import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parent.parent))
DATA = ROOT / "data"
RAW_DIR = DATA / "raw" / "PRSA_Data_20130301-20170228"
HIST_PATH = DATA / "processed" / "historical_clean"
STREAM_SRC = DATA / "processed" / "stream_source_2017"
ANALYTICS_DIR = DATA / "analytics"
MODELS_DIR = DATA / "models"
MODEL_PATH = MODELS_DIR / "best_pm25_model"
STREAM_IN = DATA / "stream_input"
STREAM_OUT = DATA / "stream_output"
CHECKPOINTS = DATA / "checkpoints"
REPORTS_DIR = DATA / "reports"
EVENTS_DIR = ROOT / "spark-events"

# Time split to avoid leakage: train 2013-2015, test 2016, live stream 2017
TRAIN_END_YEAR = 2015
TEST_YEAR = 2016
STREAM_YEAR = 2017

# Classic US EPA 24h PM2.5 breakpoints (ug/m3), applied hourly
HIGH_PM25 = 150.5
CRITICAL_PM25 = 250.5
ANOMALY_ERR = 100.0

RAW_SCHEMA = StructType([
    StructField("No", IntegerType()),
    StructField("year", IntegerType()),
    StructField("month", IntegerType()),
    StructField("day", IntegerType()),
    StructField("hour", IntegerType()),
    StructField("PM2.5", DoubleType()),
    StructField("PM10", DoubleType()),
    StructField("SO2", DoubleType()),
    StructField("NO2", DoubleType()),
    StructField("CO", DoubleType()),
    StructField("O3", DoubleType()),
    StructField("TEMP", DoubleType()),
    StructField("PRES", DoubleType()),
    StructField("DEWP", DoubleType()),
    StructField("RAIN", DoubleType()),
    StructField("wd", StringType()),
    StructField("WSPM", DoubleType()),
    StructField("station", StringType()),
])

RENAMES = {
    "No": "row_no", "PM2.5": "pm25", "PM10": "pm10", "SO2": "so2",
    "NO2": "no2", "CO": "co", "O3": "o3", "TEMP": "temp",
    "PRES": "pres", "DEWP": "dewp", "RAIN": "rain", "WSPM": "wspm",
}

CAT_COLS = ["station", "wd", "season"]
NUM_COLS = [
    "so2", "no2", "co", "o3", "temp", "pres", "dewp",
    "rain", "wspm", "month", "hour", "day_of_week", "is_weekend",
]


def standardize(df):
    for old, new in RENAMES.items():
        if old in df.columns:
            df = df.withColumnRenamed(old, new)

    return (
        df.withColumn("station", F.trim("station"))
        .withColumn("wd", F.trim("wd"))
        .withColumn("timestamp", F.make_timestamp("year", "month", "day", "hour", F.lit(0), F.lit(0.0)))
        .withColumn("date", F.to_date("timestamp"))
        .withColumn("day_of_week", F.dayofweek("timestamp"))
        .withColumn("is_weekend", F.when(F.col("day_of_week").isin(1, 7), 1).otherwise(0))
        .withColumn(
            "season",
            F.when(F.col("month").isin(12, 1, 2), "Winter")
            .when(F.col("month").isin(3, 4, 5), "Spring")
            .when(F.col("month").isin(6, 7, 8), "Summer")
            .otherwise("Autumn"),
        )
    )


def aqi_category(col_name):
    c = F.col(col_name)
    return (
        F.when(c.isNull(), "Unknown")
        .when(c <= 12.0, "Good")
        .when(c <= 35.4, "Moderate")
        .when(c <= 55.4, "Unhealthy for Sensitive")
        .when(c <= 150.4, "Unhealthy")
        .when(c <= 250.4, "Very Unhealthy")
        .otherwise("Hazardous")
    )


def get_spark(app_name):
    master = os.environ.get("SPARK_MASTER_URL", "local[*]")
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", f"file://{EVENTS_DIR}")
    )
    driver_host = os.environ.get("SPARK_DRIVER_HOST")
    if driver_host and master.startswith("spark://"):
        builder = builder.config("spark.driver.host", driver_host).config("spark.driver.bindAddress", "0.0.0.0")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
