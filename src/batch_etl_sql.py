import json
from pyspark.sql import functions as F

from src.config import (
    ANALYTICS_DIR, HIST_PATH, RAW_DIR, RAW_SCHEMA,
    STREAM_SRC, STREAM_YEAR, aqi_category, get_spark, standardize,
)

AUDIT_COLS = ["pm25", "pm10", "so2", "no2", "co", "o3", "temp", "pres", "dewp", "rain", "wspm", "wd"]
RAW_OUT_COLS = [
    "row_no", "year", "month", "day", "hour", "pm25", "pm10", "so2", "no2",
    "co", "o3", "temp", "pres", "dewp", "rain", "wd", "wspm", "station", "timestamp",
]

QUERIES = {
    "q1_station_ranking.csv": """
        SELECT station, COUNT(*) AS total_hours, COUNT(pm25) AS valid_pm25_hours,
               ROUND(AVG(pm25), 2) AS avg_pm25,
               ROUND(PERCENTILE_APPROX(pm25, 0.5), 2) AS median_pm25,
               ROUND(PERCENTILE_APPROX(pm25, 0.95), 2) AS p95_pm25,
               ROUND(AVG(pm10), 2) AS avg_pm10, ROUND(AVG(no2), 2) AS avg_no2,
               ROUND(100.0 * AVG(is_unhealthy_plus), 2) AS pct_unhealthy_plus
        FROM air_quality GROUP BY station ORDER BY avg_pm25 DESC
    """,
    "q2_seasonal_trends.csv": """
        SELECT year, season, month, COUNT(pm25) AS valid_pm25_hours,
               ROUND(AVG(pm25), 2) AS avg_pm25, ROUND(AVG(so2), 2) AS avg_so2,
               ROUND(AVG(no2), 2) AS avg_no2, ROUND(AVG(o3), 2) AS avg_o3,
               ROUND(AVG(temp), 2) AS avg_temp_c
        FROM air_quality GROUP BY year, season, month ORDER BY year, month
    """,
    "q3_hourly_pattern.csv": """
        SELECT hour, CASE WHEN is_weekend = 1 THEN 'Weekend' ELSE 'Weekday' END AS day_type,
               ROUND(AVG(pm25), 2) AS avg_pm25, ROUND(AVG(no2), 2) AS avg_no2,
               ROUND(AVG(o3), 2) AS avg_o3,
               ROUND(100.0 * AVG(is_unhealthy_plus), 2) AS pct_unhealthy_plus
        FROM air_quality GROUP BY hour, is_weekend ORDER BY hour, day_type
    """,
    "q4_weather_impact.csv": """
        SELECT CASE
                   WHEN wspm < 1.0 THEN '1_Calm (<1 m/s)'
                   WHEN wspm < 2.5 THEN '2_Light (1-2.5 m/s)'
                   WHEN wspm < 5.0 THEN '3_Moderate (2.5-5 m/s)'
                   ELSE '4_Strong (>=5 m/s)'
               END AS wind_bucket,
               CASE WHEN rain > 0 THEN 'Rainy' ELSE 'Dry' END AS weather_state,
               COUNT(pm25) AS observations, ROUND(AVG(pm25), 2) AS avg_pm25,
               ROUND(AVG(pm10), 2) AS avg_pm10,
               ROUND(100.0 * AVG(is_unhealthy_plus), 2) AS pct_unhealthy_plus
        FROM air_quality WHERE wspm IS NOT NULL AND rain IS NOT NULL
        GROUP BY 1, 2 ORDER BY 1, 2
    """,
    "q5_worst_episodes.csv": """
        WITH city_daily AS (
            SELECT date, ROUND(AVG(pm25), 2) AS city_avg_pm25,
                   ROUND(MAX(pm25), 2) AS peak_station_hour_pm25,
                   COUNT(DISTINCT station) AS stations_reporting
            FROM air_quality WHERE pm25 IS NOT NULL GROUP BY date
        ),
        ranked AS (
            SELECT *,
                   ROUND(AVG(city_avg_pm25) OVER (ORDER BY date ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 2) AS rolling_3d_avg_pm25,
                   RANK() OVER (ORDER BY city_avg_pm25 DESC) AS severity_rank
            FROM city_daily
        )
        SELECT date, city_avg_pm25, peak_station_hour_pm25, rolling_3d_avg_pm25, severity_rank, stations_reporting
        FROM ranked WHERE severity_rank <= 10 ORDER BY severity_rank
    """,
    "q6_yoy_change.csv": """
        WITH yearly AS (
            SELECT station, year, ROUND(AVG(pm25), 2) AS avg_pm25,
                   ROUND(100.0 * AVG(is_unhealthy_plus), 2) AS pct_unhealthy_plus
            FROM air_quality WHERE pm25 IS NOT NULL GROUP BY station, year
        )
        SELECT station, year, avg_pm25,
               LAG(avg_pm25) OVER (PARTITION BY station ORDER BY year) AS prev_year_pm25,
               ROUND(100.0 * (avg_pm25 - LAG(avg_pm25) OVER (PARTITION BY station ORDER BY year))
                     / NULLIF(LAG(avg_pm25) OVER (PARTITION BY station ORDER BY year), 0), 2) AS yoy_change_pct,
               pct_unhealthy_plus
        FROM yearly ORDER BY station, year
    """,
}


def main():
    files = sorted(RAW_DIR.glob("PRSA_Data_*.csv"))
    assert len(files) == 12, f"Expected 12 CSVs in {RAW_DIR}, found {len(files)}"

    ANALYTICS_DIR.mkdir(parents=True, exist_ok=True)
    HIST_PATH.parent.mkdir(parents=True, exist_ok=True)

    spark = get_spark("BeijingAirQuality-BatchETL-SparkSQL")
    try:
        raw = (
            spark.read.option("header", True)
            .option("nullValue", "NA")
            .schema(RAW_SCHEMA)
            .csv(str(RAW_DIR / "PRSA_Data_*.csv"))
        )
        raw_count = raw.count()
        df = standardize(raw)

        null_counts = df.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in AUDIT_COLS]).first().asDict()
        null_report = sorted(
            [{"column": c, "null_count": int(n), "null_pct": round(100.0 * n / raw_count, 2)} for c, n in null_counts.items()],
            key=lambda r: r["null_count"],
            reverse=True,
        )

        df_dedup = df.dropDuplicates(["station", "timestamp"])
        dups_removed = raw_count - df_dedup.count()

        invalid = (
            F.col("timestamp").isNull() | F.col("station").isNull()
            | (F.col("pm25") < 0) | (F.col("pm10") < 0) | (F.col("so2") < 0)
            | (F.col("no2") < 0) | (F.col("co") < 0) | (F.col("o3") < 0)
            | (F.col("rain") < 0) | (F.col("wspm") < 0)
        )
        # coalesce prevents SQL from dropping rows whose sensor values are NULL
        df_valid = df_dedup.filter(~F.coalesce(invalid, F.lit(False)))
        clean_count = df_valid.count()
        invalid_removed = (raw_count - dups_removed) - clean_count

        # Flag PM10 < PM2.5 noise instead of dropping ~5% of real readings
        clean = (
            df_valid.withColumn("pm10_lt_pm25_flag", F.when(F.col("pm10") < F.col("pm25"), 1).otherwise(0))
            .withColumn("aqi_category", aqi_category("pm25"))
            .withColumn(
                "is_unhealthy_plus",
                F.when(F.col("pm25").isNull(), None).when(F.col("pm25") > 55.4, 1).otherwise(0),
            )
            .cache()
        )
        flagged_count = int(clean.agg(F.sum("pm10_lt_pm25_flag")).first()[0] or 0)

        hist = clean.filter(F.col("year") < STREAM_YEAR)
        stream_src = clean.filter(F.col("year") >= STREAM_YEAR)
        hist_count, stream_count = hist.count(), stream_src.count()

        hist.write.mode("overwrite").partitionBy("year").parquet(str(HIST_PATH))
        stream_src.select(*RAW_OUT_COLS).orderBy("timestamp", "station").write.mode("overwrite").parquet(str(STREAM_SRC))

        hist.createOrReplaceTempView("air_quality")
        for filename, sql in QUERIES.items():
            res = spark.sql(sql)
            res.toPandas().to_csv(ANALYTICS_DIR / filename, index=False)
            if filename in ("q1_station_ranking.csv", "q4_weather_impact.csv", "q5_worst_episodes.csv"):
                print(f"\n=== {filename} ===")
                res.show(12, truncate=False)

        report = {
            "raw_rows": raw_count,
            "duplicates_removed": dups_removed,
            "invalid_rows_removed": invalid_removed,
            "clean_rows_total": clean_count,
            "historical_rows_2013_2016": hist_count,
            "stream_holdout_rows_2017": stream_count,
            "flagged_pm10_lt_pm25_rows": flagged_count,
            "missing_values_by_column": null_report,
        }
        (ANALYTICS_DIR / "data_quality_report.json").write_text(json.dumps(report, indent=2))
        spark.createDataFrame(null_report).toPandas().to_csv(ANALYTICS_DIR / "missing_values_report.csv", index=False)

        clean.unpersist()
        print(f"Done: {hist_count:,} historical rows, {stream_count:,} stream hold-out rows.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
