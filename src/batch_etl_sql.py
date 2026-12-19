"""Task 1: Batch Processing & Analytics with Spark SQL.

1. Reads all 12 Beijing station CSV files with an explicit schema (NA -> null).
2. Standardizes headers, derives timestamp/calendar/season/AQI fields.
3. Deduplicates, checks invalid negative values, flags physical sensor anomalies
   (PM10 < PM2.5), and generates a data quality report.
4. Splits chronologically to avoid leakage:
     - 2013-2016 -> data/processed/historical_clean/ (Parquet, partitioned by year)
     - 2017      -> data/processed/stream_source_2017/ (Parquet, unseen live replay)
5. Runs 6 meaningful Spark SQL analytical queries (including CTEs & window functions)
   and saves clean CSV results to data/analytics/.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from pyspark.sql import functions as F

from src.config import (
    ANALYTICS_DIR,
    HISTORICAL_CLEAN_PATH,
    PM25_USG_MAX,
    POLLUTANT_COLS,
    RAW_AIR_QUALITY_SCHEMA,
    RAW_DATA_DIR,
    STREAM_SOURCE_PATH,
    STREAM_YEAR,
    WEATHER_COLS,
    build_spark_session,
    pm25_category_expr,
    standardize_columns,
)


def write_single_csv(df, output_path: Path) -> None:
    """Save a small aggregated Spark DataFrame as one readable CSV file."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.toPandas().to_csv(output_path, index=False)


def main() -> None:
    csv_glob = str(RAW_DATA_DIR / "PRSA_Data_*.csv")
    raw_files = sorted(RAW_DATA_DIR.glob("PRSA_Data_*.csv"))
    if len(raw_files) != 12:
        raise FileNotFoundError(
            f"Expected 12 PRSA_Data_*.csv files in {RAW_DATA_DIR}, found {len(raw_files)}. "
            "Run scripts/download_data.py first."
        )

    ANALYTICS_DIR.mkdir(parents=True, exist_ok=True)
    HISTORICAL_CLEAN_PATH.parent.mkdir(parents=True, exist_ok=True)

    spark = build_spark_session("BeijingAirQuality-BatchETL-SparkSQL")
    try:
        print(f"Reading 12 station CSV files from {csv_glob} ...")
        raw_df = (
            spark.read.format("csv")
            .option("header", True)
            .option("nullValue", "NA")
            .schema(RAW_AIR_QUALITY_SCHEMA)
            .load(csv_glob)
        )

        raw_count = raw_df.count()
        df = standardize_columns(raw_df)

        # Missing value audit before any filtering
        audit_cols = POLLUTANT_COLS + WEATHER_COLS + ["wd"]
        null_exprs = [
            F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
            for c in audit_cols
        ]
        null_counts_row = df.agg(*null_exprs).first().asDict()
        null_report = [
            {
                "column": col,
                "null_count": int(cnt),
                "null_pct": round(100.0 * int(cnt) / raw_count, 2),
            }
            for col, cnt in null_counts_row.items()
        ]
        null_report.sort(key=lambda r: r["null_count"], reverse=True)

        # Deduplicate defensively on (station, timestamp)
        df_dedup = df.dropDuplicates(["station", "timestamp"])
        after_dedup_count = df_dedup.count()
        duplicates_removed = raw_count - after_dedup_count

        # Remove rows with impossible timestamps or negative pollutant/rain/wind readings
        invalid_cond = (
            F.col("timestamp").isNull()
            | F.col("station").isNull()
            | (F.col("pm25") < 0)
            | (F.col("pm10") < 0)
            | (F.col("so2") < 0)
            | (F.col("no2") < 0)
            | (F.col("co") < 0)
            | (F.col("o3") < 0)
            | (F.col("rain") < 0)
            | (F.col("wspm") < 0)
        )
        # Use coalesce(..., False) so SQL three-valued logic does not drop rows with NULLs
        df_valid = df_dedup.filter(~F.coalesce(invalid_cond, F.lit(False)))
        clean_count = df_valid.count()
        invalid_removed = after_dedup_count - clean_count

        # Flag (do not drop) sensor anomaly where PM10 < PM2.5 so analytics stays transparent
        df_enriched = (
            df_valid.withColumn(
                "pm10_lt_pm25_flag",
                F.when(
                    F.col("pm10").isNotNull()
                    & F.col("pm25").isNotNull()
                    & (F.col("pm10") < F.col("pm25")),
                    F.lit(1),
                ).otherwise(F.lit(0)),
            )
            .withColumn("aqi_category", pm25_category_expr("pm25"))
            .withColumn(
                "is_unhealthy_plus",
                F.when(F.col("pm25").isNull(), F.lit(None).cast("int"))
                .when(F.col("pm25") > PM25_USG_MAX, F.lit(1))
                .otherwise(F.lit(0)),
            )
            .cache()
        )

        pm10_lt_pm25_count = int(
            df_enriched.agg(F.sum("pm10_lt_pm25_flag")).first()[0] or 0
        )

        # Chronological split: 2013-2016 historical vs 2017 unseen live replay
        historical_df = df_enriched.filter(F.col("year") < STREAM_YEAR)
        stream_source_df = df_enriched.filter(F.col("year") >= STREAM_YEAR)

        historical_count = historical_df.count()
        stream_source_count = stream_source_df.count()

        print(
            f"Writing historical Parquet ({historical_count:,} rows) -> {HISTORICAL_CLEAN_PATH}"
        )
        (
            historical_df.write.mode("overwrite")
            .partitionBy("year")
            .parquet(str(HISTORICAL_CLEAN_PATH))
        )

        print(
            f"Writing 2017 stream source Parquet ({stream_source_count:,} rows) -> {STREAM_SOURCE_PATH}"
        )
        # Keep raw-compatible columns in 2017 replay file so streaming must score & engineer live
        (
            stream_source_df.select(
                "row_no",
                "year",
                "month",
                "day",
                "hour",
                "pm25",
                "pm10",
                "so2",
                "no2",
                "co",
                "o3",
                "temp",
                "pres",
                "dewp",
                "rain",
                "wd",
                "wspm",
                "station",
                "timestamp",
            )
            .orderBy("timestamp", "station")
            .write.mode("overwrite")
            .parquet(str(STREAM_SOURCE_PATH))
        )

        # Register historical cleaned data as a Spark SQL temp view for Task 1 analytics
        historical_df.createOrReplaceTempView("air_quality")

        # Q1: Station pollution ranking
        q1_station_ranking = spark.sql(
            """
            SELECT
                station,
                COUNT(*) AS total_hours,
                COUNT(pm25) AS valid_pm25_hours,
                ROUND(AVG(pm25), 2) AS avg_pm25,
                ROUND(PERCENTILE_APPROX(pm25, 0.5), 2) AS median_pm25,
                ROUND(PERCENTILE_APPROX(pm25, 0.95), 2) AS p95_pm25,
                ROUND(AVG(pm10), 2) AS avg_pm10,
                ROUND(AVG(no2), 2) AS avg_no2,
                ROUND(100.0 * AVG(is_unhealthy_plus), 2) AS pct_unhealthy_plus
            FROM air_quality
            GROUP BY station
            ORDER BY avg_pm25 DESC
            """
        )

        # Q2: Seasonal & monthly trends (shows winter heating spikes vs summer ozone peak)
        q2_seasonal_trends = spark.sql(
            """
            SELECT
                year,
                season,
                month,
                COUNT(pm25) AS valid_pm25_hours,
                ROUND(AVG(pm25), 2) AS avg_pm25,
                ROUND(AVG(so2), 2) AS avg_so2,
                ROUND(AVG(no2), 2) AS avg_no2,
                ROUND(AVG(o3), 2) AS avg_o3,
                ROUND(AVG(temp), 2) AS avg_temp_c
            FROM air_quality
            GROUP BY year, season, month
            ORDER BY year, month
            """
        )

        # Q3: Hourly diurnal pattern comparing weekdays vs weekends
        q3_hourly_pattern = spark.sql(
            """
            SELECT
                hour,
                CASE WHEN is_weekend = 1 THEN 'Weekend' ELSE 'Weekday' END AS day_type,
                ROUND(AVG(pm25), 2) AS avg_pm25,
                ROUND(AVG(no2), 2) AS avg_no2,
                ROUND(AVG(o3), 2) AS avg_o3,
                ROUND(100.0 * AVG(is_unhealthy_plus), 2) AS pct_unhealthy_plus
            FROM air_quality
            GROUP BY hour, is_weekend
            ORDER BY hour, day_type
            """
        )

        # Q4: Impact of wind speed and rainfall on PM2.5 dispersion
        q4_weather_impact = spark.sql(
            """
            SELECT
                CASE
                    WHEN wspm < 1.0 THEN '1_Calm (<1 m/s)'
                    WHEN wspm < 2.5 THEN '2_Light (1-2.5 m/s)'
                    WHEN wspm < 5.0 THEN '3_Moderate (2.5-5 m/s)'
                    ELSE '4_Strong (>=5 m/s)'
                END AS wind_bucket,
                CASE WHEN rain > 0 THEN 'Rainy' ELSE 'Dry' END AS weather_state,
                COUNT(pm25) AS observations,
                ROUND(AVG(pm25), 2) AS avg_pm25,
                ROUND(AVG(pm10), 2) AS avg_pm10,
                ROUND(100.0 * AVG(is_unhealthy_plus), 2) AS pct_unhealthy_plus
            FROM air_quality
            WHERE wspm IS NOT NULL AND rain IS NOT NULL
            GROUP BY 1, 2
            ORDER BY 1, 2
            """
        )

        # Q5: Top 10 worst city-wide smog days with 3-day rolling average (CTE + Window)
        q5_worst_episodes = spark.sql(
            """
            WITH city_daily AS (
                SELECT
                    date,
                    ROUND(AVG(pm25), 2) AS city_avg_pm25,
                    ROUND(MAX(pm25), 2) AS peak_station_hour_pm25,
                    COUNT(DISTINCT station) AS stations_reporting
                FROM air_quality
                WHERE pm25 IS NOT NULL
                GROUP BY date
            ),
            with_rolling AS (
                SELECT
                    date,
                    city_avg_pm25,
                    peak_station_hour_pm25,
                    ROUND(
                        AVG(city_avg_pm25) OVER (
                            ORDER BY date
                            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
                        ),
                        2
                    ) AS rolling_3d_avg_pm25,
                    RANK() OVER (ORDER BY city_avg_pm25 DESC) AS severity_rank,
                    stations_reporting
                FROM city_daily
            )
            SELECT *
            FROM with_rolling
            WHERE severity_rank <= 10
            ORDER BY severity_rank
            """
        )

        # Q6: Year-over-year PM2.5 change (2013 -> 2016) per station using LAG()
        q6_yoy_change = spark.sql(
            """
            WITH yearly_station AS (
                SELECT
                    station,
                    year,
                    ROUND(AVG(pm25), 2) AS avg_pm25,
                    ROUND(100.0 * AVG(is_unhealthy_plus), 2) AS pct_unhealthy_plus
                FROM air_quality
                WHERE pm25 IS NOT NULL
                GROUP BY station, year
            )
            SELECT
                station,
                year,
                avg_pm25,
                LAG(avg_pm25) OVER (PARTITION BY station ORDER BY year) AS prev_year_pm25,
                ROUND(
                    100.0 * (
                        avg_pm25 - LAG(avg_pm25) OVER (PARTITION BY station ORDER BY year)
                    ) / NULLIF(LAG(avg_pm25) OVER (PARTITION BY station ORDER BY year), 0),
                    2
                ) AS yoy_change_pct,
                pct_unhealthy_plus
            FROM yearly_station
            ORDER BY station, year
            """
        )

        # Persist analytics CSVs
        write_single_csv(q1_station_ranking, ANALYTICS_DIR / "q1_station_ranking.csv")
        write_single_csv(q2_seasonal_trends, ANALYTICS_DIR / "q2_seasonal_trends.csv")
        write_single_csv(q3_hourly_pattern, ANALYTICS_DIR / "q3_hourly_pattern.csv")
        write_single_csv(q4_weather_impact, ANALYTICS_DIR / "q4_weather_impact.csv")
        write_single_csv(q5_worst_episodes, ANALYTICS_DIR / "q5_worst_episodes.csv")
        write_single_csv(q6_yoy_change, ANALYTICS_DIR / "q6_yoy_change.csv")

        # Save data quality summary
        quality_summary = {
            "raw_rows": int(raw_count),
            "duplicates_removed": int(duplicates_removed),
            "invalid_rows_removed": int(invalid_removed),
            "clean_rows_total": int(clean_count),
            "historical_rows_2013_2016": int(historical_count),
            "stream_holdout_rows_2017": int(stream_source_count),
            "flagged_pm10_lt_pm25_rows": int(pm10_lt_pm25_count),
            "missing_values_by_column": null_report,
        }
        (ANALYTICS_DIR / "data_quality_report.json").write_text(
            json.dumps(quality_summary, indent=2), encoding="utf-8"
        )
        spark.createDataFrame(null_report).toPandas().to_csv(
            ANALYTICS_DIR / "missing_values_report.csv", index=False
        )

        print("\n=== DATA QUALITY SUMMARY ===")
        print(json.dumps({k: v for k, v in quality_summary.items() if k != "missing_values_by_column"}, indent=2))
        print("\n=== Q1: STATION POLLUTION RANKING (2013-2016) ===")
        q1_station_ranking.show(12, truncate=False)
        print("=== Q4: WEATHER IMPACT ON PM2.5 ===")
        q4_weather_impact.show(20, truncate=False)
        print("=== Q5: TOP 10 WORST SMOG DAYS ===")
        q5_worst_episodes.show(10, truncate=False)

        df_enriched.unpersist()
        print("Task 1 (Batch ETL + Spark SQL Analytics) completed successfully.")
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Batch ETL failed: {exc}", file=sys.stderr)
        raise
