"""Task 2: Real-Time Processing with Spark Structured Streaming.

Consumes live CSV micro-batches arriving in data/stream_input/ (unseen 2017
sensor readings) and runs TWO concurrent Structured Streaming queries:

  1. ml_scored_and_alerts:
     Loads the saved Spark ML PipelineModel from Task 3, scores every incoming
     event (predicting PM2.5 even when actual PM2.5 is missing!), detects
     HIGH / CRITICAL pollution alerts and ANOMALY spikes, and appends scored
     results & alerts to Parquet under data/stream_output/.

  2. windowed_station_agg:
     Uses event-time watermarking (6 hours) and 6-hour tumbling windows per
     station to continuously track avg/min/max PM2.5 and reading counts,
     writing live updates to data/stream_output/windowed_station_stats.csv.

Use --duration <seconds> (e.g., 75) for scheduled Airflow runs so the task
processes real live micro-batches and completes cleanly, or --duration 0 for
continuous live monitoring (Ctrl+C to stop).
"""

from __future__ import annotations

import argparse
import csv
import json
import shutil
import sys
import time

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from src.config import (
    ANOMALY_ERROR_PM25,
    BEST_MODEL_PATH,
    CHECKPOINTS_DIR,
    CRITICAL_ALERT_PM25,
    HIGH_ALERT_PM25,
    RAW_AIR_QUALITY_SCHEMA,
    STREAM_INPUT_DIR,
    STREAM_OUTPUT_DIR,
    build_spark_session,
    pm25_category_expr,
    standardize_columns,
)


def reset_streaming_state() -> None:
    for target in (STREAM_OUTPUT_DIR, CHECKPOINTS_DIR):
        if target.exists():
            shutil.rmtree(target)
        target.mkdir(parents=True, exist_ok=True)


def write_stream_summary(spark, run_seconds: float, scored_batches: int, window_batches: int) -> None:
    """Aggregate accumulated streaming outputs into clean summary JSON/CSV files."""
    scored_path = STREAM_OUTPUT_DIR / "scored_events"
    alerts_path = STREAM_OUTPUT_DIR / "alerts"

    summary = {
        "duration_seconds": round(run_seconds, 1),
        "scored_batches_processed": scored_batches,
        "window_batches_processed": window_batches,
        "total_scored_events": 0,
        "missing_actual_pm25_imputed_live": 0,
        "total_alerts": 0,
        "alerts_by_level": {},
        "avg_actual_pm25": None,
        "avg_predicted_pm25": None,
        "live_mae_ug_m3": None,
    }

    if scored_path.exists() and any(scored_path.rglob("*.parquet")):
        scored_df = spark.read.parquet(str(scored_path))
        stats = (
            scored_df.agg(
                F.count("*").alias("total_events"),
                F.sum(F.when(F.col("pm25").isNull(), 1).otherwise(0)).alias("imputed_count"),
                F.avg("pm25").alias("avg_actual"),
                F.avg("predicted_pm25").alias("avg_pred"),
                F.avg("abs_error").alias("mae"),
            )
            .first()
            .asDict()
        )
        summary["total_scored_events"] = int(stats["total_events"] or 0)
        summary["missing_actual_pm25_imputed_live"] = int(stats["imputed_count"] or 0)
        if stats["avg_actual"] is not None:
            summary["avg_actual_pm25"] = round(float(stats["avg_actual"]), 2)
        if stats["avg_pred"] is not None:
            summary["avg_predicted_pm25"] = round(float(stats["avg_pred"]), 2)
        if stats["mae"] is not None:
            summary["live_mae_ug_m3"] = round(float(stats["mae"]), 2)

        station_summary = (
            scored_df.groupBy("station")
            .agg(
                F.count("*").alias("events"),
                F.round(F.avg("pm25"), 2).alias("avg_actual_pm25"),
                F.round(F.avg("predicted_pm25"), 2).alias("avg_predicted_pm25"),
                F.round(F.max("pm25"), 2).alias("max_actual_pm25"),
                F.sum(F.when(F.col("alert_level") != "NORMAL", 1).otherwise(0)).alias(
                    "alert_count"
                ),
            )
            .orderBy(F.desc("avg_predicted_pm25"))
        )
        station_summary.toPandas().to_csv(
            STREAM_OUTPUT_DIR / "station_live_summary.csv", index=False
        )

    if alerts_path.exists() and any(alerts_path.rglob("*.parquet")):
        alerts_df = spark.read.parquet(str(alerts_path))
        summary["total_alerts"] = int(alerts_df.count())
        by_level = alerts_df.groupBy("alert_level").count().collect()
        summary["alerts_by_level"] = {r["alert_level"]: int(r["count"]) for r in by_level}

        (
            alerts_df.orderBy(F.desc("timestamp"), F.desc("predicted_pm25"))
            .limit(100)
            .withColumn("timestamp", F.col("timestamp").cast("string"))
            .toPandas()
            .to_csv(STREAM_OUTPUT_DIR / "recent_alerts.csv", index=False)
        )

    (STREAM_OUTPUT_DIR / "stream_run_summary.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )
    print("\n=== STREAMING RUN SUMMARY ===")
    print(json.dumps(summary, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Spark Structured Streaming air-quality scoring.")
    parser.add_argument("--duration", type=int, default=75, help="Run duration in seconds (0 = infinite)")
    parser.add_argument("--trigger", default="2 seconds", help="Micro-batch trigger interval")
    parser.add_argument("--max-files-per-trigger", type=int, default=2, help="Max CSV files per batch")
    parser.add_argument("--reset", action="store_true", help="Clear previous stream outputs & checkpoints")
    args = parser.parse_args()

    if not BEST_MODEL_PATH.exists():
        raise FileNotFoundError(
            f"Saved ML model not found at {BEST_MODEL_PATH}. "
            "Run Task 3 (train_ml_model.py) first."
        )

    STREAM_INPUT_DIR.mkdir(parents=True, exist_ok=True)
    if args.reset:
        reset_streaming_state()
    else:
        STREAM_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        CHECKPOINTS_DIR.mkdir(parents=True, exist_ok=True)

    scored_dir = STREAM_OUTPUT_DIR / "scored_events"
    alerts_dir = STREAM_OUTPUT_DIR / "alerts"
    window_csv = STREAM_OUTPUT_DIR / "windowed_station_stats.csv"

    spark = build_spark_session("BeijingAirQuality-StructuredStreaming")
    try:
        print(f"Loading saved Spark ML PipelineModel from {BEST_MODEL_PATH} ...")
        model = PipelineModel.load(str(BEST_MODEL_PATH))

        raw_stream = (
            spark.readStream.format("csv")
            .option("header", True)
            .option("nullValue", "NA")
            .option("maxFilesPerTrigger", args.max_files_per_trigger)
            .schema(RAW_AIR_QUALITY_SCHEMA)
            .load(str(STREAM_INPUT_DIR))
        )

        # Standardize headers & build timestamp once for both streaming queries
        std_stream = standardize_columns(raw_stream)

        # Counters & state kept on driver for clean per-batch logging & window CSV snapshots
        counters = {"scored_batches": 0, "window_batches": 0}
        window_state: dict[tuple[str, str, str], dict] = {}

        def process_scoring_batch(batch_df, batch_id: int) -> None:
            if batch_df.isEmpty():
                return

            preds = model.transform(batch_df)
            scored = (
                preds.withColumn(
                    "predicted_pm25",
                    F.round(F.greatest(F.lit(0.0), F.col("prediction")), 2),
                )
                .withColumn(
                    "abs_error",
                    F.when(
                        F.col("pm25").isNotNull(),
                        F.round(F.abs(F.col("pm25") - F.col("predicted_pm25")), 2),
                    ).otherwise(F.lit(None).cast("double")),
                )
                .withColumn(
                    "effective_pm25",
                    F.coalesce(F.col("pm25"), F.col("predicted_pm25")),
                )
                .withColumn("aqi_category", pm25_category_expr("effective_pm25"))
                .withColumn(
                    "alert_level",
                    F.when(
                        (F.col("pm25") >= CRITICAL_ALERT_PM25)
                        | (F.col("predicted_pm25") >= CRITICAL_ALERT_PM25),
                        F.lit("CRITICAL"),
                    )
                    .when(
                        (F.col("pm25") >= HIGH_ALERT_PM25)
                        | (F.col("predicted_pm25") >= HIGH_ALERT_PM25),
                        F.lit("HIGH"),
                    )
                    .when(F.col("abs_error") >= ANOMALY_ERROR_PM25, F.lit("ANOMALY"))
                    .otherwise(F.lit("NORMAL")),
                )
                .select(
                    "timestamp",
                    "station",
                    "pm25",
                    "predicted_pm25",
                    "abs_error",
                    "aqi_category",
                    "alert_level",
                    "so2",
                    "no2",
                    "co",
                    "o3",
                    "temp",
                    "wspm",
                    "wd",
                )
                .withColumn("batch_id", F.lit(int(batch_id)))
                .cache()
            )

            row_count = scored.count()
            alerts = scored.filter(F.col("alert_level") != "NORMAL").cache()
            alert_count = alerts.count()

            scored.write.mode("append").parquet(str(scored_dir))
            if alert_count > 0:
                alerts.write.mode("append").parquet(str(alerts_dir))

            stats = scored.agg(
                F.round(F.avg("pm25"), 1).alias("avg_actual"),
                F.round(F.avg("predicted_pm25"), 1).alias("avg_pred"),
                F.round(F.max("pm25"), 1).alias("max_actual"),
            ).first()

            print(
                f"[Stream Scoring Batch {batch_id}] rows={row_count} | "
                f"avg_actual={stats['avg_actual']} | avg_pred={stats['avg_pred']} | "
                f"max_actual={stats['max_actual']} | alerts={alert_count}",
                flush=True,
            )

            if alert_count > 0:
                sample_alerts = (
                    alerts.select(
                        "timestamp", "station", "pm25", "predicted_pm25", "alert_level"
                    )
                    .orderBy(F.desc("predicted_pm25"))
                    .limit(3)
                    .collect()
                )
                for a in sample_alerts:
                    print(
                        f"   ALERT [{a['alert_level']}] {a['timestamp']} {a['station']}: "
                        f"actual={a['pm25']} predicted={a['predicted_pm25']}",
                        flush=True,
                    )

            counters["scored_batches"] += 1
            alerts.unpersist()
            scored.unpersist()

        def process_window_batch(batch_df, batch_id: int) -> None:
            if batch_df.isEmpty():
                return

            rows = batch_df.collect()
            for r in rows:
                w_start = str(r["window"]["start"])
                w_end = str(r["window"]["end"])
                station = r["station"]
                window_state[(w_start, w_end, station)] = {
                    "window_start": w_start,
                    "window_end": w_end,
                    "station": station,
                    "reading_count": int(r["reading_count"]),
                    "avg_pm25": round(float(r["avg_pm25"]), 2) if r["avg_pm25"] is not None else "",
                    "max_pm25": round(float(r["max_pm25"]), 2) if r["max_pm25"] is not None else "",
                    "min_pm25": round(float(r["min_pm25"]), 2) if r["min_pm25"] is not None else "",
                }

            sorted_rows = sorted(
                window_state.values(),
                key=lambda x: (x["window_start"], x["station"]),
            )
            tmp_csv = window_csv.with_suffix(".tmp")
            with tmp_csv.open("w", newline="", encoding="utf-8") as fh:
                writer = csv.DictWriter(
                    fh,
                    fieldnames=[
                        "window_start",
                        "window_end",
                        "station",
                        "reading_count",
                        "avg_pm25",
                        "max_pm25",
                        "min_pm25",
                    ],
                )
                writer.writeheader()
                writer.writerows(sorted_rows)
            tmp_csv.replace(window_csv)

            counters["window_batches"] += 1
            print(
                f"[Stream Window Batch {batch_id}] updated={len(rows)} station-windows "
                f"(total tracked={len(window_state)})",
                flush=True,
            )

        # Query 1: ML scoring & live alerting
        q_score = (
            std_stream.writeStream.queryName("ml_scored_and_alerts")
            .trigger(processingTime=args.trigger)
            .option("checkpointLocation", str(CHECKPOINTS_DIR / "ml_scored_and_alerts"))
            .foreachBatch(process_scoring_batch)
            .start()
        )

        # Query 2: Event-time watermarked 6-hour tumbling window aggregations per station
        windowed_agg = (
            std_stream.withWatermark("timestamp", "6 hours")
            .groupBy(F.window("timestamp", "6 hours"), F.col("station"))
            .agg(
                F.count("*").alias("reading_count"),
                F.avg("pm25").alias("avg_pm25"),
                F.max("pm25").alias("max_pm25"),
                F.min("pm25").alias("min_pm25"),
            )
        )
        q_window = (
            windowed_agg.writeStream.queryName("windowed_station_agg")
            .outputMode("update")
            .trigger(processingTime=args.trigger)
            .option("checkpointLocation", str(CHECKPOINTS_DIR / "windowed_station_agg"))
            .foreachBatch(process_window_batch)
            .start()
        )

        print(
            f"Streaming active! Watching {STREAM_INPUT_DIR} "
            f"(duration={'infinite' if args.duration == 0 else f'{args.duration}s'}). "
            "Open Spark UI at http://localhost:4040 -> Structured Streaming tab."
        )

        start_ts = time.monotonic()
        try:
            while True:
                if not q_score.isActive or not q_window.isActive:
                    for q in (q_score, q_window):
                        if q.exception() is not None:
                            raise q.exception()
                    break
                if args.duration > 0 and (time.monotonic() - start_ts) >= args.duration:
                    print(f"Reached configured duration ({args.duration}s); stopping queries gracefully.")
                    break
                time.sleep(2)
        except KeyboardInterrupt:
            print("Interrupted by user; stopping streaming queries ...")
        finally:
            for q in (q_score, q_window):
                if q.isActive:
                    q.stop()
            run_seconds = time.monotonic() - start_ts

        write_stream_summary(
            spark,
            run_seconds=run_seconds,
            scored_batches=counters["scored_batches"],
            window_batches=counters["window_batches"],
        )
        print("Task 2 (Spark Structured Streaming) completed successfully.")
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Structured Streaming failed: {exc}", file=sys.stderr)
        raise
