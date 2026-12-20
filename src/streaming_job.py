import argparse
import csv
import json
import shutil
import time

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from src.config import (
    ANOMALY_ERR, CHECKPOINTS, CRITICAL_PM25, HIGH_PM25,
    MODEL_PATH, RAW_SCHEMA, STREAM_IN, STREAM_OUT,
    aqi_category, get_spark, standardize,
)


def save_summary(spark, seconds, scored_batches, window_batches):
    scored_dir = STREAM_OUT / "scored_events"
    alerts_dir = STREAM_OUT / "alerts"
    summary = {
        "duration_seconds": round(seconds, 1),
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

    if scored_dir.exists() and any(scored_dir.rglob("*.parquet")):
        df = spark.read.parquet(str(scored_dir))
        s = df.agg(
            F.count("*").alias("n"),
            F.sum(F.col("pm25").isNull().cast("int")).alias("imputed"),
            F.avg("pm25").alias("avg_a"),
            F.avg("predicted_pm25").alias("avg_p"),
            F.avg("abs_error").alias("mae"),
        ).first()
        summary.update({
            "total_scored_events": int(s["n"] or 0),
            "missing_actual_pm25_imputed_live": int(s["imputed"] or 0),
            "avg_actual_pm25": round(float(s["avg_a"]), 2) if s["avg_a"] is not None else None,
            "avg_predicted_pm25": round(float(s["avg_p"]), 2) if s["avg_p"] is not None else None,
            "live_mae_ug_m3": round(float(s["mae"]), 2) if s["mae"] is not None else None,
        })
        (
            df.groupBy("station")
            .agg(
                F.count("*").alias("events"),
                F.round(F.avg("pm25"), 2).alias("avg_actual_pm25"),
                F.round(F.avg("predicted_pm25"), 2).alias("avg_predicted_pm25"),
                F.round(F.max("pm25"), 2).alias("max_actual_pm25"),
                F.sum((F.col("alert_level") != "NORMAL").cast("int")).alias("alert_count"),
            )
            .orderBy(F.desc("avg_predicted_pm25"))
            .toPandas()
            .to_csv(STREAM_OUT / "station_live_summary.csv", index=False)
        )

    if alerts_dir.exists() and any(alerts_dir.rglob("*.parquet")):
        adf = spark.read.parquet(str(alerts_dir))
        summary["total_alerts"] = adf.count()
        summary["alerts_by_level"] = {r["alert_level"]: int(r["count"]) for r in adf.groupBy("alert_level").count().collect()}
        (
            adf.orderBy(F.desc("timestamp"), F.desc("predicted_pm25"))
            .limit(100)
            .withColumn("timestamp", F.col("timestamp").cast("string"))
            .toPandas()
            .to_csv(STREAM_OUT / "recent_alerts.csv", index=False)
        )

    (STREAM_OUT / "stream_run_summary.json").write_text(json.dumps(summary, indent=2))
    print("\n=== STREAM SUMMARY ===")
    print(json.dumps(summary, indent=2))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--duration", type=int, default=75, help="Seconds to run (0 = infinite)")
    p.add_argument("--trigger", default="2 seconds")
    p.add_argument("--max-files-per-trigger", type=int, default=2)
    p.add_argument("--reset", action="store_true")
    args = p.parse_args()

    if args.reset:
        for d in (STREAM_OUT, CHECKPOINTS):
            if d.exists():
                shutil.rmtree(d)
    STREAM_IN.mkdir(parents=True, exist_ok=True)
    STREAM_OUT.mkdir(parents=True, exist_ok=True)
    CHECKPOINTS.mkdir(parents=True, exist_ok=True)

    scored_dir = STREAM_OUT / "scored_events"
    alerts_dir = STREAM_OUT / "alerts"
    win_csv = STREAM_OUT / "windowed_station_stats.csv"

    spark = get_spark("BeijingAirQuality-StructuredStreaming")
    try:
        model = PipelineModel.load(str(MODEL_PATH))
        raw = (
            spark.readStream.option("header", True)
            .option("nullValue", "NA")
            .option("maxFilesPerTrigger", args.max_files_per_trigger)
            .schema(RAW_SCHEMA)
            .csv(str(STREAM_IN))
        )
        stream = standardize(raw)

        counts = {"scored": 0, "window": 0}
        windows = {}

        def score_batch(batch_df, batch_id):
            if batch_df.isEmpty():
                return
            scored = (
                model.transform(batch_df)
                .withColumn("predicted_pm25", F.round(F.greatest(F.lit(0.0), F.col("prediction")), 2))
                .withColumn("abs_error", F.round(F.abs(F.col("pm25") - F.col("predicted_pm25")), 2))
                .withColumn("effective_pm25", F.coalesce("pm25", "predicted_pm25"))
                .withColumn("aqi_category", aqi_category("effective_pm25"))
                .withColumn(
                    "alert_level",
                    F.when((F.col("pm25") >= CRITICAL_PM25) | (F.col("predicted_pm25") >= CRITICAL_PM25), "CRITICAL")
                    .when((F.col("pm25") >= HIGH_PM25) | (F.col("predicted_pm25") >= HIGH_PM25), "HIGH")
                    .when(F.col("abs_error") >= ANOMALY_ERR, "ANOMALY")
                    .otherwise("NORMAL"),
                )
                .select(
                    "timestamp", "station", "pm25", "predicted_pm25", "abs_error",
                    "aqi_category", "alert_level", "so2", "no2", "co", "o3", "temp", "wspm", "wd",
                )
                .withColumn("batch_id", F.lit(int(batch_id)))
                .cache()
            )
            alerts = scored.filter(F.col("alert_level") != "NORMAL").cache()
            n_rows, n_alerts = scored.count(), alerts.count()

            scored.write.mode("append").parquet(str(scored_dir))
            if n_alerts:
                alerts.write.mode("append").parquet(str(alerts_dir))

            print(f"[Scoring Batch {batch_id}] rows={n_rows} | alerts={n_alerts}", flush=True)
            for a in alerts.orderBy(F.desc("predicted_pm25")).limit(3).collect():
                print(f"   ALERT [{a['alert_level']}] {a['timestamp']} {a['station']} actual={a['pm25']} pred={a['predicted_pm25']}", flush=True)

            counts["scored"] += 1
            alerts.unpersist()
            scored.unpersist()

        def window_batch(batch_df, batch_id):
            if batch_df.isEmpty():
                return
            rows = batch_df.collect()
            for r in rows:
                ws, we = str(r["window"]["start"]), str(r["window"]["end"])
                windows[(ws, we, r["station"])] = {
                    "window_start": ws, "window_end": we, "station": r["station"],
                    "reading_count": int(r["reading_count"]),
                    "avg_pm25": round(float(r["avg_pm25"]), 2) if r["avg_pm25"] is not None else "",
                    "max_pm25": round(float(r["max_pm25"]), 2) if r["max_pm25"] is not None else "",
                    "min_pm25": round(float(r["min_pm25"]), 2) if r["min_pm25"] is not None else "",
                }
            tmp = win_csv.with_suffix(".tmp")
            with tmp.open("w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=["window_start", "window_end", "station", "reading_count", "avg_pm25", "max_pm25", "min_pm25"])
                w.writeheader()
                w.writerows(sorted(windows.values(), key=lambda x: (x["window_start"], x["station"])))
            tmp.replace(win_csv)
            counts["window"] += 1
            print(f"[Window Batch {batch_id}] updated={len(rows)} windows", flush=True)

        # Query 1: ML scoring & live alerts
        q1 = (
            stream.writeStream.queryName("ml_scored_and_alerts")
            .trigger(processingTime=args.trigger)
            .option("checkpointLocation", str(CHECKPOINTS / "ml_scored_and_alerts"))
            .foreachBatch(score_batch)
            .start()
        )
        # Query 2: Watermarked 6-hour tumbling windows per station
        q2 = (
            stream.withWatermark("timestamp", "6 hours")
            .groupBy(F.window("timestamp", "6 hours"), "station")
            .agg(
                F.count("*").alias("reading_count"),
                F.avg("pm25").alias("avg_pm25"),
                F.max("pm25").alias("max_pm25"),
                F.min("pm25").alias("min_pm25"),
            )
            .writeStream.queryName("windowed_station_agg")
            .outputMode("update")
            .trigger(processingTime=args.trigger)
            .option("checkpointLocation", str(CHECKPOINTS / "windowed_station_agg"))
            .foreachBatch(window_batch)
            .start()
        )

        print(f"Streaming active on {STREAM_IN} (Spark UI: http://localhost:4040)")
        start = time.monotonic()
        try:
            while q1.isActive and q2.isActive:
                if args.duration > 0 and time.monotonic() - start >= args.duration:
                    break
                time.sleep(2)
            for q in (q1, q2):
                if q.exception():
                    raise q.exception()
        except KeyboardInterrupt:
            pass
        finally:
            for q in (q1, q2):
                if q.isActive:
                    q.stop()

        save_summary(spark, time.monotonic() - start, counts["scored"], counts["window"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
