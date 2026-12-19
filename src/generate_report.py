"""Generate a concise end-to-end summary report connecting Tasks 1, 2, and 3."""

from __future__ import annotations

import csv
import json
from datetime import datetime, timezone

from src.config import ANALYTICS_DIR, MODELS_DIR, REPORTS_DIR, STREAM_OUTPUT_DIR


def load_json(path):
    if not path.exists():
        raise FileNotFoundError(f"Expected pipeline artifact missing: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def load_csv_rows(path, limit=5):
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))[:limit]


def main() -> None:
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    quality = load_json(ANALYTICS_DIR / "data_quality_report.json")
    ml = load_json(MODELS_DIR / "model_metrics.json")
    stream = load_json(STREAM_OUTPUT_DIR / "stream_run_summary.json")

    top_stations = load_csv_rows(ANALYTICS_DIR / "q1_station_ranking.csv", limit=5)
    top_features = load_csv_rows(MODELS_DIR / "feature_importances.csv", limit=5)

    winner_metrics = next(m for m in ml["models"] if m["model"] == ml["winner"])

    summary = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "task1_batch_sql": {
            "raw_rows": quality["raw_rows"],
            "clean_rows_total": quality["clean_rows_total"],
            "historical_rows_2013_2016": quality["historical_rows_2013_2016"],
            "stream_holdout_rows_2017": quality["stream_holdout_rows_2017"],
            "flagged_pm10_lt_pm25_rows": quality["flagged_pm10_lt_pm25_rows"],
            "top_3_polluted_stations": top_stations[:3],
        },
        "task3_spark_ml": {
            "winner": ml["winner"],
            "train_rows": ml["train_rows"],
            "test_rows": ml["test_rows"],
            "rmse": winner_metrics["rmse"],
            "mae": winner_metrics["mae"],
            "r2": winner_metrics["r2"],
            "alert_f1": winner_metrics["alert_f1"],
            "all_models": ml["models"],
            "top_features": top_features,
        },
        "task2_structured_streaming": stream,
    }

    (REPORTS_DIR / "pipeline_summary.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )

    station_lines = [
        f"| {s['station']} | {s['avg_pm25']} | {s['median_pm25']} | {s['pct_unhealthy_plus']}% |"
        for s in top_stations
    ]
    model_lines = [
        f"| {m['model']} | {m['rmse']} | {m['mae']} | {m['r2']} | {m['alert_f1']} |"
        for m in ml["models"]
    ]

    md = "\n".join(
        [
            "# End-to-End Pipeline Summary Report",
            "",
            f"Generated (UTC): `{summary['generated_at_utc']}`",
            "",
            "## Task 1: Batch Processing (Spark SQL)",
            f"- Raw rows ingested: **{quality['raw_rows']:,}**",
            f"- Clean rows total: **{quality['clean_rows_total']:,}** (duplicates removed: {quality['duplicates_removed']}, invalid removed: {quality['invalid_rows_removed']})",
            f"- Historical split (`2013-2016`): **{quality['historical_rows_2013_2016']:,}** rows",
            f"- Unseen stream hold-out (`2017`): **{quality['stream_holdout_rows_2017']:,}** rows",
            f"- Flagged `PM10 < PM2.5` sensor anomalies (kept): **{quality['flagged_pm10_lt_pm25_rows']:,}**",
            "",
            "### Top 5 Most Polluted Stations (2013-2016)",
            "| Station | Avg PM2.5 (µg/m³) | Median PM2.5 | % Unhealthy+ (>55.4) |",
            "|---|---:|---:|---:|",
            *station_lines,
            "",
            "## Task 3: Machine Learning (Spark ML)",
            f"- Split: Train `2013-2015` (**{ml['train_rows']:,}** rows) / Test `2016` (**{ml['test_rows']:,}** rows)",
            f"- Winning model: **`{ml['winner']}`** (saved to `data/models/best_pm25_model/`)",
            "",
            "| Model | RMSE (µg/m³) | MAE (µg/m³) | R² | Severe-Alert F1 (≥150.5) |",
            "|---|---:|---:|---:|---:|",
            *model_lines,
            "",
            "## Task 2: Real-Time Processing (Spark Structured Streaming)",
            f"- Scored batches processed: **{stream['scored_batches_processed']}**",
            f"- Windowed batches processed: **{stream['window_batches_processed']}**",
            f"- Total live events scored: **{stream['total_scored_events']:,}**",
            f"- Missing actual PM2.5 imputed live by ML: **{stream['missing_actual_pm25_imputed_live']:,}**",
            f"- Live MAE (µg/m³): **{stream['live_mae_ug_m3']}**",
            f"- Total alerts emitted: **{stream['total_alerts']:,}** (`{stream['alerts_by_level']}`)",
            "",
        ]
    )
    (REPORTS_DIR / "PIPELINE_SUMMARY.md").write_text(md, encoding="utf-8")

    print(md)
    print(f"Saved report -> {REPORTS_DIR / 'PIPELINE_SUMMARY.md'}")


if __name__ == "__main__":
    main()
