import csv
import json
from datetime import datetime, timezone

from src.config import ANALYTICS_DIR, MODELS_DIR, REPORTS_DIR, STREAM_OUT


def main():
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    quality = json.loads((ANALYTICS_DIR / "data_quality_report.json").read_text())
    ml = json.loads((MODELS_DIR / "model_metrics.json").read_text())
    stream = json.loads((STREAM_OUT / "stream_run_summary.json").read_text())

    with (ANALYTICS_DIR / "q1_station_ranking.csv").open() as f:
        top_stations = list(csv.DictReader(f))[:5]
    with (MODELS_DIR / "feature_importances.csv").open() as f:
        top_features = list(csv.DictReader(f))[:5]

    summary = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "batch_sql": {**{k: v for k, v in quality.items() if k != "missing_values_by_column"}, "top_stations": top_stations[:3]},
        "spark_ml": {"winner": ml["winner"], "models": ml["models"], "top_features": top_features},
        "streaming": stream,
    }
    (REPORTS_DIR / "pipeline_summary.json").write_text(json.dumps(summary, indent=2))

    md = [
        "# End-to-End Pipeline Summary Report",
        "",
        f"Generated (UTC): `{summary['generated_at_utc']}`",
        "",
        "## Task 1: Batch Processing (Spark SQL)",
        f"- Raw / Clean rows: **{quality['raw_rows']:,}** / **{quality['clean_rows_total']:,}**",
        f"- Historical (`2013-2016`): **{quality['historical_rows_2013_2016']:,}** | Stream hold-out (`2017`): **{quality['stream_holdout_rows_2017']:,}**",
        f"- Flagged `PM10 < PM2.5` (kept): **{quality['flagged_pm10_lt_pm25_rows']:,}**",
        "",
        "| Station | Avg PM2.5 | Median | % Unhealthy+ |",
        "|---|---:|---:|---:|",
        *[f"| {s['station']} | {s['avg_pm25']} | {s['median_pm25']} | {s['pct_unhealthy_plus']}% |" for s in top_stations],
        "",
        "## Task 3: Machine Learning (Spark ML)",
        f"- Train `2013-2015`: **{ml['train_rows']:,}** | Test `2016`: **{ml['test_rows']:,}** | Winner: **`{ml['winner']}`**",
        "",
        "| Model | RMSE | MAE | R² | Alert F1 (≥150.5) |",
        "|---|---:|---:|---:|---:|",
        *[f"| {m['model']} | {m['rmse']} | {m['mae']} | {m['r2']} | {m['alert_f1']} |" for m in ml["models"]],
        "",
        "## Task 2: Real-Time Processing (Structured Streaming)",
        f"- Batches (scoring / window): **{stream['scored_batches_processed']}** / **{stream['window_batches_processed']}**",
        f"- Live events scored: **{stream['total_scored_events']:,}** (missing `PM2.5` imputed: **{stream['missing_actual_pm25_imputed_live']}**)",
        f"- Live MAE: **{stream['live_mae_ug_m3']}** | Alerts: **{stream['total_alerts']:,}** (`{stream['alerts_by_level']}`)",
        "",
    ]
    (REPORTS_DIR / "PIPELINE_SUMMARY.md").write_text("\n".join(md), encoding="utf-8")
    print("\n".join(md))


if __name__ == "__main__":
    main()
