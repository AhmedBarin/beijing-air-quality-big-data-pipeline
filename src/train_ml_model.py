"""Task 3: Machine Learning with Spark ML.

Reads the cleaned historical Parquet produced by Task 1 (2013-2016), performs a
strict chronological split (train: 2013-2015, test: 2016), builds self-contained
Spark ML Pipelines (SQLTransformer -> Imputer -> StringIndexer -> OneHotEncoder ->
VectorAssembler -> Regressor), compares LinearRegression vs GBTRegressor, evaluates
both with RMSE/MAE/R^2 plus severe-smog alert Precision/Recall/F1, and saves the
winning PipelineModel to data/models/best_pm25_model/ for live streaming inference.
"""

from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import (
    Imputer,
    OneHotEncoder,
    SQLTransformer,
    StringIndexer,
    VectorAssembler,
)
from pyspark.ml.regression import GBTRegressor, LinearRegression
from pyspark.sql import functions as F

from src.config import (
    BEST_MODEL_PATH,
    HIGH_ALERT_PM25,
    HISTORICAL_CLEAN_PATH,
    ML_CATEGORICAL_COLS,
    ML_NUMERIC_COLS,
    ML_TARGET_COL,
    MODELS_DIR,
    TEST_YEAR,
    TRAIN_END_YEAR,
    build_spark_session,
)


def build_feature_stages():
    """Return reusable preprocessing stages embedded inside each saved Pipeline."""
    cat_selects = [
        f"COALESCE(NULLIF(TRIM({c}), ''), 'UNKNOWN') AS {c}_clean"
        for c in ML_CATEGORICAL_COLS
    ]
    num_selects = [f"CAST({c} AS DOUBLE) AS {c}_d" for c in ML_NUMERIC_COLS]
    sql_stmt = f"SELECT *, {', '.join(cat_selects + num_selects)} FROM __THIS__"

    sql_prep = SQLTransformer(statement=sql_stmt)

    num_raw_cols = [f"{c}_d" for c in ML_NUMERIC_COLS]
    num_imp_cols = [f"{c}_imp" for c in ML_NUMERIC_COLS]
    imputer = Imputer(
        strategy="median",
        inputCols=num_raw_cols,
        outputCols=num_imp_cols,
    )

    cat_clean_cols = [f"{c}_clean" for c in ML_CATEGORICAL_COLS]
    cat_idx_cols = [f"{c}_idx" for c in ML_CATEGORICAL_COLS]
    cat_ohe_cols = [f"{c}_ohe" for c in ML_CATEGORICAL_COLS]
    indexer = StringIndexer(
        inputCols=cat_clean_cols,
        outputCols=cat_idx_cols,
        handleInvalid="keep",
    )
    encoder = OneHotEncoder(
        inputCols=cat_idx_cols,
        outputCols=cat_ohe_cols,
        handleInvalid="keep",
    )

    assembler = VectorAssembler(
        inputCols=num_imp_cols + cat_ohe_cols,
        outputCol="features",
        handleInvalid="keep",
    )

    return [sql_prep, imputer, indexer, encoder, assembler]


def evaluate_predictions(preds_df, model_name: str) -> dict:
    """Compute regression metrics and severe-smog (>=150.5 ug/m3) alert metrics."""
    clipped = preds_df.withColumn(
        "pred_clipped", F.greatest(F.lit(0.0), F.col("prediction"))
    ).cache()

    rmse = RegressionEvaluator(
        labelCol=ML_TARGET_COL, predictionCol="pred_clipped", metricName="rmse"
    ).evaluate(clipped)
    mae = RegressionEvaluator(
        labelCol=ML_TARGET_COL, predictionCol="pred_clipped", metricName="mae"
    ).evaluate(clipped)
    r2 = RegressionEvaluator(
        labelCol=ML_TARGET_COL, predictionCol="pred_clipped", metricName="r2"
    ).evaluate(clipped)

    counts = (
        clipped.select(
            F.sum(
                F.when(
                    (F.col(ML_TARGET_COL) >= HIGH_ALERT_PM25)
                    & (F.col("pred_clipped") >= HIGH_ALERT_PM25),
                    1,
                ).otherwise(0)
            ).alias("tp"),
            F.sum(
                F.when(
                    (F.col(ML_TARGET_COL) < HIGH_ALERT_PM25)
                    & (F.col("pred_clipped") >= HIGH_ALERT_PM25),
                    1,
                ).otherwise(0)
            ).alias("fp"),
            F.sum(
                F.when(
                    (F.col(ML_TARGET_COL) >= HIGH_ALERT_PM25)
                    & (F.col("pred_clipped") < HIGH_ALERT_PM25),
                    1,
                ).otherwise(0)
            ).alias("fn"),
            F.sum(
                F.when(
                    (F.col(ML_TARGET_COL) < HIGH_ALERT_PM25)
                    & (F.col("pred_clipped") < HIGH_ALERT_PM25),
                    1,
                ).otherwise(0)
            ).alias("tn"),
        )
        .first()
        .asDict()
    )

    tp, fp, fn, tn = (int(counts[k] or 0) for k in ("tp", "fp", "fn", "tn"))
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (
        2 * precision * recall / (precision + recall)
        if (precision + recall) > 0
        else 0.0
    )

    clipped.unpersist()
    return {
        "model": model_name,
        "rmse": round(rmse, 3),
        "mae": round(mae, 3),
        "r2": round(r2, 4),
        "high_alert_threshold_pm25": HIGH_ALERT_PM25,
        "alert_precision": round(precision, 4),
        "alert_recall": round(recall, 4),
        "alert_f1": round(f1, 4),
        "confusion_matrix": {"tp": tp, "fp": fp, "fn": fn, "tn": tn},
    }


def extract_feature_importances(model, sample_preds, out_path: Path) -> None:
    """Save top feature importances (or |coefficients| for LinearRegression)."""
    estimator_stage = model.stages[-1]
    if hasattr(estimator_stage, "featureImportances"):
        values = estimator_stage.featureImportances.toArray().tolist()
        score_col = "importance"
    elif hasattr(estimator_stage, "coefficients"):
        values = [abs(float(v)) for v in estimator_stage.coefficients.toArray().tolist()]
        score_col = "abs_coefficient"
    else:
        return

    attrs_meta = sample_preds.schema["features"].metadata.get("ml_attr", {}).get("attrs", {})
    idx_to_name: dict[int, str] = {}
    for attr_list in attrs_meta.values():
        for attr in attr_list:
            idx_to_name[int(attr["idx"])] = attr["name"]

    rows = [
        {"feature": idx_to_name.get(i, f"feature_{i}"), score_col: round(float(v), 6)}
        for i, v in enumerate(values)
    ]
    rows.sort(key=lambda r: r[score_col], reverse=True)

    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=["feature", score_col])
        writer.writeheader()
        writer.writerows(rows[:20])


def main() -> None:
    if not HISTORICAL_CLEAN_PATH.exists():
        raise FileNotFoundError(
            f"Historical Parquet not found at {HISTORICAL_CLEAN_PATH}. "
            "Run Task 1 (batch_etl_sql.py) first."
        )

    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    spark = build_spark_session("BeijingAirQuality-SparkML-Training")
    try:
        df = spark.read.parquet(str(HISTORICAL_CLEAN_PATH)).filter(
            F.col(ML_TARGET_COL).isNotNull()
        )

        # Strict time-based split: train on 2013-2015, test on full unseen year 2016
        train_df = df.filter(F.col("year") <= TRAIN_END_YEAR).cache()
        test_df = df.filter(F.col("year") == TEST_YEAR).cache()

        train_count = train_df.count()
        test_count = test_df.count()
        print(
            f"Training rows (2013-{TRAIN_END_YEAR}): {train_count:,} | "
            f"Test rows ({TEST_YEAR}): {test_count:,}"
        )

        candidates = [
            (
                "LinearRegression",
                LinearRegression(
                    featuresCol="features",
                    labelCol=ML_TARGET_COL,
                    maxIter=50,
                    regParam=0.5,
                    elasticNetParam=0.0,
                    standardization=True,
                ),
            ),
            (
                "GBTRegressor",
                GBTRegressor(
                    featuresCol="features",
                    labelCol=ML_TARGET_COL,
                    maxIter=40,
                    maxDepth=6,
                    stepSize=0.1,
                    seed=42,
                ),
            ),
        ]

        results = []
        fitted_models = {}
        predictions_by_name = {}

        for name, estimator in candidates:
            print(f"\nTraining {name} Pipeline ...")
            pipeline = Pipeline(stages=build_feature_stages() + [estimator])
            model = pipeline.fit(train_df)
            preds = model.transform(test_df)
            metrics = evaluate_predictions(preds, name)
            print(f"{name} metrics: {json.dumps(metrics)}")
            results.append(metrics)
            fitted_models[name] = model
            predictions_by_name[name] = preds

        # Select winning model by lowest RMSE on 2016 test year
        results.sort(key=lambda r: r["rmse"])
        winner_metrics = results[0]
        winner_name = winner_metrics["model"]
        winner_model = fitted_models[winner_name]
        winner_preds = predictions_by_name[winner_name]

        print(f"\nWinning model: {winner_name} (RMSE={winner_metrics['rmse']}, R2={winner_metrics['r2']})")
        print(f"Saving PipelineModel -> {BEST_MODEL_PATH}")
        winner_model.write().overwrite().save(str(BEST_MODEL_PATH))

        extract_feature_importances(
            winner_model, winner_preds, MODELS_DIR / "feature_importances.csv"
        )

        # Save a small readable sample of 2016 predictions vs actuals
        sample_df = (
            winner_preds.select(
                F.col("timestamp").cast("string").alias("timestamp"),
                "station",
                F.round(F.col(ML_TARGET_COL), 2).alias("actual_pm25"),
                F.round(F.greatest(F.lit(0.0), F.col("prediction")), 2).alias(
                    "predicted_pm25"
                ),
                F.round(
                    F.col(ML_TARGET_COL) - F.greatest(F.lit(0.0), F.col("prediction")),
                    2,
                ).alias("error"),
                "aqi_category",
            )
            .orderBy("timestamp", "station")
            .limit(200)
        )
        sample_df.toPandas().to_csv(
            MODELS_DIR / "test_predictions_sample.csv", index=False
        )

        summary = {
            "target": ML_TARGET_COL,
            "excluded_features": ["pm10", "row_no"],
            "categorical_features": ML_CATEGORICAL_COLS,
            "numeric_features": ML_NUMERIC_COLS,
            "train_period": f"2013-{TRAIN_END_YEAR}",
            "test_period": str(TEST_YEAR),
            "train_rows": int(train_count),
            "test_rows": int(test_count),
            "winner": winner_name,
            "models": results,
            "saved_model_path": str(BEST_MODEL_PATH),
        }
        (MODELS_DIR / "model_metrics.json").write_text(
            json.dumps(summary, indent=2), encoding="utf-8"
        )

        train_df.unpersist()
        test_df.unpersist()
        print("Task 3 (Spark ML training, evaluation & model save) completed successfully.")
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Spark ML training failed: {exc}", file=sys.stderr)
        raise
