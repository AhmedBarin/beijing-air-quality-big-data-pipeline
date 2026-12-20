import csv
import json

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import Imputer, OneHotEncoder, SQLTransformer, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression
from pyspark.sql import functions as F

from src.config import (
    CAT_COLS, HIGH_PM25, HIST_PATH, MODEL_PATH, MODELS_DIR,
    NUM_COLS, TEST_YEAR, TRAIN_END_YEAR, get_spark,
)


def make_prep_stages():
    # Fill blank categories and cast integer columns to DOUBLE (required by Imputer)
    cats = [f"COALESCE(NULLIF(TRIM({c}), ''), 'UNKNOWN') AS {c}_c" for c in CAT_COLS]
    nums = [f"CAST({c} AS DOUBLE) AS {c}_d" for c in NUM_COLS]
    sql = f"SELECT *, {', '.join(cats + nums)} FROM __THIS__"

    return [
        SQLTransformer(statement=sql),
        Imputer(strategy="median", inputCols=[f"{c}_d" for c in NUM_COLS], outputCols=[f"{c}_imp" for c in NUM_COLS]),
        StringIndexer(inputCols=[f"{c}_c" for c in CAT_COLS], outputCols=[f"{c}_idx" for c in CAT_COLS], handleInvalid="keep"),
        OneHotEncoder(inputCols=[f"{c}_idx" for c in CAT_COLS], outputCols=[f"{c}_ohe" for c in CAT_COLS], handleInvalid="keep"),
        VectorAssembler(inputCols=[f"{c}_imp" for c in NUM_COLS] + [f"{c}_ohe" for c in CAT_COLS], outputCol="features", handleInvalid="keep"),
    ]


def score_model(preds, name):
    df = preds.withColumn("pred", F.greatest(F.lit(0.0), F.col("prediction"))).cache()
    rmse = RegressionEvaluator(labelCol="pm25", predictionCol="pred", metricName="rmse").evaluate(df)
    mae = RegressionEvaluator(labelCol="pm25", predictionCol="pred", metricName="mae").evaluate(df)
    r2 = RegressionEvaluator(labelCol="pm25", predictionCol="pred", metricName="r2").evaluate(df)

    c = df.select(
        F.sum(((F.col("pm25") >= HIGH_PM25) & (F.col("pred") >= HIGH_PM25)).cast("int")).alias("tp"),
        F.sum(((F.col("pm25") < HIGH_PM25) & (F.col("pred") >= HIGH_PM25)).cast("int")).alias("fp"),
        F.sum(((F.col("pm25") >= HIGH_PM25) & (F.col("pred") < HIGH_PM25)).cast("int")).alias("fn"),
        F.sum(((F.col("pm25") < HIGH_PM25) & (F.col("pred") < HIGH_PM25)).cast("int")).alias("tn"),
    ).first().asDict()
    tp, fp, fn, tn = (int(c[k] or 0) for k in ("tp", "fp", "fn", "tn"))
    prec = tp / (tp + fp) if tp + fp else 0.0
    rec = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
    df.unpersist()

    return {
        "model": name,
        "rmse": round(rmse, 3),
        "mae": round(mae, 3),
        "r2": round(r2, 4),
        "high_alert_threshold_pm25": HIGH_PM25,
        "alert_precision": round(prec, 4),
        "alert_recall": round(rec, 4),
        "alert_f1": round(f1, 4),
        "confusion_matrix": {"tp": tp, "fp": fp, "fn": fn, "tn": tn},
    }


def save_importances(model, preds, path):
    est = model.stages[-1]
    if hasattr(est, "featureImportances"):
        vals, col = est.featureImportances.toArray().tolist(), "importance"
    elif hasattr(est, "coefficients"):
        vals, col = [abs(float(v)) for v in est.coefficients.toArray().tolist()], "abs_coefficient"
    else:
        return

    attrs = preds.schema["features"].metadata.get("ml_attr", {}).get("attrs", {})
    names = {int(a["idx"]): a["name"] for group in attrs.values() for a in group}
    rows = sorted([{"feature": names.get(i, f"f_{i}"), col: round(float(v), 6)} for i, v in enumerate(vals)], key=lambda r: r[col], reverse=True)

    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["feature", col])
        w.writeheader()
        w.writerows(rows[:20])


def main():
    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    spark = get_spark("BeijingAirQuality-SparkML-Training")
    try:
        df = spark.read.parquet(str(HIST_PATH)).filter(F.col("pm25").isNotNull())
        train = df.filter(F.col("year") <= TRAIN_END_YEAR).cache()
        test = df.filter(F.col("year") == TEST_YEAR).cache()
        n_train, n_test = train.count(), test.count()
        print(f"Train (2013-{TRAIN_END_YEAR}): {n_train:,} | Test ({TEST_YEAR}): {n_test:,}")

        # Exclude pm10 so the model estimates pm25 from weather, time, and other gases
        candidates = [
            ("LinearRegression", LinearRegression(featuresCol="features", labelCol="pm25", maxIter=50, regParam=0.5)),
            ("GBTRegressor", GBTRegressor(featuresCol="features", labelCol="pm25", maxIter=40, maxDepth=6, stepSize=0.1, seed=42)),
        ]

        results, models, preds_map = [], {}, {}
        for name, est in candidates:
            print(f"Training {name} ...")
            model = Pipeline(stages=make_prep_stages() + [est]).fit(train)
            preds = model.transform(test)
            metrics = score_model(preds, name)
            print(f"{name}: {metrics}")
            results.append(metrics)
            models[name], preds_map[name] = model, preds

        results.sort(key=lambda r: r["rmse"])
        winner = results[0]["model"]
        print(f"Winner: {winner} (RMSE={results[0]['rmse']}, R2={results[0]['r2']})")

        models[winner].write().overwrite().save(str(MODEL_PATH))
        save_importances(models[winner], preds_map[winner], MODELS_DIR / "feature_importances.csv")

        (
            preds_map[winner]
            .select(
                F.col("timestamp").cast("string").alias("timestamp"),
                "station",
                F.round("pm25", 2).alias("actual_pm25"),
                F.round(F.greatest(F.lit(0.0), F.col("prediction")), 2).alias("predicted_pm25"),
                F.round(F.col("pm25") - F.greatest(F.lit(0.0), F.col("prediction")), 2).alias("error"),
                "aqi_category",
            )
            .orderBy("timestamp", "station")
            .limit(200)
            .toPandas()
            .to_csv(MODELS_DIR / "test_predictions_sample.csv", index=False)
        )

        summary = {
            "target": "pm25",
            "excluded_features": ["pm10", "row_no"],
            "categorical_features": CAT_COLS,
            "numeric_features": NUM_COLS,
            "train_period": f"2013-{TRAIN_END_YEAR}",
            "test_period": str(TEST_YEAR),
            "train_rows": n_train,
            "test_rows": n_test,
            "winner": winner,
            "models": results,
            "saved_model_path": str(MODEL_PATH),
        }
        (MODELS_DIR / "model_metrics.json").write_text(json.dumps(summary, indent=2))
        train.unpersist()
        test.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
