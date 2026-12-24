"""
BƯỚC 5 – Huấn luyện mô hình dự đoán giá xe bằng Spark MLlib (chạy phân tán trên YARN).

Pipeline: StringIndexer -> OneHotEncoder -> VectorAssembler -> Regressor
Nhãn: log(1 + price), vì phân phối giá lệch phải; khi đánh giá thì đổi lại về USD.
So sánh 3 mô hình: Linear Regression, Random Forest, Gradient-Boosted Trees.

Đầu ra trên HDFS (/carsales/models):
  best_model/          PipelineModel tốt nhất (web dùng để dự đoán)
  metrics/             RMSE, MAE, MAPE, R² của từng mô hình
  feature_importance/  mức độ quan trọng của từng thuộc tính
  predictions_sample/  mẫu giá thật và giá dự đoán (để vẽ biểu đồ)
  options/, model_options/  danh sách giá trị hợp lệ cho form trên web

Chạy: spark-submit spark/train_model.py [--models lr,rf,gbt] [--sample 1.0] [--top-models 400]
"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (PATHS, CATEGORICAL_FEATURES, NUMERIC_FEATURES,  # noqa: E402
                    add_model_features, get_spark)

from pyspark.ml import Pipeline, PipelineModel  # noqa: E402
from pyspark.ml.evaluation import RegressionEvaluator  # noqa: E402
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler  # noqa: E402
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

MODEL_NAMES = {"lr": "Linear Regression", "rf": "Random Forest", "gbt": "Gradient-Boosted Trees"}


def build_regressor(key):
    common = dict(featuresCol="features", labelCol="label", predictionCol="log_pred")
    if key == "lr":
        return LinearRegression(maxIter=100, regParam=0.01, elasticNetParam=0.0, **common)
    if key == "rf":
        return RandomForestRegressor(numTrees=40, maxDepth=10, subsamplingRate=0.8,
                                     featureSubsetStrategy="onethird", seed=42, **common)
    if key == "gbt":
        return GBTRegressor(maxIter=50, maxDepth=6, stepSize=0.1, subsamplingRate=0.8, seed=42, **common)
    raise ValueError(f"Mô hình không hợp lệ: {key}")


def evaluate(pred_df):
    pred_df = pred_df.withColumn("pred_price", F.expm1("log_pred"))
    ev = RegressionEvaluator(labelCol="price", predictionCol="pred_price")
    mape = pred_df.select(F.avg(F.abs(F.col("pred_price") - F.col("price")) / F.col("price"))).first()[0]
    return {
        "rmse": ev.evaluate(pred_df, {ev.metricName: "rmse"}),
        "mae": ev.evaluate(pred_df, {ev.metricName: "mae"}),
        "r2": ev.evaluate(pred_df, {ev.metricName: "r2"}),
        "mape": float(mape),
    }, pred_df


def feature_names(df):
    """Tên từng chiều của vector đặc trưng, lấy từ metadata mà VectorAssembler gắn vào."""
    size = df.select("features").first()[0].size
    names = [f"f{i}" for i in range(size)]
    try:
        for group in df.schema["features"].metadata["ml_attr"]["attrs"].values():
            for a in group:
                names[a["idx"]] = a["name"]
    except (KeyError, IndexError):
        print("Cảnh báo: không đọc được metadata tên đặc trưng")
    return names


def grouped_importance(importances, names):
    """Cộng dồn importance của các cột one-hot về thuộc tính gốc (manufacturer, year, ...)."""
    totals = {}
    for idx, name in enumerate(names):
        base = next((c for c in CATEGORICAL_FEATURES if name.startswith(c + "_vec")), name)
        totals[base] = totals.get(base, 0.0) + float(importances[idx])
    return sorted(totals.items(), key=lambda kv: -kv[1])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--models", default="lr,rf,gbt")
    parser.add_argument("--sample", type=float, default=1.0, help="tỉ lệ lấy mẫu để chạy thử nhanh")
    parser.add_argument("--top-models", type=int, default=400, help="số dòng xe phổ biến giữ lại")
    args = parser.parse_args()
    model_keys = [m.strip() for m in args.models.split(",") if m.strip()]

    spark = get_spark("CarSales-TrainModel")
    data = spark.read.parquet(PATHS["clean_parquet"])
    if args.sample < 1.0:
        data = data.sample(fraction=args.sample, seed=42)

    # Giữ các dòng xe phổ biến, phần còn lại gom vào 'other' để giảm số chiều one-hot
    top = (data.filter(F.col("model") != "unknown").groupBy("manufacturer", "model").count()
               .orderBy(F.desc("count")).limit(args.top_models).collect())
    top_keys = {f"{r['manufacturer']}|{r['model']}" for r in top}

    data = (add_model_features(data, top_keys)
            .withColumn("label", F.log1p("price"))
            .select("price", "label", *CATEGORICAL_FEATURES, *NUMERIC_FEATURES))

    train, test = data.randomSplit([0.8, 0.2], seed=42)
    train = train.repartition(8).cache()
    test = test.cache()
    print(f"Train: {train.count():,} dòng | Test: {test.count():,} dòng")

    # Tiền xử lý: fit 1 lần, dùng chung cho mọi mô hình
    idx_cols = [f"{c}_idx" for c in CATEGORICAL_FEATURES]
    vec_cols = [f"{c}_vec" for c in CATEGORICAL_FEATURES]
    prep = Pipeline(stages=[
        StringIndexer(inputCols=CATEGORICAL_FEATURES, outputCols=idx_cols, handleInvalid="keep"),
        OneHotEncoder(inputCols=idx_cols, outputCols=vec_cols, handleInvalid="keep"),
        VectorAssembler(inputCols=vec_cols + NUMERIC_FEATURES, outputCol="features"),
    ]).fit(train)
    train_f = prep.transform(train).select("price", "label", "features").cache()
    test_f = prep.transform(test).select("price", "label", "features", "manufacturer", "year", "odometer").cache()
    names = feature_names(train_f)
    print(f"Số chiều vector đặc trưng: {len(names)}")

    results, fitted = [], {}
    for key in model_keys:
        print(f"\n>>> Huấn luyện {MODEL_NAMES[key]} ...")
        t0 = time.time()
        model = build_regressor(key).fit(train_f)
        secs = time.time() - t0
        metrics, _ = evaluate(model.transform(test_f))
        metrics.update(model=MODEL_NAMES[key], key=key, train_seconds=round(secs, 1))
        print(json.dumps(metrics, indent=2, ensure_ascii=False))
        results.append(metrics)
        fitted[key] = model

    best = max(results, key=lambda m: m["r2"])
    print(f"\n*** Mô hình tốt nhất: {best['model']} (R² = {best['r2']:.4f}) ***")
    for m in results:
        m["is_best"] = m["key"] == best["key"]

    out = PATHS["models"]
    best_pipeline = PipelineModel(stages=prep.stages + [fitted[best["key"]]])
    best_pipeline.write().overwrite().save(f"{out}/best_model")

    spark.createDataFrame(results).coalesce(1).write.mode("overwrite").parquet(f"{out}/metrics")

    # Feature importance: lấy từ mô hình cây tốt nhất
    trees = [m for m in results if m["key"] in ("rf", "gbt")]
    if trees:
        tree_key = max(trees, key=lambda m: m["r2"])["key"]
        imp = grouped_importance(fitted[tree_key].featureImportances.toArray(), names)
        (spark.createDataFrame([(k, v, MODEL_NAMES[tree_key]) for k, v in imp], ["feature", "importance", "model"])
              .coalesce(1).write.mode("overwrite").parquet(f"{out}/feature_importance"))

    # Mẫu dự đoán để vẽ biểu đồ "giá thật vs giá dự đoán"
    _, pred = evaluate(fitted[best["key"]].transform(test_f))
    (pred.select("price", F.round("pred_price", 0).alias("pred_price"), "manufacturer", "year", "odometer")
         .sample(fraction=min(1.0, 3000 / max(1, test_f.count())), seed=1)
         .coalesce(1).write.mode("overwrite").parquet(f"{out}/predictions_sample"))

    # Danh sách giá trị cho form dự đoán trên web
    option_cols = [c for c in CATEGORICAL_FEATURES if c != "model_top"]
    opts = None
    for c in option_cols:
        part = data.groupBy(F.col(c).alias("value")).count().withColumn("column", F.lit(c))
        opts = part if opts is None else opts.unionByName(part)
    (opts.withColumnRenamed("count", "listings").coalesce(1)
         .write.mode("overwrite").parquet(f"{out}/options"))
    (data.filter(F.col("model_top") != "other").groupBy("manufacturer", F.col("model_top").alias("model"))
         .count().withColumnRenamed("count", "listings").coalesce(1)
         .write.mode("overwrite").parquet(f"{out}/model_options"))

    print("\nĐã lưu mô hình và kết quả vào", out)
    spark.stop()


if __name__ == "__main__":
    main()
