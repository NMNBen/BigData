"""
THÍ NGHIỆM – Đánh giá độ ổn định của mô hình khi chia train/test theo nhiều seed khác nhau.

Mỗi seed: chia lại 80/20 -> fit tiền xử lý -> huấn luyện LR / RF / GBT -> đo R², RMSE, MAE (USD)
và R² trên thang log (nhãn mô hình thực sự học). Kết quả cho biết R² dao động bao nhiêu
chỉ vì cách chia dữ liệu, để biết một thay đổi R² nhỏ có ý nghĩa hay chỉ là nhiễu.

KHÔNG ghi đè mô hình đang dùng trên web; chỉ ghi bảng kết quả vào /carsales/experiments/seed_eval.

Chạy: spark-submit spark/evaluate_seeds.py [--seeds 1,7,42,123,2024] [--models lr,rf,gbt]
"""
import argparse
import os
import statistics
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import CATEGORICAL_FEATURES, NUMERIC_FEATURES, PATHS, add_model_features, get_spark  # noqa: E402
from train_model import MODEL_NAMES, build_regressor, evaluate  # noqa: E402

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.evaluation import RegressionEvaluator  # noqa: E402
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

OUT = PATHS["models"].rsplit("/", 1)[0] + "/experiments/seed_eval"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seeds", default="1,7,42,123,2024")
    parser.add_argument("--models", default="lr,rf,gbt")
    parser.add_argument("--top-models", type=int, default=400)
    args = parser.parse_args()
    seeds = [int(s) for s in args.seeds.split(",")]
    model_keys = [m.strip() for m in args.models.split(",") if m.strip()]

    spark = get_spark("CarSales-SeedEval")
    data = spark.read.parquet(PATHS["clean_parquet"])
    top = (data.filter(F.col("model") != "unknown").groupBy("manufacturer", "model").count()
               .orderBy(F.desc("count")).limit(args.top_models).collect())
    top_keys = {f"{r['manufacturer']}|{r['model']}" for r in top}
    data = (add_model_features(data, top_keys).withColumn("label", F.log1p("price"))
            .select("price", "label", *CATEGORICAL_FEATURES, *NUMERIC_FEATURES).cache())
    print(f"Dữ liệu: {data.count():,} dòng | seeds = {seeds} | models = {model_keys}")

    idx_cols = [f"{c}_idx" for c in CATEGORICAL_FEATURES]
    vec_cols = [f"{c}_vec" for c in CATEGORICAL_FEATURES]
    log_r2 = RegressionEvaluator(labelCol="label", predictionCol="log_pred", metricName="r2")
    rows = []
    for seed in seeds:
        train, test = data.randomSplit([0.8, 0.2], seed=seed)
        prep = Pipeline(stages=[
            StringIndexer(inputCols=CATEGORICAL_FEATURES, outputCols=idx_cols, handleInvalid="keep"),
            OneHotEncoder(inputCols=idx_cols, outputCols=vec_cols, handleInvalid="keep"),
            VectorAssembler(inputCols=vec_cols + NUMERIC_FEATURES, outputCol="features"),
        ]).fit(train)
        train_f = prep.transform(train).select("price", "label", "features").repartition(8).cache()
        test_f = prep.transform(test).select("price", "label", "features").cache()
        n_test = test_f.count()
        for key in model_keys:
            t0 = time.time()
            model = build_regressor(key).fit(train_f)
            secs = time.time() - t0
            pred = model.transform(test_f)
            m, _ = evaluate(pred)
            m.update(seed=seed, key=key, model=MODEL_NAMES[key], r2_log=log_r2.evaluate(pred),
                     n_test=n_test, train_seconds=round(secs, 1))
            rows.append(m)
            print(f"seed={seed:<5} {MODEL_NAMES[key]:<24} R²={m['r2']:.4f}  R²(log)={m['r2_log']:.4f}  "
                  f"MAE=${m['mae']:,.0f}  RMSE=${m['rmse']:,.0f}  ({secs:.0f}s)", flush=True)
        train_f.unpersist()
        test_f.unpersist()

    print("\n===== TỔNG HỢP (trung bình ± độ lệch chuẩn qua các seed) =====")
    print(f"{'Mô hình':<24} {'R²':>16} {'min–max R²':>15} {'R² (log)':>16} {'MAE':>18} {'Thắng':>6}")
    winners = {}
    for seed in seeds:
        best = max((r for r in rows if r["seed"] == seed), key=lambda r: r["r2"])
        winners[best["key"]] = winners.get(best["key"], 0) + 1
    for key in model_keys:
        rs = [r for r in rows if r["key"] == key]
        r2 = [r["r2"] for r in rs]
        r2l = [r["r2_log"] for r in rs]
        mae = [r["mae"] for r in rs]
        sd = (lambda v: statistics.stdev(v) if len(v) > 1 else 0.0)
        print(f"{MODEL_NAMES[key]:<24} {statistics.mean(r2):>8.4f} ± {sd(r2):.4f} "
              f"{min(r2):>7.4f}–{max(r2):.4f} {statistics.mean(r2l):>8.4f} ± {sd(r2l):.4f} "
              f"${statistics.mean(mae):>7,.0f} ± {sd(mae):>4,.0f} {winners.get(key, 0):>3}/{len(seeds)}")

    spark.createDataFrame(rows).coalesce(1).write.mode("overwrite").parquet(OUT)
    print(f"\nĐã lưu chi tiết vào {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()
