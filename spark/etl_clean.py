"""
BƯỚC 2 – ETL: đọc dữ liệu thô (CSV Craigslist) trên HDFS, làm sạch và ghi lại HDFS.

  /carsales/raw/*.csv  ──►  /carsales/clean/parquet   (Spark SQL + MLlib dùng)
                       ──►  /carsales/clean/tsv       (các job MapReduce Java dùng)
                       ──►  /carsales/analytics/etl_report

Hỗ trợ cả bản Kaggle cũ (26 cột, đăng năm 2021) và bản mới (41 cột, đăng năm 2026,
có thêm seller_type / odometer_broken / odometer_rolled_over).

Chạy (trong container client):
  spark-submit spark/etl_clean.py [--input hdfs://.../raw] [--partitions 8]
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import PATHS, TSV_COLUMNS, CATEGORICAL_RAW, get_spark  # noqa: E402

from pyspark.sql import Window, functions as F  # noqa: E402

REQUIRED_COLUMNS = {
    "id", "price", "year", "manufacturer", "model", "condition", "cylinders", "fuel",
    "odometer", "title_status", "transmission", "drive", "type", "paint_color", "state",
    "posting_date",
}
OPTIONAL_COLUMNS = {"seller_type": None, "odometer_broken": "0", "odometer_rolled_over": "0"}

# Ngưỡng lọc dữ liệu ngoại lai
MIN_PRICE, MAX_PRICE = 1000, 150000
MIN_YEAR = 1990
MAX_ODOMETER = 400000

# Những dòng xe có tên gồm 2 từ (giữ 2 từ đầu thay vì 1)
TWO_WORD_PREFIXES = ["grand", "town", "santa", "land", "range", "model", "monte", "el", "new"]
TWO_WORD_SUFFIXES = ["series", "class"]


def clean_str(col_name):
    """lower + trim + bỏ tab/xuống dòng/dấu nháy (để TSV cho MapReduce luôn đúng định dạng)."""
    c = F.lower(F.trim(F.regexp_replace(F.col(col_name), r'[\t\r\n"]', " ")))
    return F.when((c.isNull()) | (c == ""), F.lit(None)).otherwise(c)


def normalize_model(col):
    """'silverado 1500 lt crew' -> 'silverado', 'grand cherokee limited' -> 'grand cherokee'."""
    cleaned = F.regexp_replace(col, r"[^a-z0-9\- ]", " ")
    cleaned = F.trim(F.regexp_replace(cleaned, r"\s+", " "))
    first = F.regexp_extract(cleaned, r"^([a-z0-9\-]+)", 1)
    first_two = F.regexp_extract(cleaned, r"^([a-z0-9\-]+ [a-z0-9\-]+)", 1)
    second = F.regexp_extract(cleaned, r"^[a-z0-9\-]+ ([a-z0-9\-]+)", 1)
    two_words = first.isin(TWO_WORD_PREFIXES) | second.isin(TWO_WORD_SUFFIXES)  # "3 series", "e class"
    out = F.when(two_words & (first_two != ""), first_two).otherwise(first)
    out = F.regexp_replace(out, r"^-+|-+$", "")  # "f150-" -> "f150", "-benz" -> "benz"
    return F.when(out == "", F.lit(None)).otherwise(out)


def unify_model_spelling(df):
    """Gộp các cách viết khác nhau của cùng một dòng xe trong cùng hãng:
    'f150' / 'f-150', 'crv' / 'cr-v', 'c class' / 'c-class' / 'cclass', ...
    Khóa so sánh = tên bỏ dấu cách và gạch nối; chọn cách viết phổ biến nhất làm tên chuẩn.
    """
    key = F.regexp_replace(F.col("model"), r"[\s\-]", "")
    variants = (df.filter(F.col("model") != "unknown")
                  .groupBy("manufacturer", key.alias("model_key"), "model").count())
    rank = Window.partitionBy("manufacturer", "model_key").orderBy(F.desc("count"), F.asc("model"))
    canonical = (variants.withColumn("r", F.row_number().over(rank)).filter("r = 1")
                         .select("manufacturer", "model_key", F.col("model").alias("model_canonical")))
    merged = variants.groupBy("manufacturer", "model_key").count().filter("count > 1").count()
    print(f"Gộp cách viết tên dòng xe: {merged} nhóm có nhiều cách viết")
    return (df.withColumn("model_key", key)
              .join(F.broadcast(canonical), ["manufacturer", "model_key"], "left")
              .withColumn("model", F.coalesce("model_canonical", "model"))
              .drop("model_key", "model_canonical"))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default=PATHS["raw"])
    parser.add_argument("--partitions", type=int, default=8,
                        help="số file TSV đầu ra = số map task của MapReduce")
    args = parser.parse_args()

    spark = get_spark("CarSales-ETL")

    # multiLine=True vì cột description chứa xuống dòng -> file KHÔNG chia nhỏ (non-splittable) được,
    # Spark phải đọc cả file trong 1 task; sau đó repartition để xử lý song song.
    raw = (spark.read
           .option("header", True)
           .option("multiLine", True)
           .option("escape", '"')
           .option("mode", "PERMISSIVE")
           .csv(args.input))

    missing = REQUIRED_COLUMNS - set(raw.columns)
    if missing:
        raise SystemExit(f"Thiếu cột trong dữ liệu đầu vào: {sorted(missing)}")
    # Cột chỉ có trong bản Kaggle mới (2026): thêm giá trị mặc định nếu thiếu (vd. dữ liệu mẫu)
    for col_name, default in OPTIONAL_COLUMNS.items():
        if col_name not in raw.columns:
            raw = raw.withColumn(col_name, F.lit(default))

    df = raw.select(
        F.col("id").cast("double").cast("long").alias("id"),
        F.col("price").cast("double").alias("price"),
        F.col("year").cast("double").cast("int").alias("year"),
        F.col("odometer").cast("double").alias("odometer"),
        F.regexp_extract(F.col("cylinders"), r"(\d+)", 1).alias("cylinders"),
        F.substring(F.col("posting_date"), 1, 4).cast("int").alias("posting_year"),
        ((F.coalesce(F.col("odometer_broken"), F.lit("0")) == "1")
         | (F.coalesce(F.col("odometer_rolled_over"), F.lit("0")) == "1")).alias("odometer_unreliable"),
        *[clean_str(c).alias(c) for c in CATEGORICAL_RAW],
    ).repartition(16).cache()

    raw_count = df.count()

    # 1) Bỏ các dòng thiếu thông tin bắt buộc
    df = df.dropna(subset=["price", "year", "odometer", "manufacturer"])
    after_nulls = df.count()

    # 2) Lọc ngoại lai: giá ảo ($0, $1, 123456789...), năm/odometer phi lý
    df = (df.withColumn("posting_year", F.coalesce(F.col("posting_year"), F.year(F.current_date())))
            .filter(F.col("price").between(MIN_PRICE, MAX_PRICE))
            .filter((F.col("year") >= MIN_YEAR) & (F.col("year") <= F.col("posting_year") + 1))
            .filter((F.col("odometer") > 0) & (F.col("odometer") <= MAX_ODOMETER))
            .filter(~F.col("odometer_unreliable")))  # đồng hồ hỏng / đã quay vòng
    after_filter = df.count()

    # 3) Chuẩn hóa
    df = (df.withColumn("model", normalize_model(F.col("model")))
            .withColumn("cylinders", F.col("cylinders").cast("int"))  # "" -> null
            .withColumn("car_age", F.greatest(F.col("posting_year") - F.col("year"), F.lit(0)))
            .withColumn("price", F.round("price").cast("int"))
            .withColumn("odometer", F.round("odometer").cast("int"))
            .fillna("unknown", subset=[c for c in CATEGORICAL_RAW if c != "manufacturer"]))
    df = unify_model_spelling(df)

    # 4) Loại tin đăng trùng (Craigslist có rất nhiều tin đăng lại)
    df = df.dropDuplicates(["manufacturer", "model", "year", "odometer", "price", "state"])
    df = df.select(*TSV_COLUMNS).repartition(args.partitions).cache()
    clean_count = df.count()

    df.write.mode("overwrite").parquet(PATHS["clean_parquet"])

    # TSV không header cho MapReduce; cylinders null -> chuỗi rỗng
    (df.withColumn("cylinders", F.coalesce(F.col("cylinders").cast("string"), F.lit("")))
       .write.mode("overwrite").option("sep", "\t").option("header", False)
       .option("emptyValue", "").csv(PATHS["clean_tsv"]))

    report = spark.createDataFrame(
        [("1. Dữ liệu thô", raw_count),
         ("2. Đủ thông tin bắt buộc", after_nulls),
         ("3. Sau lọc ngoại lai", after_filter),
         ("4. Sau loại trùng lặp", clean_count)],
        ["step", "rows"])
    report.coalesce(1).write.mode("overwrite").parquet(f"{PATHS['analytics']}/etl_report")

    print("\n===== KẾT QUẢ ETL =====")
    report.show(truncate=False)
    df.show(5, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
