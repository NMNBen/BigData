"""Cấu hình và hàm dùng chung cho các job Spark và web app."""
import os

HDFS_URI = os.environ.get("HDFS_URI", "hdfs://master:9000")
BASE = f"{HDFS_URI}/carsales"

PATHS = {
    "raw": f"{BASE}/raw",
    "clean_parquet": f"{BASE}/clean/parquet",
    "clean_tsv": f"{BASE}/clean/tsv",        # đầu vào cho các job MapReduce (Java)
    "mr": f"{BASE}/mr",                      # đầu ra của MapReduce
    "analytics": f"{BASE}/analytics",        # kết quả Spark SQL
    "models": f"{BASE}/models",              # mô hình + metrics
}

# Thứ tự cột của file TSV – PHẢI khớp với CarRecord.java
TSV_COLUMNS = [
    "id", "price", "year", "manufacturer", "model", "condition", "cylinders", "fuel",
    "odometer", "title_status", "transmission", "drive", "type", "paint_color",
    "state", "posting_year", "car_age", "seller_type",
]

# Các cột thuộc tính phân loại
CATEGORICAL_RAW = [
    "manufacturer", "model", "condition", "fuel", "title_status", "transmission",
    "drive", "type", "paint_color", "state", "seller_type",
]

# Đặc trưng cho mô hình
CATEGORICAL_FEATURES = [
    "manufacturer", "model_top", "condition", "cylinders_cat", "fuel", "title_status",
    "transmission", "drive", "type", "paint_color", "state", "seller_type",
]
NUMERIC_FEATURES = ["year", "odometer"]

# Cột của file kết quả MapReduce
MR_PRICESTATS_COLUMNS = ["dimension", "value", "listings", "avg_price", "min_price", "max_price"]
MR_TOPMODELS_COLUMNS = ["manufacturer", "rank", "model", "listings", "manufacturer_total"]

LABELS_VI = {
    "manufacturer": "Hãng xe", "model": "Dòng xe", "model_top": "Dòng xe", "year": "Năm sản xuất",
    "condition": "Tình trạng", "cylinders": "Số xi-lanh", "cylinders_cat": "Số xi-lanh",
    "fuel": "Nhiên liệu", "odometer": "Số dặm đã đi", "title_status": "Giấy tờ (title)",
    "transmission": "Hộp số", "drive": "Dẫn động", "type": "Kiểu dáng", "paint_color": "Màu sơn",
    "state": "Bang", "car_age": "Tuổi xe", "seller_type": "Người bán", "odometer_bucket": "Nhóm số dặm",
    "age_bucket": "Nhóm tuổi xe", "price_bucket": "Khoảng giá", "manufacturer_type": "Hãng | Kiểu dáng",
}


def get_spark(app_name):
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def add_model_features(df, top_models=None):
    """Tạo các cột đặc trưng dùng chung cho lúc huấn luyện và lúc dự đoán (web).

    top_models: tập (manufacturer, model) phổ biến; model ngoài tập -> 'other'.
    Nếu None thì giữ nguyên cột model (web truyền sẵn model_top).
    """
    from pyspark.sql import functions as F

    df = df.withColumn(
        "cylinders_cat",
        F.when(F.col("cylinders").isNull(), F.lit("unknown")).otherwise(F.col("cylinders").cast("int").cast("string")),
    )
    if top_models is not None:
        key = F.concat_ws("|", "manufacturer", "model")
        df = df.withColumn(
            "model_top",
            F.when(key.isin(list(top_models)), F.col("model")).otherwise(F.lit("other")),
        )
    df = df.withColumn("year", F.col("year").cast("int")).withColumn("odometer", F.col("odometer").cast("double"))
    return df
