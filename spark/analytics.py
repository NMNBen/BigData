"""
BƯỚC 4 – Phân tích dữ liệu bằng Spark SQL trên dữ liệu sạch (Parquet trên HDFS).
Mỗi bảng kết quả được ghi vào /carsales/analytics/<tên> để web dashboard đọc.

Chạy: spark-submit spark/analytics.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import PATHS, get_spark  # noqa: E402

QUERIES = {
    "overview": """
        SELECT COUNT(*)                          AS listings,
               ROUND(AVG(price), 0)              AS avg_price,
               percentile_approx(price, 0.5)     AS median_price,
               ROUND(AVG(odometer), 0)           AS avg_odometer,
               ROUND(AVG(car_age), 1)            AS avg_age,
               COUNT(DISTINCT manufacturer)      AS manufacturers,
               COUNT(DISTINCT state)             AS states,
               MIN(year)                         AS min_year,
               MAX(year)                         AS max_year
        FROM cars""",

    "by_manufacturer": """
        SELECT manufacturer, COUNT(*) AS listings, ROUND(AVG(price), 0) AS avg_price,
               percentile_approx(price, 0.5) AS median_price, ROUND(AVG(odometer), 0) AS avg_odometer,
               ROUND(AVG(car_age), 1) AS avg_age
        FROM cars GROUP BY manufacturer ORDER BY listings DESC""",

    "by_year": """
        SELECT year, COUNT(*) AS listings, ROUND(AVG(price), 0) AS avg_price,
               percentile_approx(price, 0.5) AS median_price, ROUND(AVG(odometer), 0) AS avg_odometer
        FROM cars WHERE year >= 1995 GROUP BY year ORDER BY year""",

    "depreciation": """
        SELECT car_age, COUNT(*) AS listings, ROUND(AVG(price), 0) AS avg_price,
               percentile_approx(price, 0.5) AS median_price
        FROM cars WHERE car_age <= 25 GROUP BY car_age ORDER BY car_age""",

    "depreciation_by_brand": """
        WITH top AS (SELECT manufacturer FROM cars GROUP BY manufacturer ORDER BY COUNT(*) DESC LIMIT 8)
        SELECT c.manufacturer, c.car_age, COUNT(*) AS listings, ROUND(AVG(c.price), 0) AS avg_price
        FROM cars c JOIN top t ON c.manufacturer = t.manufacturer
        WHERE c.car_age <= 20 GROUP BY c.manufacturer, c.car_age
        HAVING COUNT(*) >= 20 ORDER BY c.manufacturer, c.car_age""",

    "by_odometer": """
        SELECT CAST(FLOOR(odometer / 20000) * 20 AS INT) AS odometer_k, COUNT(*) AS listings,
               ROUND(AVG(price), 0) AS avg_price
        FROM cars WHERE odometer < 300000 GROUP BY 1 ORDER BY 1""",

    "by_state": """
        SELECT UPPER(state) AS state, COUNT(*) AS listings, ROUND(AVG(price), 0) AS avg_price,
               ROUND(AVG(odometer), 0) AS avg_odometer
        FROM cars WHERE state <> 'unknown' GROUP BY state ORDER BY listings DESC""",

    "top_models": """
        SELECT manufacturer, model, COUNT(*) AS listings, ROUND(AVG(price), 0) AS avg_price,
               ROUND(AVG(car_age), 1) AS avg_age
        FROM cars WHERE model <> 'unknown' GROUP BY manufacturer, model
        ORDER BY listings DESC LIMIT 30""",

    "price_histogram": """
        SELECT CAST(FLOOR(price / 2500) * 2500 AS INT) AS price_bin, COUNT(*) AS listings
        FROM cars GROUP BY 1 ORDER BY 1""",

    "brand_type_matrix": """
        WITH top AS (SELECT manufacturer FROM cars GROUP BY manufacturer ORDER BY COUNT(*) DESC LIMIT 12)
        SELECT c.manufacturer, c.type, COUNT(*) AS listings, ROUND(AVG(c.price), 0) AS avg_price
        FROM cars c JOIN top t ON c.manufacturer = t.manufacturer
        WHERE c.type <> 'unknown' GROUP BY c.manufacturer, c.type HAVING COUNT(*) >= 10""",

    "correlation": """
        SELECT ROUND(corr(price, year), 3)     AS price_vs_year,
               ROUND(corr(price, odometer), 3) AS price_vs_odometer,
               ROUND(corr(price, car_age), 3)  AS price_vs_age,
               ROUND(corr(odometer, car_age), 3) AS odometer_vs_age
        FROM cars""",
}

# Thống kê theo từng thuộc tính phân loại
for col in ["condition", "fuel", "type", "transmission", "drive", "title_status", "paint_color", "cylinders",
            "seller_type"]:
    QUERIES[f"by_{col}"] = f"""
        SELECT COALESCE(CAST({col} AS STRING), 'unknown') AS value, COUNT(*) AS listings,
               ROUND(AVG(price), 0) AS avg_price, percentile_approx(price, 0.5) AS median_price
        FROM cars GROUP BY 1 ORDER BY listings DESC"""


def main():
    spark = get_spark("CarSales-Analytics")
    cars = spark.read.parquet(PATHS["clean_parquet"]).cache()
    cars.createOrReplaceTempView("cars")
    print(f"Số bản ghi sạch: {cars.count():,}")

    for name, sql in QUERIES.items():
        result = spark.sql(sql)
        result.coalesce(1).write.mode("overwrite").parquet(f"{PATHS['analytics']}/{name}")
        print(f"\n--- {name} ---")
        result.show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
