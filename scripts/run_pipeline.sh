#!/usr/bin/env bash
# Chạy pipeline Big Data bên trong container "client":
#
#   docker compose exec client bash scripts/run_pipeline.sh all          # chạy toàn bộ
#   docker compose exec client bash scripts/run_pipeline.sh ingest       # 1. nạp CSV vào HDFS
#   docker compose exec client bash scripts/run_pipeline.sh etl          # 2. làm sạch (Spark)
#   docker compose exec client bash scripts/run_pipeline.sh mapreduce    # 3. job MapReduce (Java)
#   docker compose exec client bash scripts/run_pipeline.sh analytics    # 4. phân tích (Spark SQL)
#   docker compose exec client bash scripts/run_pipeline.sh train [--sample 0.3 --models lr,gbt]  # 5. ML
#
# Biến môi trường: INPUT_FILE=data/xxx.csv để chọn file dữ liệu khác.
set -euo pipefail
cd /project

HDFS_BASE=/carsales
MR_JAR=/opt/jobs/carsales-mr.jar
SPARK_ARCHIVE=hdfs://master:9000/spark/spark-libs.jar
MR_DIMENSIONS="manufacturer,year,state,fuel,type,condition,transmission,drive,cylinders,paint_color,title_status,odometer_bucket,age_bucket,price_bucket,manufacturer_type,seller_type"

log() { echo -e "\n\033[1;36m==> $*\033[0m"; }

pick_input() {
  if [ -n "${INPUT_FILE:-}" ]; then echo "$INPUT_FILE"; return; fi
  for f in data/vehicles.csv data/vehicles_sample.csv; do
    if [ -f "$f" ]; then echo "$f"; return; fi
  done
  echo "Không tìm thấy dữ liệu trong data/ (vehicles.csv hoặc vehicles_sample.csv). Xem README." >&2
  exit 1
}

# Đóng gói thư viện Spark lên HDFS 1 lần, để mỗi lần spark-submit không phải upload lại ~300MB jar
ensure_spark_archive() {
  if ! hdfs dfs -test -e "$SPARK_ARCHIVE"; then
    log "Đóng gói thư viện Spark lên HDFS (chỉ làm lần đầu)"
    jar cv0f /tmp/spark-libs.jar -C "$SPARK_HOME/jars/" . > /dev/null
    hdfs dfs -mkdir -p /spark
    hdfs dfs -put -f /tmp/spark-libs.jar "$SPARK_ARCHIVE"
    rm -f /tmp/spark-libs.jar
  fi
}

spark_run() {
  ensure_spark_archive
  spark-submit --conf "spark.yarn.archive=$SPARK_ARCHIVE" "$@"
}

step_ingest() {
  local f; f=$(pick_input)
  log "BƯỚC 1 – Nạp $f vào HDFS ($HDFS_BASE/raw)"
  hdfs dfs -mkdir -p "$HDFS_BASE/raw"
  hdfs dfs -rm -r -f -skipTrash "$HDFS_BASE/raw/*" > /dev/null
  hdfs dfs -put -f "$f" "$HDFS_BASE/raw/vehicles.csv"
  hdfs dfs -ls -h "$HDFS_BASE/raw"
  log "Kiểm tra block & replication bằng fsck"
  hdfs fsck "$HDFS_BASE/raw/vehicles.csv" -files -blocks -locations 2>/dev/null \
    | grep -E "Status|Total size|Total blocks|replication|data-nodes|blk_" | head -n 25 || true
}

step_etl() {
  log "BƯỚC 2 – Làm sạch dữ liệu bằng Spark trên YARN"
  spark_run spark/etl_clean.py
}

step_mapreduce() {
  log "BƯỚC 3a – MapReduce: thống kê giá theo nhiều chiều (PriceStatsJob)"
  hdfs dfs -rm -r -f -skipTrash "$HDFS_BASE/mr/price_stats" > /dev/null
  hadoop jar "$MR_JAR" pricestats "$HDFS_BASE/clean/tsv" "$HDFS_BASE/mr/price_stats" "$MR_DIMENSIONS"
  hdfs dfs -cat "$HDFS_BASE/mr/price_stats/part-r-*" | grep -P "^manufacturer\t" | sort -t$'\t' -k3,3nr | head -n 10 || true

  log "BƯỚC 3b – MapReduce: top 10 dòng xe mỗi hãng (TopModelsJob)"
  hdfs dfs -rm -r -f -skipTrash "$HDFS_BASE/mr/top_models" > /dev/null
  hadoop jar "$MR_JAR" topmodels "$HDFS_BASE/clean/tsv" "$HDFS_BASE/mr/top_models" 10
  hdfs dfs -cat "$HDFS_BASE/mr/top_models/part-r-*" | head -n 15 || true
}

step_analytics() {
  log "BƯỚC 4 – Phân tích bằng Spark SQL"
  spark_run spark/analytics.py
}

step_train() {
  log "BƯỚC 5 – Huấn luyện mô hình dự đoán giá (Spark MLlib)"
  spark_run spark/train_model.py "$@"
}

STEP="${1:-all}"
shift || true
case "$STEP" in
  all)        step_ingest; step_etl; step_mapreduce; step_analytics; step_train "$@" ;;
  ingest)     step_ingest ;;
  etl)        step_etl ;;
  mapreduce|mr) step_mapreduce ;;
  analytics)  step_analytics ;;
  train)      step_train "$@" ;;
  *) echo "Bước không hợp lệ: $STEP (all|ingest|etl|mapreduce|analytics|train)"; exit 1 ;;
esac
log "Hoàn tất bước: $STEP"
