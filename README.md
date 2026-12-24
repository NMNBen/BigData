# Xây dựng hệ thống phân tích dữ liệu bán xe và dự đoán giá bán sử dụng Apache Hadoop

*(Big Data Analytics for Car Sales & Price Prediction Pipeline)*

Hệ thống chạy trên **cụm Hadoop nhiều node** (giả lập bằng Docker):
dữ liệu lưu trên **HDFS**, xử lý bằng **MapReduce (Java)** và **Spark (Python)** trên **YARN**,
mô hình dự đoán giá huấn luyện bằng **Spark MLlib**, kết quả hiển thị trên **web app Car Price Insight** (FastAPI + HTML/CSS/JS thuần, biểu đồ SVG tự vẽ).

> 📘 **Báo cáo đầy đủ cho nhóm** (quy trình, hướng dẫn sử dụng, kịch bản demo): [docs/BAO_CAO_SAN_PHAM.md](docs/BAO_CAO_SAN_PHAM.md)

## 1. Kiến trúc

```
                       ┌──────────────────────── Cụm Hadoop (Docker) ────────────────────────┐
 vehicles.csv          │  master : NameNode · SecondaryNameNode · ResourceManager · JobHistory │
 (Kaggle) ──put──►     │  worker1: DataNode + NodeManager     worker2: DataNode + NodeManager  │
                       └──────────────────────────────────────────────────────────────────────┘
   HDFS /carsales/raw  ──►  [Spark ETL]  ──►  /clean/parquet  ──►  [Spark SQL]   ──► /analytics ─┐
                                         └─►  /clean/tsv      ──►  [MapReduce]   ──► /mr        ─┼─► Web (FastAPI)
                                              /clean/parquet  ──►  [Spark MLlib] ──► /models    ─┘   (dashboard + dự đoán)
```

| Thành phần | Công nghệ | File |
|---|---|---|
| Lưu trữ phân tán | HDFS (block 128MB, replication 2) | `docker/hadoop-conf/hdfs-site.xml` |
| Quản lý tài nguyên | YARN, Capacity Scheduler + DRF | `docker/hadoop-conf/yarn-site.xml`, `capacity-scheduler.xml` |
| Làm sạch dữ liệu (ETL) | Spark trên YARN | `spark/etl_clean.py` |
| Thống kê theo nhiều chiều | **MapReduce Java**: custom Writable, Combiner, 2 reducer, Counters | `mapreduce/.../PriceStatsJob.java` |
| Top dòng xe theo hãng | **MapReduce Java**: Combiner + Top-N ở reducer | `mapreduce/.../TopModelsJob.java` |
| Phân tích thị trường | Spark SQL (~20 truy vấn) | `spark/analytics.py` |
| Dự đoán giá | Spark MLlib: Linear Regression, Random Forest, GBT | `spark/train_model.py` |
| Giao diện | REST API FastAPI (đọc HDFS bằng Spark, dự đoán bằng PipelineModel) + SPA HTML/CSS/JS; theo dõi cụm qua JMX/WebHDFS/YARN REST | `web/server.py`, `web/static/` |

**Liên hệ với bài học:** Ch.2 (dựng cụm, cấu hình, safe mode, fsck, JMX) · Ch.3 (MapReduce, Combiner,
data locality, nhiều reducer) · Ch.4 (HDFS block/replication, YARN scheduler/DRF, Writable, nén
Snappy khi shuffle, file CSV multiline không chia nhỏ được) · Ch.6 (RDD/DataFrame, transformation và action,
Spark trên YARN, driver và executor, MLlib).

## 2. Cài đặt (làm 1 lần)

1. Cài **Docker Desktop** (Windows/macOS): https://www.docker.com/products/docker-desktop/.
   Trên Windows, khi được hỏi thì chọn *Use WSL 2*, cài xong khởi động lại máy.
2. **Windows:** tăng RAM cho Docker. Tạo file `C:\Users\<tên>\.wslconfig` với nội dung:
   ```ini
   [wsl2]
   memory=10GB
   processors=6
   ```
   rồi chạy `wsl --shutdown` và mở lại Docker Desktop. Máy 16GB RAM nên để 9–10GB.
3. (Tùy chọn) Docker Desktop → Settings → Resources → *Disk image location*: chuyển sang ổ còn trống nhiều.

## 3. Chạy hệ thống

```bash
cd car-sales-hadoop
docker compose up -d --build        # lần đầu ~10-20 phút (tải Hadoop + Spark)
docker compose ps                   # chờ master "healthy"
```

**Dữ liệu**, chọn 1 trong 2 cách:
- **Dữ liệu thật (dùng khi demo):** `python scripts/download_data.py`. Script tải *Used Cars Dataset*
  (Craigslist, bản 2026: 295.451 tin, 41 cột, ~1,2GB) từ Kaggle, không cần tài khoản, rồi giải nén ra `data/vehicles.csv`.
  Nguồn: https://www.kaggle.com/datasets/austinreese/craigslist-carstrucks-data
- **Dữ liệu mẫu (chạy thử nhanh):** `python scripts/generate_sample_data.py --rows 200000`
  → `data/vehicles_sample.csv`.

Pipeline ưu tiên `data/vehicles.csv`; nếu không có file này thì dùng `data/vehicles_sample.csv`.

```bash
# Toàn bộ pipeline: ingest → ETL → MapReduce → Spark SQL → ML
docker compose exec client bash scripts/run_pipeline.sh all

# Hoặc từng bước
docker compose exec client bash scripts/run_pipeline.sh ingest
docker compose exec client bash scripts/run_pipeline.sh etl
docker compose exec client bash scripts/run_pipeline.sh mapreduce
docker compose exec client bash scripts/run_pipeline.sh analytics
docker compose exec client bash scripts/run_pipeline.sh train --sample 0.3 --models lr,gbt   # train nhanh
```

| Giao diện | Địa chỉ |
|---|---|
| **Web app** | http://localhost:8080 (API docs: http://localhost:8080/docs) |
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| MapReduce JobHistory | http://localhost:19888 |
| Spark UI (khi job đang chạy) | http://localhost:4040 |

Tắt cụm: `docker compose down`. Dữ liệu HDFS vẫn được giữ trong volume. Xóa sạch: `docker compose down -v`.

## 4. Lệnh hay dùng khi demo (Ch.2)

```bash
docker compose exec client bash
hdfs dfsadmin -report                                   # tình trạng các DataNode
hdfs dfs -ls -R /carsales | head
hdfs fsck /carsales/raw/vehicles.csv -files -blocks -locations   # block nằm ở node nào
hdfs dfsadmin -safemode get
yarn node -list                                         # các NodeManager
yarn application -list -appStates FINISHED
hadoop jar /opt/jobs/carsales-mr.jar                    # liệt kê các job MapReduce
hadoop jar /opt/jobs/carsales-mr.jar pricestats /carsales/clean/tsv /tmp/out_brand manufacturer
```

Demo khả năng chịu lỗi: `docker compose stop worker2`. Khoảng 10 phút sau, NameNode đánh dấu worker2
là node chết và tự nhân bản lại các block (vì chỉ còn 1 worker nên các block sẽ ở trạng thái under-replicated).
Chạy `docker compose start worker2` để node quay lại cụm.

## 5. Cấu trúc thư mục

```
docker/            Dockerfile, cấu hình Hadoop/Spark, entrypoint theo vai trò (master/worker/client/web)
mapreduce/         Job MapReduce Java (Maven), được build tự động khi build image
spark/             etl_clean.py · analytics.py · train_model.py · common.py (cấu hình chung)
                   evaluate_seeds.py (thí nghiệm: huấn luyện lại với nhiều seed để đo độ dao động R²)
web/server.py      Backend REST API (FastAPI)
web/static/        Giao diện: index.html, css/app.css, js/{app,charts,labels}.js
web/streamlit_app.py  Dashboard Streamlit cũ (dự phòng: docker compose run -p 8501:8501 web streamlit)
scripts/           run_pipeline.sh (chạy pipeline) · generate_sample_data.py (sinh dữ liệu mẫu)
data/              Đặt file CSV ở đây (không commit lên git)
```

Sửa code Java xong cần build lại image: `docker compose up -d --build`.
Sửa code Python thì không cần build lại vì thư mục dự án được mount vào container.

## 6. Gợi ý phân công (4 người)

| Thành viên | Phụ trách |
|---|---|
| 1 | Hạ tầng cụm Hadoop/Docker, nạp dữ liệu vào HDFS, demo các lệnh quản trị (Ch.2, Ch.4) |
| 2 | Các job MapReduce Java (`mapreduce/`), giải thích Mapper/Combiner/Reducer/Writable |
| 3 | Spark ETL + Spark SQL (`etl_clean.py`, `analytics.py`), dashboard phân tích |
| 4 | Mô hình ML (`train_model.py`), trang dự đoán giá trên web |

## 7. Xử lý sự cố

- **`master` không healthy:** xem log bằng `docker compose logs master`. Nếu muốn format lại từ đầu: `docker compose down -v`.
- **Job Spark/MapReduce bị treo ở trạng thái ACCEPTED:** cụm thiếu RAM. Tắt web (`docker compose stop web`) hoặc tăng `memory` trong `.wslconfig`.
- **Lỗi `bash\r: No such file`:** file `.sh` bị chuyển sang xuống dòng CRLF. Chuyển lại sang LF (VS Code: góc dưới phải, chọn *CRLF → LF*).
- **Web báo "Chưa có dữ liệu":** chạy pipeline xong thì bấm *Tải lại dữ liệu* ở góc trên bên phải.

## Giao diện web — các nguyên tắc thiết kế đã áp dụng

- **6 trang**: Tổng quan · Thị trường xe (5 tab) · Kết quả MapReduce · Định giá xe · Mô hình học máy · Cụm Hadoop.
- **Trạng thái hệ thống luôn hiển thị**: chấm trạng thái ở sidebar, thời điểm nạp dữ liệu, trạng thái đang tải / lỗi / chưa có dữ liệu (kèm lệnh cần chạy).
- **Ngăn lỗi nhập liệu**: kiểm tra ngay khi nhập (năm, số dặm), danh sách dòng xe phụ thuộc hãng, tự điền thông số phổ biến của dòng xe, server kiểm tra lại (HTTP 422).
- **Nhất quán**: design token (màu, khoảng cách, bo góc) dùng chung; một bảng màu xanh duy nhất cho dữ liệu, màu trạng thái chỉ dùng cho trạng thái và luôn kèm icon + chữ.
- **Truy cập (WCAG)**: skip link, điều hướng bàn phím (tab, phím mũi tên trên biểu đồ), focus rõ ràng, tooltip cả khi focus, mỗi biểu đồ có nút "Xem bảng", tương phản AA, hỗ trợ `prefers-reduced-motion` và chế độ màu cao.
- **Responsive + giao diện sáng/tối**: menu dạng ngăn kéo trên điện thoại; chế độ tối dùng bậc màu riêng.

## Thí nghiệm độ ổn định của mô hình

Huấn luyện lại 3 thuật toán với 5 cách chia train/test (seed 1, 7, 42, 123, 2024), không ghi đè mô hình đang dùng:

```bash
docker compose exec client bash -c 'spark-submit --conf spark.yarn.archive=hdfs://master:9000/spark/spark-libs.jar spark/evaluate_seeds.py'
```

Kết quả (~27 phút) lưu ở `/carsales/experiments/seed_eval`, hiển thị trên trang "Mô hình học máy" sau khi bấm "Tải lại dữ liệu".
Trên dữ liệu thật: GBT R² = 0.742 ± 0.011 (tốt nhất 4/5 lần), RF 0.733 ± 0.007, LR 0.714 ± 0.012.
