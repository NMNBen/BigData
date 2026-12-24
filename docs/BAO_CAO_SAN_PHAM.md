# Báo cáo sản phẩm: Car Price Insight

**Đề tài:** Xây dựng hệ thống phân tích dữ liệu bán xe và dự đoán giá bán sử dụng Apache Hadoop
**Học phần:** Big Data, VKU
**Repo:** https://github.com/NMNBen/BigData

Tài liệu này giúp cả nhóm hiểu sản phẩm làm gì, chạy nó trên máy mình và demo trước giảng viên. Nên đọc theo thứ tự:

| Bạn cần… | Đọc mục |
|---|---|
| Hiểu nhanh sản phẩm trong 2 phút | [0. Tóm tắt](#0-tóm-tắt) |
| Hiểu dữ liệu đi qua hệ thống thế nào | [2. Kiến trúc](#2-kiến-trúc-hệ-thống), [3. Quy trình xử lý](#3-quy-trình-xử-lý-dữ-liệu-5-bước) |
| Cài và chạy trên máy mình | [4. Cài đặt và chạy](#4-cài-đặt-và-chạy) |
| Dùng giao diện web | [5. Hướng dẫn sử dụng web](#5-hướng-dẫn-sử-dụng-web) |
| Chuẩn bị buổi demo | [6. Kịch bản demo](#6-kịch-bản-demo-15-phút), [7. Câu hỏi thường gặp](#7-câu-hỏi-giảng-viên-có-thể-hỏi) |
| Sửa lỗi khi chạy | [9. Xử lý sự cố](#9-xử-lý-sự-cố) |

---

## 0. Tóm tắt

Hệ thống lấy **295.451 tin rao bán xe cũ** trên Craigslist (Mỹ), đưa lên **cụm Hadoop 3 máy** (giả lập bằng Docker) và xử lý qua 5 bước:

1. **HDFS** lưu dữ liệu, chia block, mỗi block có 2 bản sao.
2. **Spark** làm sạch dữ liệu, còn lại **175.211 tin** hợp lệ.
3. **MapReduce (Java)** thống kê giá theo 16 chiều và tìm top dòng xe của mỗi hãng.
4. **Spark SQL** tạo khoảng 20 bảng phân tích thị trường.
5. **Spark MLlib** huấn luyện 3 mô hình dự đoán giá và chọn mô hình tốt nhất (Gradient-Boosted Trees, R² ≈ 0.74).

Kết quả hiển thị trên **web Car Price Insight** (http://localhost:8080). Web có 6 trang: tổng quan, thị trường, kết quả MapReduce, **định giá xe**, mô hình học máy và giám sát cụm Hadoop.

Nếu máy đã cài sẵn và đã chạy pipeline một lần, chỉ cần 3 lệnh:
```bash
cd car-sales-hadoop
docker compose up -d          # bật cụm (dữ liệu HDFS vẫn còn từ lần trước)
# mở http://localhost:8080, chờ ~30 giây để web nạp dữ liệu
```

![Trang tổng quan](images/tong-quan.png)

---

## 1. Bài toán và dữ liệu

### 1.1 Bài toán
- **Phân tích:** giá xe cũ phụ thuộc vào hãng, đời xe, số dặm, khu vực… như thế nào? Hãng hoặc dòng xe nào phổ biến? Xe mất giá nhanh ra sao?
- **Dự đoán:** cho thông tin một chiếc xe, ước tính giá bán hợp lý.
- **Big Data:** dữ liệu được lưu và xử lý **phân tán** trên Hadoop (HDFS + YARN), dùng cả MapReduce lẫn Spark.

### 1.2 Bộ dữ liệu
| Thông tin | Giá trị |
|---|---|
| Nguồn | Kaggle, *Used Cars Dataset* (austinreese/craigslist-carstrucks-data), bản cập nhật 2026 |
| Kích thước | 295.451 dòng × 41 cột, file CSV khoảng 1,2 GB, chiếm **9 block** trên HDFS |
| Cột dùng | `price` (giá, nhãn cần dự đoán), `year`, `manufacturer`, `model`, `condition`, `cylinders`, `fuel`, `odometer` (số dặm), `title_status`, `transmission`, `drive`, `type`, `paint_color`, `state`, `posting_date`, `seller_type`, `odometer_broken`, `odometer_rolled_over` |
| Đặc điểm khó | Cột `description` có xuống dòng nên CSV là dạng *multiline*. Dữ liệu nhiều giá ảo ($0, $1, 123456789), tin đăng lặp lại và tên dòng xe viết lung tung (`f150` / `F-150`) |

Tải dữ liệu bằng `python scripts/download_data.py`, không cần tài khoản Kaggle. File được lưu vào `data/vehicles.csv` và **không** được đưa lên git vì quá nặng.

---

## 2. Kiến trúc hệ thống

```
                       ┌──────────────────────── Cụm Hadoop (Docker) ────────────────────────┐
 vehicles.csv          │  master : NameNode · SecondaryNameNode · ResourceManager · JobHistory │
 (Kaggle) ──put──►     │  worker1: DataNode + NodeManager     worker2: DataNode + NodeManager  │
                       └──────────────────────────────────────────────────────────────────────┘
   HDFS /carsales/raw  ──►  [Spark ETL]  ──►  /clean/parquet  ──►  [Spark SQL]   ──► /analytics ─┐
                                         └─►  /clean/tsv      ──►  [MapReduce]   ──► /mr        ─┼─► Web (FastAPI)
                                              /clean/parquet  ──►  [Spark MLlib] ──► /models    ─┘   (dashboard + dự đoán)
```

### 2.1 Các container
| Container | Vai trò | Cổng mở ra máy thật |
|---|---|---|
| `master` | **NameNode** (quản lý metadata HDFS), SecondaryNameNode, **ResourceManager** (YARN), JobHistory Server | 9870 (HDFS UI), 8088 (YARN UI), 19888 (JobHistory) |
| `worker1`, `worker2` | **DataNode** (lưu block) + **NodeManager** (chạy container tính toán) | 9864/8042, 9865/8043 |
| `client` | "Edge node": nơi gõ lệnh `hdfs`, `hadoop jar`, `spark-submit` | 4040 (Spark UI khi job đang chạy) |
| `web` | Web app FastAPI + giao diện | **8080** |

Cả 5 container dùng chung một image `carsales-hadoop:1.0` (Hadoop 3.3.6, Spark 3.5.3, Java 11, Python 3). Vai trò của mỗi container do [docker/entrypoint.sh](../docker/entrypoint.sh) quyết định.

### 2.2 Cấu hình Hadoop chính (liên hệ bài học)
| Cấu hình | Giá trị | File | Bài |
|---|---|---|---|
| Block size | 128 MB | `hdfs-site.xml` | Ch.4 |
| Replication | 2 (vì có 2 DataNode) | `hdfs-site.xml` | Ch.4 |
| Tài nguyên mỗi NodeManager | 2.560 MB RAM, 4 vCore | `yarn-site.xml` | Ch.4 |
| Scheduler | Capacity Scheduler + **DRF** (Dominant Resource Fairness) | `capacity-scheduler.xml` | Ch.4 |
| Nén dữ liệu shuffle | **Snappy** | `mapred-site.xml` | Ch.4 |
| Container MapReduce | 768 MB | `mapred-site.xml` | Ch.3 |
| Spark trên YARN | client mode, 2 executor × 2 core × 1 GB | `spark-defaults.conf` | Ch.6 |

---

## 3. Quy trình xử lý dữ liệu (5 bước)

Chạy toàn bộ: `docker compose exec client bash scripts/run_pipeline.sh all`, mất khoảng **25 phút** với máy 6 CPU và 10 GB RAM cho Docker.
Có thể chạy từng bước: `... run_pipeline.sh ingest | etl | mapreduce | analytics | train`.

### Bước 1. Nạp dữ liệu vào HDFS (`ingest`)
- **Làm gì:** `hdfs dfs -put data/vehicles.csv /carsales/raw/`, sau đó `hdfs fsck` để xem file được chia thành block nào và nằm trên DataNode nào.
- **Kết quả:** 1,2 GB được chia thành **9 block** (8 × 128 MB + 1 block lẻ). Mỗi block có 2 bản sao trên worker1 và worker2, nên chiếm 2,3 GB dung lượng thật.
- **Bài học:** Ch.2 (lệnh HDFS, fsck), Ch.4 (block, replication).

### Bước 2. Làm sạch dữ liệu bằng Spark (`etl`), file [spark/etl_clean.py](../spark/etl_clean.py)
| Bước con | Số dòng còn lại |
|---|---|
| Dữ liệu thô | 295.451 |
| Bỏ dòng thiếu giá, năm, số dặm, hãng | 280.911 |
| Lọc ngoại lai: giá $1.000–$150.000; năm 1990 → năm đăng + 1; số dặm 1–400.000; bỏ đồng hồ hỏng hoặc đã quay vòng | 255.504 |
| Chuẩn hóa và **loại tin trùng** (cùng hãng, dòng, năm, số dặm, giá, bang) | **175.211** |

Chuẩn hóa gồm:
- Chữ thường và bỏ ký tự lạ.
- Tên dòng xe chỉ giữ từ khóa chính, ví dụ `silverado 1500 lt crew` → `silverado`. Một số tên giữ 2 từ như `grand cherokee`, `3 series`.
- **Gộp cách viết khác nhau** của cùng dòng xe trong cùng hãng: `f150` / `f-150`, `crv` / `cr-v`, `c class` / `c-class` / `cclass`… Hai tên được coi là một nếu giống nhau sau khi bỏ dấu cách và gạch nối; tên chuẩn là cách viết phổ biến nhất. Có **120 nhóm** được gộp.

Đầu ra:
- `/carsales/clean/parquet`: định dạng cột, nhanh, dùng cho Spark SQL và MLlib.
- `/carsales/clean/tsv`: 8 file văn bản tách tab, dùng cho MapReduce. 8 file tương ứng 8 map task.
- `/carsales/analytics/etl_report`: bảng số dòng qua từng bước, hiển thị trên trang Tổng quan.

> **Điểm hay để trình bày:** CSV multiline **không chia nhỏ được** (non-splittable), vì Spark không biết chỗ xuống dòng nào là hết một bản ghi. Do đó bước đọc chỉ chạy trên 1 task, sau đó `repartition(16)` để xử lý song song (Ch.4). Đây cũng là lý do ETL xuất thêm TSV cho MapReduce: mỗi dòng là một bản ghi nên chia được.

### Bước 3. MapReduce bằng Java (`mapreduce`), thư mục [mapreduce/](../mapreduce/src/main/java/vn/edu/vku/carsales/)
Gồm 2 job, đóng gói trong `/opt/jobs/carsales-mr.jar` (Maven tự build khi build image).

**Job 1, `PriceStatsJob`: thống kê giá theo 16 chiều trong 1 lần đọc dữ liệu**
```
Mapper   : mỗi tin rao → phát 16 cặp  key = "chiều \t giá trị"   value = PriceStatsWritable(count=1, sum=giá, min=giá, max=giá)
           vd. ("manufacturer\tford", (1, 25000, 25000, 25000)),  ("state\tca", ...),  ("year\t2018", ...)
Combiner : gộp cục bộ trên node của mapper: cộng count, cộng sum, lấy min/max
Reducer  : (2 reducer) gộp tiếp rồi tính trung bình = sum / count → ghi "chiều  giá trị  số tin  giá TB  min  max"
```
- 16 chiều: hãng, năm, bang, nhiên liệu, kiểu dáng, tình trạng, hộp số, dẫn động, số xi-lanh, màu, giấy tờ, nhóm số dặm, nhóm tuổi xe, khoảng giá, hãng × kiểu dáng, người bán.
- **`PriceStatsWritable`** là kiểu dữ liệu tự định nghĩa, cài `Writable` gồm 4 trường count/sum/min/max (Ch.4).
- **Vì sao Combiner dùng được:** cộng, min và max có tính giao hoán và kết hợp. Trung bình thì không gộp trực tiếp được, nên phải mang theo `sum` và `count` rồi chia ở cuối.
- **Counters:** `VALID = 175.211`, `MALFORMED = 0` (xem trên JobHistory UI).

Số liệu thật của lần chạy gần nhất:
| Counter | Giá trị | Ý nghĩa |
|---|---|---|
| Launched map tasks | 8 (cả 8 đều **data-local**) | mỗi file TSV là 1 map task, chạy ngay trên node đang giữ dữ liệu |
| Map output records | 2.803.376 | = 175.211 tin × 16 chiều |
| Combine output records | **4.531** | Combiner giảm dữ liệu shuffle khoảng **600 lần** |
| Launched reduce tasks | 2 | cấu hình `carsales.reducers=2` |
| Reduce output records | 660 | 660 cặp (chiều, giá trị) |

**Job 2, `TopModelsJob`: top 10 dòng xe của mỗi hãng**
```
Mapper   : (hãng, "dòng xe \t 1")
Combiner : đếm cục bộ theo dòng xe   (173.530 → 8.512 bản ghi)
Reducer  : với mỗi hãng: đếm tổng, sắp xếp giảm dần, giữ Top-N → "hãng  hạng  dòng xe  số tin  tổng của hãng"
```

### Bước 4. Phân tích bằng Spark SQL (`analytics`), file [spark/analytics.py](../spark/analytics.py)
Đọc Parquet, đăng ký bảng tạm `cars`, chạy khoảng 20 câu SQL. Mỗi kết quả lưu vào `/carsales/analytics/<tên bảng>`:

| Bảng | Nội dung |
|---|---|
| `overview` | số tin, giá trung bình và trung vị, số dặm và tuổi xe trung bình, số hãng và bang |
| `by_manufacturer`, `top_models` | theo hãng, top 30 dòng xe |
| `by_year`, `depreciation`, `depreciation_by_brand` | theo năm sản xuất, mất giá theo tuổi xe (chung và theo 8 hãng lớn) |
| `by_odometer`, `price_histogram` | giá theo số dặm, phân phối giá |
| `by_state` | theo 51 bang |
| `brand_type_matrix` | ma trận hãng × kiểu dáng |
| `by_condition`, `by_fuel`, `by_type`, `by_transmission`, `by_drive`, `by_cylinders`, `by_title_status`, `by_paint_color`, `by_seller_type` | theo từng thuộc tính |
| `correlation` | hệ số tương quan: giá – năm 0,45; giá – số dặm −0,52 |

### Bước 5. Huấn luyện mô hình bằng Spark MLlib (`train`), file [spark/train_model.py](../spark/train_model.py)
- **Đặc trưng:**
  - 12 cột phân loại: hãng, dòng xe (giữ 400 dòng phổ biến nhất, còn lại là "other"), tình trạng, số xi-lanh, nhiên liệu, giấy tờ, hộp số, dẫn động, kiểu dáng, màu, bang, người bán.
  - 2 cột số: năm, số dặm.
- **Pipeline:** `StringIndexer` → `OneHotEncoder` → `VectorAssembler` → mô hình hồi quy.
- **Nhãn:** `log(1 + giá)`, vì phân phối giá lệch phải nhiều. Khi đánh giá thì đổi lại sang USD.
- **Chia dữ liệu:** 80% train, 20% test (seed 42).

| Thuật toán | R² | MAE | RMSE | Thời gian train |
|---|---|---|---|---|
| **Gradient-Boosted Trees** (được chọn) | **0,742** | $4.385 | $7.818 | 114 giây |
| Random Forest | 0,730 | $4.430 | $7.995 | 284 giây |
| Linear Regression | 0,702 | $4.332 | $8.400 | 4 giây |

- Mô hình tốt nhất được lưu thành `PipelineModel` tại `/carsales/models/best_model`; web dùng nó để định giá.
- **Thuộc tính quan trọng nhất** (theo GBT): năm sản xuất 22%, hãng 16%, số dặm 14%, dòng xe 10%, kiểu dáng 9%.
- **Thí nghiệm độ ổn định** ([spark/evaluate_seeds.py](../spark/evaluate_seeds.py)): huấn luyện lại với 5 cách chia dữ liệu (seed 1, 7, 42, 123, 2024).
  - R² của GBT là **0,742 ± 0,011** (dao động từ 0,727 đến 0,758). GBT tốt nhất ở 4/5 lần.
  - Kết luận: **báo cáo R² ≈ 0,74 ± 0,01**, đừng nêu một con số duy nhất.

### Bước 6 (đi kèm). Web app, thư mục [web/](../web/)
- **Backend** [web/server.py](../web/server.py) (FastAPI):
  - Khi khởi động, dùng Spark đọc toàn bộ kết quả trên HDFS vào bộ nhớ (khoảng 20–50 giây), nhờ đó các trang trả lời trong vài mili giây.
  - Khi định giá, gọi `PipelineModel.transform()` trên 12 mức số dặm cùng lúc để vẽ đường giá.
  - Trang Cụm Hadoop lấy số liệu trực tiếp từ REST API của NameNode (JMX, WebHDFS) và ResourceManager.
- **Frontend** [web/static/](../web/static/): HTML, CSS và JavaScript thuần, biểu đồ SVG tự vẽ, không dùng thư viện ngoài.
- **Tài liệu API tự sinh:** http://localhost:8080/docs.

| API | Chức năng |
|---|---|
| `GET /api/health` | trạng thái nạp dữ liệu (loading / ready / empty / error) |
| `POST /api/reload` | nạp lại dữ liệu từ HDFS (sau khi chạy lại pipeline) |
| `GET /api/analytics` | toàn bộ bảng Spark SQL |
| `GET /api/mapreduce` | kết quả 2 job MapReduce |
| `GET /api/model` | chỉ số mô hình, feature importance, mẫu dự đoán, thí nghiệm seed |
| `GET /api/options`, `GET /api/profile` | danh sách giá trị cho form, cấu hình phổ biến của một dòng xe |
| `POST /api/predict` | định giá xe |
| `GET /api/cluster` | trạng thái HDFS và YARN |

---

## 4. Cài đặt và chạy

### 4.1 Yêu cầu máy
- Windows 10/11 (hoặc macOS/Linux), **RAM ≥ 16 GB** (cho Docker 9–10 GB), ổ đĩa trống khoảng 15 GB.
- Docker Desktop, Git, Python 3 (chỉ để chạy script tải dữ liệu).

### 4.2 Cài đặt lần đầu (khoảng 40 phút, phần lớn là chờ)
1. **Cài Docker Desktop:** https://www.docker.com/products/docker-desktop/. Chọn *Use WSL 2*, cài xong **khởi động lại máy**.
   Nếu Docker báo *"WSL is not installed"*, mở PowerShell với quyền Admin, chạy `wsl --install --no-distribution` rồi khởi động lại.
2. **Cấp RAM cho Docker (Windows):** tạo file `C:\Users\<tên bạn>\.wslconfig`:
   ```ini
   [wsl2]
   memory=10GB
   processors=6
   ```
   Chạy `wsl --shutdown`, sau đó mở lại Docker Desktop.
3. **Lấy code:**
   ```bash
   git clone https://github.com/NMNBen/BigData.git car-sales-hadoop
   cd car-sales-hadoop
   ```
4. **Build và bật cụm** (lần đầu mất 10–20 phút vì phải tải Hadoop và Spark):
   ```bash
   docker compose up -d --build
   docker compose ps          # chờ dòng master hiện "(healthy)"
   ```
5. **Tải dữ liệu** (khoảng 1,2 GB):
   ```bash
   python scripts/download_data.py
   ```
   Để chạy thử nhanh không cần tải: `python scripts/generate_sample_data.py --rows 200000` sinh dữ liệu giả cùng cấu trúc.
6. **Chạy pipeline** (khoảng 25 phút):
   ```bash
   docker compose exec client bash scripts/run_pipeline.sh all
   ```
7. **Mở web:** http://localhost:8080. Chấm tròn góc dưới bên trái chuyển xanh, "Đã kết nối · dữ liệu sẵn sàng", là xong.

### 4.3 Dùng hằng ngày
| Việc | Lệnh |
|---|---|
| Bật cụm (sau khi tắt máy) | Mở Docker Desktop → `docker compose up -d`. **Không cần chạy lại pipeline**, dữ liệu HDFS vẫn còn trong volume |
| Tắt cụm | `docker compose down` (giữ dữ liệu) |
| Xóa sạch làm lại từ đầu | `docker compose down -v` (**mất hết dữ liệu HDFS**, phải chạy lại pipeline) |
| Vào máy client để gõ lệnh Hadoop | `docker compose exec client bash` |
| Xem log web | `docker compose logs web --tail 50` |
| Sửa code Python hoặc web xong | `docker compose restart web` (code được mount, không cần build lại) |
| Sửa code Java xong | `docker compose up -d --build` |
| Chạy lại một bước | `docker compose exec client bash scripts/run_pipeline.sh etl` (hoặc `mapreduce`, `analytics`, `train`) rồi bấm **Tải lại dữ liệu** trên web |
| Train nhanh để thử | `... run_pipeline.sh train --sample 0.3 --models lr,gbt` |

> **Windows + Git Bash:** nếu `docker` báo không tìm thấy lệnh, thêm Docker vào PATH:
> `export PATH="$LOCALAPPDATA/Programs/DockerDesktop/resources/bin:$PATH"`. Hoặc dùng PowerShell.

### 4.4 Làm việc nhóm với Git
```bash
git pull                                  # lấy code mới nhất trước khi sửa
git add -A && git commit -m "mô tả ngắn" && git push
```
Không commit file `data/*.csv`; `.gitignore` đã chặn sẵn.

---

## 5. Hướng dẫn sử dụng web

Địa chỉ: **http://localhost:8080**

Các thành phần chung:
- **Thanh trái** chia 3 nhóm: Phân tích, Dự đoán, Hệ thống. Trên điện thoại, bấm ☰ để mở.
- **Chấm trạng thái** góc dưới bên trái: xanh là sẵn sàng, vàng là đang nạp dữ liệu, đỏ là lỗi.
- **Góc trên bên phải:**
  - Thời điểm nạp dữ liệu.
  - Nút **Tải lại dữ liệu**: dùng sau khi chạy lại pipeline.
  - Nút 🌙/☀️ đổi giao diện sáng/tối.
- **Mọi biểu đồ:**
  - Đưa chuột (hoặc Tab bằng bàn phím) vào cột hay điểm để xem số liệu chi tiết.
  - Nút **Xem bảng** để xem dữ liệu dạng bảng.

### 5.1 Tổng quan
Con số chính (số tin đã phân tích), 5 chỉ số nhanh, sơ đồ 5 bước xử lý, top 10 hãng, đường mất giá theo tuổi xe, số tin còn lại qua các bước ETL, và so sánh giá xe của đại lý với chủ xe tự bán.

### 5.2 Thị trường xe (5 tab)
![Thị trường xe](images/thi-truong.png)

| Tab | Xem gì | Tương tác |
|---|---|---|
| Hãng xe | Xếp hạng hãng, top 15 dòng xe, **ma trận giá hãng × kiểu dáng** | chọn chỉ số (số tin, giá trung vị, giá TB) và số hãng |
| Năm & khấu hao | Giá theo đời xe, số tin theo đời xe, **đường khấu hao của một hãng** so với các hãng khác | chọn hãng cần làm nổi bật |
| Đặc điểm xe | Giá và số tin theo tình trạng, nhiên liệu, kiểu dáng, hộp số… | chọn thuộc tính |
| Khu vực | **Bản đồ 51 bang** dạng ô, top 10 bang | chọn số tin hoặc giá TB |
| Phân phối giá | Histogram giá (có vạch trung vị), giá theo số dặm | |

Màu trên ma trận và bản đồ được chia thành 7 bậc theo phân vị: mỗi bậc màu chứa khoảng 1/7 số ô, để một vài giá trị quá cao không làm cả bản đồ nhạt màu.

![Bản đồ bang, giao diện tối](images/khu-vuc-dark.png)

### 5.3 Kết quả MapReduce
![Kết quả MapReduce](images/mapreduce.png)
- Khung giải thích ngắn 2 job.
- **PriceStatsJob:** chọn *chiều thống kê* (chính là key của Mapper), *chỉ số* (số tin, giá TB, min, max) và *số dòng*. Dữ liệu đọc thẳng từ thư mục đầu ra của Reducer trên HDFS.
- **TopModelsJob:** chọn hãng để xem top 10 dòng xe và tỷ lệ của từng dòng trong hãng.

### 5.4 Định giá xe (trang chính để demo)
![Định giá xe](images/du-doan.png)

1. Chọn **Hãng xe**, rồi **Dòng xe**. Danh sách dòng xe đổi theo hãng, số trong ngoặc là số tin rao có trong dữ liệu.
   Khi đổi hãng hoặc dòng, form **tự điền** kiểu dáng, số xi-lanh, nhiên liệu, hộp số và dẫn động phổ biến nhất của dòng đó (có dòng thông báo màu xanh). Bạn vẫn sửa lại được.
2. Nhập **Năm sản xuất** và **Số dặm**. Nhập sai (ví dụ số dặm 999999) sẽ báo lỗi đỏ ngay dưới ô.
3. Chọn tình trạng, giấy tờ, màu, bang, người bán, rồi bấm **Định giá xe**. Kết quả có sau 1–3 giây.
4. Kết quả gồm:
   - **Giá dự đoán** và khoảng hợp lý (± MAE của mô hình).
   - Huy hiệu tên mô hình. Huy hiệu vàng xuất hiện nếu dòng xe ít dữ liệu và mô hình phải dùng nhóm "Dòng xe khác".
   - **Đường giá theo số dặm:** giữ nguyên mọi thông tin, chỉ đổi số dặm. Chấm đen là xe của bạn. Mô hình cây chia theo ngưỡng nên đường có thể gấp khúc; đây là hành vi bình thường.
   - **So với tin rao tương tự:** các tin cùng hãng, cùng dòng, đời ±1 năm. Vạch xanh là khoảng giá của 50% tin ở giữa (P25–P75), kèm 6 tin có số dặm gần nhất.
   - **Lịch sử định giá** trong phiên, để so sánh nhiều cấu hình.
5. Sửa form sau khi đã có kết quả thì kết quả cũ bị làm mờ, kèm nhắc "bấm Định giá để cập nhật".

### 5.5 Mô hình học máy
![Mô hình học máy](images/mo-hinh.png)
Bảng so sánh 3 thuật toán, biểu đồ R² và MAE, **độ ổn định qua 5 seed**, mức độ quan trọng của thuộc tính, và biểu đồ giá thật so với giá dự đoán (điểm càng gần đường chéo càng đúng).

### 5.6 Cụm Hadoop
![Cụm Hadoop](images/cum-hadoop.png)
Trạng thái HDFS và YARN, bảng DataNode và NodeManager, dung lượng các thư mục dự án trên HDFS, 20 ứng dụng YARN gần nhất và link sang giao diện gốc của Hadoop. Tự làm mới mỗi 15 giây.

---

## 6. Kịch bản demo (~15 phút)

### 6.1 Chuẩn bị trước buổi demo (làm trước ít nhất 30 phút)
- [ ] Cắm sạc laptop, tắt các ứng dụng nặng (Chrome nhiều tab, game…).
- [ ] Mở Docker Desktop → `docker compose up -d` → `docker compose ps`: 5 container đều Up, master **healthy**.
- [ ] Mở http://localhost:8080: chấm trạng thái **xanh**.
- [ ] Mở sẵn các tab: web 8080, HDFS UI http://localhost:9870, YARN UI http://localhost:8088, JobHistory http://localhost:19888.
- [ ] Mở sẵn 1 cửa sổ terminal: `docker compose exec client bash`.
- [ ] Mở sẵn VS Code với các file `PriceStatsJob.java`, `etl_clean.py`, `train_model.py`.
- [ ] **Không** chạy `docker compose down -v` trước demo, vì lệnh này xóa hết dữ liệu.

> Không nên chạy lại toàn bộ pipeline trong lúc demo (mất 25 phút). Thay vào đó, **chạy trực tiếp 1 job MapReduce** (khoảng 1 phút) và cho xem kết quả có sẵn của các bước khác.

### 6.2 Trình tự demo
Cột "Người" theo phân công gợi ý ở mục 8.

| # | Người | Thời gian | Làm gì | Nói gì |
|---|---|---|---|---|
| 1 | TV1 | 1' | Mở trang **Tổng quan** | Bài toán, bộ dữ liệu 295 nghìn tin, 5 bước xử lý (chỉ vào sơ đồ) |
| 2 | TV1 | 2' | Trang **Cụm Hadoop**, sau đó tab **9870** → Datanodes | Cụm 3 node: master và 2 worker; replication 2, block 128 MB |
| 3 | TV1 | 1' | Terminal: `hdfs fsck /carsales/raw/vehicles.csv -files -blocks -locations` | File 1,2 GB được chia thành 9 block, mỗi block nằm trên cả worker1 và worker2 |
| 4 | TV3 | 2' | Trang Tổng quan, mục *Dữ liệu qua từng bước làm sạch*; mở `etl_clean.py` | Lọc giá ảo, ngoại lai, tin trùng: 295.451 → 175.211. CSV multiline không chia nhỏ được. Gộp tên `f150`/`f-150` |
| 5 | TV2 | 3' | Terminal: chạy 1 job MapReduce (lệnh bên dưới, khoảng 30 giây), mở tab **8088** xem job chạy | Mapper → Combiner → 2 Reducer, `PriceStatsWritable` |
| 6 | TV2 | 1' | Tab **19888** → job vừa chạy → Counters | Với 2 chiều: Map output 350.422 bản ghi (= 175.211 × 2), Combiner giảm còn khoảng 700, tức gần 500 lần; 8/8 map task data-local |
| 7 | TV2 | 1' | Trang **Kết quả MapReduce**: đổi chiều sang "Bang", rồi chọn hãng Toyota ở TopModelsJob | Kết quả đầu ra của Reducer được hiển thị trực tiếp |
| 8 | TV3 | 2' | Trang **Thị trường xe**: ma trận hãng × kiểu dáng, tab Năm & khấu hao (chọn Toyota), tab Khu vực | Spark SQL với ~20 truy vấn. Insight: xe mất ~50% giá trong 5 năm đầu; đại lý bán đắt gấp đôi chủ xe |
| 9 | TV4 | 1' | Trang **Mô hình học máy** | 3 thuật toán, GBT tốt nhất, R² ≈ 0,74 ± 0,01 qua 5 seed; năm sản xuất là yếu tố quan trọng nhất |
| 10 | TV4 | 2' | Trang **Định giá xe**: Ford → F-150, đời 2018, 60.000 dặm, Rất tốt, Đại lý → **Định giá**. Sau đó đổi năm thành 2012 → định giá lại; xem lịch sử | Kết quả hiện tại (tham khảo): 2018 ≈ **$30.400**, 2012 ≈ **$15.000**. Chỉ vào đường giá theo số dặm và khoảng giá thị trường |
| 11 | Cả nhóm | — | Hỏi đáp | Xem mục 7 |

**Lệnh cho bước 5** (gõ trong `docker compose exec client bash`):
```bash
hadoop jar /opt/jobs/carsales-mr.jar                       # liệt kê các job trong jar
hdfs dfs -rm -r -f /tmp/demo_brand
hadoop jar /opt/jobs/carsales-mr.jar pricestats /carsales/clean/tsv /tmp/demo_brand manufacturer,state
hdfs dfs -cat /tmp/demo_brand/part-r-* | sort -t$'\t' -k3,3nr | head
```

**Phần thêm nếu còn thời gian (khả năng chịu lỗi):**
```bash
docker compose stop worker2        # tắt 1 worker
```
- Dữ liệu **vẫn đọc được ngay** nhờ bản sao trên worker1 (thử `hdfs dfs -cat /carsales/mr/top_models/part-r-* | head`).
- Sau khoảng 10 phút không nhận được heartbeat, NameNode và ResourceManager đánh dấu worker2 là node chết. Trang Cụm Hadoop báo "HDFS/YARN có sự cố", và các block chuyển sang *under-replicated* vì chỉ còn 1 bản sao.
- Bật lại bằng `docker compose start worker2`.

### 6.3 Mẹo khi demo
- Phóng to trình duyệt lên 110–125% để người xem dễ nhìn.
- Giao diện tối nhìn đẹp trên máy chiếu tối; giao diện sáng hợp với phòng sáng.
- Nếu web hiện vòng xoay "Đang nạp dữ liệu từ HDFS", chờ khoảng 30 giây, trang sẽ tự cập nhật.

---

## 7. Câu hỏi giảng viên có thể hỏi

**Tại sao dùng Docker mà không cài Hadoop thật?**
Để cả 4 thành viên có môi trường giống hệt nhau, dựng được cụm nhiều node trên 1 laptop, và bật hoặc tắt bằng 1 lệnh. Các tiến trình bên trong (NameNode, DataNode, ResourceManager, NodeManager) là Hadoop thật, giao tiếp với nhau qua mạng giống cụm thật.

**Vì sao replication = 2 chứ không phải 3 (mặc định)?**
Cụm chỉ có 2 DataNode. Replication 3 thì luôn thiếu 1 bản sao và mọi block đều ở trạng thái under-replicated.

**Combiner là gì, khi nào được dùng?**
Combiner là "reducer thu nhỏ" chạy ngay trên node của mapper để gộp dữ liệu trước khi gửi qua mạng (shuffle). Chỉ dùng được khi phép gộp có tính giao hoán và kết hợp (cộng, min, max). Ví dụ trong đồ án: 2,8 triệu bản ghi giảm còn 4.531 trước khi shuffle. Riêng trung bình thì không gộp trực tiếp được, nên phải mang theo `(sum, count)`.

**Vì sao cần `PriceStatsWritable`?**
Hadoop truyền dữ liệu giữa các node dưới dạng nhị phân, nên mọi kiểu dữ liệu phải cài interface `Writable` (`write` và `readFields`). Một giá trị cần chứa 4 số count/sum/min/max nên nhóm tự định nghĩa kiểu này.

**2 reducer chia việc thế nào?**
Mặc định `HashPartitioner`: `hash(key) % 2` quyết định key đi về reducer nào. Vì vậy đầu ra có 2 file `part-r-00000` và `part-r-00001`.

**Data-local là gì?**
YARN ưu tiên chạy map task trên chính node đang giữ block dữ liệu, để "đưa tính toán đến dữ liệu" thay vì chuyển dữ liệu qua mạng. Trong lần chạy gần nhất, cả 8/8 map task đều data-local.

**Đã có Spark sao còn dùng MapReduce?**
MapReduce minh họa rõ mô hình lập trình Map → Shuffle → Reduce (Ch.3) và chạy tốt các phép thống kê đọc dữ liệu một lượt. Spark giữ dữ liệu trong bộ nhớ nên hợp với các tác vụ lặp nhiều lần như học máy và với truy vấn SQL linh hoạt. Đồ án dùng mỗi công cụ cho việc nó làm tốt.

**Vì sao dự đoán log(giá) mà không dự đoán giá trực tiếp?**
Giá lệch phải nhiều: đa số xe dưới $20 nghìn, một ít xe tới $150 nghìn. Lấy log làm phân phối cân hơn, mô hình học tốt hơn và sai số được tính theo tỷ lệ thay vì tuyệt đối.

**R² = 0,74 nghĩa là gì, có tốt không?**
Mô hình giải thích được khoảng 74% sự biến động của giá. Với dữ liệu tin rao (giá do người bán tự đặt, thiếu thông tin như phiên bản, option, lịch sử tai nạn), đây là mức hợp lý. Sai số trung bình khoảng $4.400 mỗi xe. Nhóm đã chạy 5 seed để chứng minh con số ổn định: 0,742 ± 0,011.

**Vì sao chọn GBT dù Linear Regression có MAE thấp hơn?**
Tiêu chí chọn là R²: GBT tốt nhất ở 4/5 lần chia dữ liệu. LR đoán xe phổ thông tốt (MAE thấp) nhưng sai nhiều với xe đắt, nên RMSE cao hơn và R² thấp hơn.

**Web lấy dữ liệu từ đâu?**
Backend FastAPI dùng Spark đọc trực tiếp kết quả trên HDFS (Parquet, TSV của MapReduce, mô hình MLlib) rồi giữ trong bộ nhớ. Dự đoán chạy `PipelineModel` của Spark MLlib, tức chính mô hình đã huấn luyện. Trang Cụm Hadoop gọi REST API (JMX) của NameNode và ResourceManager.

**Nếu một node bị hỏng?**
HDFS vẫn đọc được nhờ bản sao trên node còn lại. YARN chạy lại task trên node khác. Có thể demo bằng `docker compose stop worker2` (mục 6.2).

---

## 8. Phân công gợi ý và mỗi người cần nắm

| Thành viên | Phụ trách | File cần đọc kỹ | Phải giải thích được |
|---|---|---|---|
| TV1 | Hạ tầng cụm, HDFS, YARN | `docker-compose.yml`, `docker/entrypoint.sh`, `docker/hadoop-conf/*.xml`, `scripts/run_pipeline.sh` | vai trò từng daemon, block và replication, fsck, safe mode, DRF, Snappy |
| TV2 | MapReduce Java | `mapreduce/src/.../PriceStatsJob.java`, `PriceStatsWritable.java`, `TopModelsJob.java`, `CarRecord.java` | Mapper, Combiner, Reducer, Writable, Counters, Partitioner, data locality |
| TV3 | Spark ETL và Spark SQL, trang phân tích | `spark/etl_clean.py`, `spark/analytics.py`, `spark/common.py` | các bước làm sạch, multiline CSV, Parquet và TSV, transformation và action, các insight |
| TV4 | Học máy và trang định giá | `spark/train_model.py`, `spark/evaluate_seeds.py`, `web/server.py` | pipeline MLlib, one-hot, log(giá), 3 thuật toán, R², MAE, RMSE, thí nghiệm seed |

---

## 9. Xử lý sự cố

| Hiện tượng | Cách xử lý |
|---|---|
| `docker: command not found` (Git Bash) | thêm PATH như mục 4.3 hoặc dùng PowerShell |
| `failed to connect to the docker API` | Docker Desktop chưa bật; mở Docker Desktop, chờ biểu tượng cá voi đứng yên |
| `master` không lên `healthy` | `docker compose logs master`; nếu hỏng nặng: `docker compose down -v` rồi chạy lại từ bước 4 (mất dữ liệu) |
| Job Spark/MapReduce đứng mãi ở `ACCEPTED` | cụm thiếu RAM: `docker compose stop web` khi chạy pipeline, hoặc tăng `memory` trong `.wslconfig` |
| Lỗi `bash\r: No such file or directory` | file `.sh` bị đổi sang CRLF; trong VS Code bấm góc dưới phải `CRLF` → `LF`, lưu lại |
| Web báo "Chưa có kết quả phân tích trên HDFS" | chưa chạy pipeline; chạy `run_pipeline.sh all` rồi bấm **Tải lại dữ liệu** |
| Web báo "Đang nạp dữ liệu" rất lâu (> 2 phút) | `docker compose logs web --tail 50` để xem lỗi; thử `docker compose restart web` |
| Định giá báo "Giá trị … không hợp lệ" | giá trị không có trong dữ liệu huấn luyện; chọn lại trong danh sách |
| Cổng 8080 bị chiếm | sửa `"8080:8080"` thành `"8081:8080"` trong `docker-compose.yml` rồi mở http://localhost:8081 |

---

## 10. Hạn chế và hướng phát triển

**Hạn chế**
- Cụm chạy trên 1 máy (Docker), nên chưa đo được hiệu năng phân tán thật giữa nhiều máy vật lý.
- Giá là **giá rao bán** do người đăng tự đặt, không phải giá giao dịch thực tế; dữ liệu Craigslist vẫn còn nhiễu.
- Thiếu thông tin quan trọng như phiên bản (trim), option, lịch sử tai nạn, nên R² khó vượt khoảng 0,8.
- Đường giá theo số dặm của mô hình cây có chỗ gấp khúc, chưa đảm bảo "càng đi nhiều càng rẻ".

**Hướng phát triển**
- Tinh chỉnh siêu tham số bằng `CrossValidator` của MLlib và thêm ràng buộc đơn điệu cho số dặm.
- Trích thông tin từ cột mô tả (`description`), ví dụ "one owner" hay "accident", bằng xử lý ngôn ngữ.
- Cập nhật dữ liệu định kỳ (lập lịch chạy pipeline) và so sánh giá theo thời gian.
- Triển khai trên nhiều máy thật hoặc trên cloud (Dataproc, EMR).

---

## Phụ lục A. Cấu trúc thư mục
```
car-sales-hadoop/
├── docker-compose.yml        cụm 5 container
├── docker/                   Dockerfile, cấu hình Hadoop/Spark, entrypoint theo vai trò
├── mapreduce/                2 job MapReduce Java (Maven)
├── spark/                    etl_clean.py · analytics.py · train_model.py · evaluate_seeds.py · common.py
├── scripts/                  run_pipeline.sh · download_data.py · generate_sample_data.py
├── web/                      server.py (FastAPI) · static/ (giao diện) · streamlit_app.py (bản cũ, dự phòng)
├── data/                     vehicles.csv (tải về, không có trên git)
└── docs/                     tài liệu này + ảnh chụp màn hình
```

## Phụ lục B. Các thư mục trên HDFS
| Đường dẫn | Nội dung | Ghi bởi |
|---|---|---|
| `/carsales/raw` | CSV gốc (1,2 GB) | bước 1 |
| `/carsales/clean/parquet` | dữ liệu sạch, Parquet | bước 2 |
| `/carsales/clean/tsv` | dữ liệu sạch, TSV (8 file) | bước 2 |
| `/carsales/mr/price_stats`, `/carsales/mr/top_models` | đầu ra Reducer | bước 3 |
| `/carsales/analytics/*` | khoảng 20 bảng phân tích | bước 2 (etl_report) và bước 4 |
| `/carsales/models/*` | mô hình tốt nhất, chỉ số, feature importance, danh sách giá trị cho form | bước 5 |
| `/carsales/experiments/seed_eval` | kết quả thí nghiệm 5 seed | `evaluate_seeds.py` |
| `/spark/spark-libs.jar` | thư viện Spark đóng gói sẵn cho YARN | lần chạy Spark đầu tiên |

## Phụ lục C. Lệnh Hadoop hay dùng (trong `docker compose exec client bash`)
```bash
hdfs dfsadmin -report                         # tình trạng các DataNode, dung lượng
hdfs dfs -ls -R /carsales | head -30          # cây thư mục dự án
hdfs dfs -du -h /carsales                     # dung lượng từng thư mục
hdfs fsck /carsales -files -blocks | tail     # sức khỏe toàn bộ dữ liệu
hdfs dfsadmin -safemode get                   # có đang ở safe mode không
yarn node -list                               # các NodeManager
yarn application -list -appStates ALL | head  # các ứng dụng đã chạy
mapred job -list all                          # các job MapReduce
```
