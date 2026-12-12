# Hệ thống phân tán cảnh báo gian lận thẻ theo kiến trúc Lambda

Thiết kế chi tiết: `notes/summary.md`.

## Thư mục

```
docker-compose.dev.yml  Hạ tầng dev local: Kafka, Spark, MinIO, MongoDB
docker/spark/           Image Spark 4.2.1 (Kafka connector, S3A), dùng cho cả local và AWS
src/fraud_lambda/       Package dùng chung, được mount vào container Spark
  config.py             Đọc cấu hình từ biến môi trường
  schema.py             Khung chung của bảng silver từng nguồn
  normalize.py          Chuẩn hóa nguồn A, B về khung chung
  features.py           Tính đặc trưng
  serving.py            Truy cập MongoDB (Serving Layer, trạng thái điều phối trong meta)
  sources/              Sinh dữ liệu nguồn A, chuẩn bị nguồn B
  replay/               Bộ phát lại theo thời gian nén
  jobs/                 Entrypoint spark-submit
  orchestrator/         Bộ điều phối batch và huấn luyện
  dashboard/            Dashboard Streamlit
tests/                  Kiểm thử
data/raw/               Dữ liệu gốc (nguồn B)
data/prepared/          Dữ liệu đã chuẩn bị theo ngày, đầu vào của bộ phát lại
docs/ notes/ reports/   Học liệu, bản nháp báo cáo, slide
```

## Môi trường

- **Local (dev)**: `docker-compose.dev.yml` dựng toàn bộ hạ tầng để test, biến môi trường trong `.env` (mẫu `.env.example`). MinIO đóng vai S3.
- **AWS**: cụm k3s trên EC2 (`aws/README.md`), S3 làm Data Lake. Hệ thống triển khai bằng Argo CD từ thư mục `kubernetes/`; quy trình triển khai và CI/CD trong `DEPLOY.md`; biến môi trường nằm trong ConfigMap và Secret của cụm.

Code chỉ đọc địa chỉ và thông tin xác thực từ biến môi trường (nhóm "Kết nối của ứng dụng"). Container Spark trong compose được gán địa chỉ nội bộ (`kafka:9092`, `minio:9000`, `mongo:27017`).

## Cài đặt

```bash
cp .env.example .env                                   # điền mật khẩu và KAFKA_CLUSTER_ID
export UV_PROJECT_ENVIRONMENT=~/.venvs/bigdata         # venv nằm ngoài ổ D:
uv sync --all-groups
docker compose -f docker-compose.dev.yml up -d
```

Kiểm tra code: `uv run ruff check .`, `uv run ruff format --check .`, `uv run pyright`, `uv run pytest`.

Thử nghiệm Batch + huấn luyện trên Spark local (cần MongoDB, ≈ 7,5 phút):

```bash
set -a; . ./.env; set +a
LAKE_URI=file:///tmp/lake MONGO_DB=fraud_it uv run pytest -m integration -s
```

### Windows

Trên Windows các lệnh chạy trong PowerShell, khác Linux/WSL ở mấy điểm:

- venv là `.venv` trong thư mục dự án, bỏ dòng `export UV_PROJECT_ENVIRONMENT=...`. `cp .env.example .env` thay bằng `Copy-Item .env.example .env`.
- `set -a; . ./.env; set +a` thay bằng đoạn dưới, chạy đầu mỗi phiên PowerShell. `PYTHONUTF8` để Python ghi được tiếng Việt ra console và file log.

  ```powershell
  Get-Content .env | Where-Object { $_ -match '^[A-Z_]+=' } | ForEach-Object { $k, $v = $_ -split '=', 2; Set-Item "env:$k" $v }
  $env:PYTHONUTF8 = 1
  ```

- Biến môi trường đặt riêng cho một lệnh (`REPLAY_ALPHA=1440 docker compose -f docker-compose.dev.yml up -d`) thay bằng `$env:REPLAY_ALPHA = 1440; docker compose -f docker-compose.dev.yml up -d`. Biến này giữ nguyên đến hết phiên PowerShell.
- Lệnh nhiều dòng nối bằng dấu backtick `` ` `` cuối dòng thay cho `\`.
- Kiểm thử dùng Spark và thử nghiệm integration chỉ chạy trên Linux/WSL (Windows không có `time.tzset`).
- `kafbat-ui` gắn file `%USERPROFILE%\kui\config.yml`. Chưa có file đó thì bật stack không kèm nó: `docker compose -f docker-compose.dev.yml up -d kafka minio minio-init mongo spark-master spark-worker`.

## Chuẩn bị dữ liệu

```bash
uv run python -m fraud_lambda.sources.A_generator   # ≈ 30 giây → data/prepared/A
uv run python -m fraud_lambda.sources.B_preparer    # ≈ 2,5 phút → data/prepared/B
```

Mỗi nguồn ra 183 file `day=YYYY-MM-DD/data.parquet` (nén zstd), xếp theo thời điểm giao dịch, gồm các trường của bản tin cùng cột nhãn (`TX_FRAUD` ở A, `is_fraud` ở B). Bị ngắt thì chạy lại lệnh, script làm tiếp từ chỗ dừng.

## Chạy hệ thống

Hệ số nén `REPLAY_ALPHA` (mặc định 382, cả lượt 183 ngày mô phỏng chạy ≈ 11 giờ 30 phút) phải giống nhau ở bộ phát lại trên host và ở container Spark (`REPLAY_ALPHA=... docker compose -f docker-compose.dev.yml up -d`).

```bash
set -a; . ./.env; set +a
uv run python -m fraud_lambda.replay.producer --create-topics          # 1. tạo topic
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --conf spark.driver.memory=512m \
  --conf spark.executor.memory=512m --conf spark.cores.max=1 \
  /opt/spark/apps/src/fraud_lambda/jobs/stream.py                      # 2. bronze + Speed Layer
docker exec spark-master python3 -m fraud_lambda.orchestrator          # 3. batch hằng ngày, huấn luyện
uv run python -m fraud_lambda.replay.producer [--days N] [--sample F]  # 4. phát lại
uv run --group dashboard streamlit run src/fraud_lambda/dashboard/app.py
```

Bộ phát lại lưu thời gian mô phỏng đã phát vào `data/replay/state.json` (đổi bằng `--state`), các truy vấn streaming có checkpoint trên Data Lake, bộ điều phối làm tiếp từ `T_batch`: dừng thành phần nào thì chạy lại lệnh của thành phần đó.
