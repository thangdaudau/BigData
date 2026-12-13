# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Hệ thống phát hiện gian lận thẻ theo kiến trúc Lambda (đồ án môn Big Data). Thiết kế chi tiết nằm ở `notes/summary.md`; comment trong code trỏ tới mục của file này (vd "mục 3.4"). Code, comment, tài liệu viết bằng tiếng Việt.

## Lệnh

```bash
uv sync --all-groups
uv run ruff check . && uv run ruff format --check . && uv run pyright && uv run pytest   # giống CI
uv run pytest tests/test_orchestrator.py::test_closed_through           # một test
```

- Python cố định 3.10 (khớp Python trong image Spark). `pymongo`, `numpy` trong `pyproject.toml` phải cùng phiên bản với `docker/spark/requirements.txt`.
- Pyright chạy `strict`, `pythonPlatform = "Linux"`: annotate đủ kiểu ngay khi viết.
- Test dùng Spark (fixture `spark` trong `tests/conftest.py`) chỉ chạy trên Linux/WSL, vì `config.use_utc()` gọi `time.tzset` mà Windows không có.
- Test `-m integration` bị loại mặc định; cần MongoDB đang chạy, `LAKE_URI=file:///...` và `MONGO_DB` riêng:
  `LAKE_URI=file:///tmp/lake MONGO_DB=fraud_it uv run pytest -m integration -s` (≈ 7,5 phút).
- Windows: venv là `.venv` trong dự án, lệnh viết bằng PowerShell; cách nạp `.env` vào phiên PowerShell có trong `README.md`.

## Môi trường

- **Local (chỉ để test)**: `docker-compose.yml` (Kafka KRaft, Spark master + worker, MinIO thay S3, MongoDB). Biến môi trường dev nằm trong `.env` (mẫu `.env.example`). `./src` được mount vào container Spark tại `/opt/spark/apps/src` (`PYTHONPATH`), nên sửa code không cần build lại image.
- **AWS (chạy thật)**: Terraform trong `aws/`, cụm k3s trên EC2, S3 làm Data Lake; đang dựng, xem `notes/summary.md` mục 5. Manifest Kubernetes trong `kubernetes/` (Strimzi, MongoDB operator, Spark Operator), triển khai bằng Argo CD từ git (`kubernetes/README.md`); `python kubernetes/check.py` kiểm tra manifest (kubeconform + kube-linter). Image chung `docker/spark/Dockerfile` (build từ thư mục gốc) chứa sẵn `src/`, đẩy lên Docker Hub. Trong cụm, bộ điều phối tạo SparkApplication thay cho spark-submit (`orchestrator/sparkapp.py`, bật khi có `SPARK_IMAGE`).
- Code chỉ đọc địa chỉ và thông tin xác thực từ biến môi trường (`config.py`). Đổi môi trường là đổi file biến, không ghi cứng hostname của compose. `S3_ENDPOINT` và `S3_PATH_STYLE=true` chỉ đặt cho MinIO; trên AWS quyền S3 lấy từ IAM role của EC2.

## Kiến trúc

Luồng dữ liệu: `data/prepared/{A,B}/day=.../data.parquet` → bộ phát lại → Kafka (`tx_a`, `tx_b`, `fraud_feedbacks`) → Data Lake bronze/silver/gold (Parquet, gốc `LAKE_URI`) và MongoDB (Serving Layer).

- **Hai nguồn**: A sinh bằng `sources/A_generator.py`, B lấy phần thô của bộ dữ liệu ngoài qua `sources/B_preparer.py`. Kịch bản: một ngân hàng, hai hệ thống xử lý thẻ. Chỉ trường thô đi vào hệ thống; mọi đặc trưng do pipeline tính.
- **Thời gian mô phỏng**: 183 ngày (2018-04-01 → 2018-09-30) nén theo hệ số `REPLAY_ALPHA`. Giá trị này phải giống nhau ở bộ phát lại và mọi job Spark, vì nó quyết định ngưỡng trễ `LATE_EVENT` và TTL của `scored_transactions`. Ngày được đánh chỉ số từ 0 (`sim_day`, `day_index`, `day_end` trong `config.py`). Nhãn gian lận đến trễ 7 ngày (`LABEL_DELAY_DAYS`).
- **Đóng ngày theo mốc của bronze**: truy vấn bronze của `tx_a`, `tx_b` (`jobs/bronze.py`) đo thời điểm giao dịch nhỏ nhất của mỗi micro-batch bằng `observe`, rồi ghi vào `meta` (`_id: "watermark"`) bằng `$max`. `orchestrator/__main__.py` coi ngày D đã đóng khi mốc của cả hai topic vượt `day_end(D) + LATE_EVENT`; topic nhãn không tham gia. Bộ phát lại không gửi gì thêm ngoài sự kiện. `daily.py` của ngày D đếm giao dịch của ngày D − 1 vào bronze sau khi ngày đó đã đóng (`n_late`).
- **Speed Layer** (`jobs/stream.py` = 3 truy vấn bronze + `jobs/speed.py` trong cùng một driver): chấm điểm từng giao dịch, ghi `scored_transactions` và tổng hợp theo giờ `customer_hourly_speed`.
- **Batch Layer**: orchestrator `spark-submit jobs/daily.py --day D` cho từng ngày đã đóng (bronze → silver/quarantine → tổng hợp giờ → đặc trưng gold → so lệch với Speed Layer → thống kê → đặt `T_batch` rồi dọn dữ liệu cũ), và chạy song song `jobs/train.py` mỗi 7 ngày kể từ ngày 27.
- **Hợp nhất Batch/Speed**: `T_batch` (ngày mới nhất batch đã xong, trong `meta`) là ranh giới. Speed lấy tổng hợp giờ của ngày ≤ `T_batch` từ `customer_hourly_batch`, phần sau từ `customer_hourly_speed` (mỗi ngày mô phỏng một collection, tên `<tên>_<ngày>`, dọn bằng cách xóa nguyên collection). Batch và Speed dùng chung `features.py`, `normalize.py`, `schema.py`; `daily.py` đo `feature_mismatch_rate` giữa hai bên.
- **Chạy lại được ở mọi thành phần**: producer làm tiếp từ file trạng thái của nó (`--state`, không đụng tới Mongo), truy vấn streaming có checkpoint trên Data Lake, orchestrator làm tiếp từ `T_batch`. Ghi Mongo phải giữ tính chạy lại không trùng: upsert theo `_id`, `$max` cho mốc và `T_batch`, `$inc` của Speed Layer có chặn theo `last_batch_id` của micro-batch.
- Bronze là Parquet thường qua file sink (không Delta, không compaction), phân vùng theo `day`; đọc từ thư mục gốc rồi lọc `day`.
- `dashboard/app.py`: Streamlit đọc MongoDB (`uv run --group dashboard streamlit run src/fraud_lambda/dashboard/app.py`).

`README.md` là tài liệu chính của repo: thứ tự chạy trên local (chương 7), biến môi trường (chương 5), triển khai AWS và CI/CD (chương 8, 9).
