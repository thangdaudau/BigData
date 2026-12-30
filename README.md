# Hệ thống phân tán cảnh báo gian lận thẻ theo kiến trúc Lambda

Đồ án môn Big Data. Thiết kế chi tiết (nghiệp vụ, dữ liệu, đặc trưng, kiến trúc, chỉ số đánh giá) nằm ở `notes/summary.md`; README này nói hệ thống gồm những gì, nằm ở đâu trong repo, chạy và triển khai thế nào.

## 1. Giới thiệu

Một ngân hàng có hai hệ thống xử lý thẻ tách rời, A và B. Hệ thống trong repo nhận dòng giao dịch của cả hai, chấm điểm rủi ro gian lận cho từng giao dịch ngay khi nó tới, lưu kết quả và thống kê để điều tra viên xem trên dashboard. Hệ thống chỉ chấm điểm và cảnh báo, không chặn giao dịch.

Trạng thái thật của một giao dịch (gian lận hay hợp lệ) về sau 7 ngày qua một luồng nhãn phản hồi riêng. Nhãn được dùng để huấn luyện lại mô hình mỗi 7 ngày mô phỏng.

Dữ liệu trải 183 ngày mô phỏng (2018-04-01 → 2018-09-30), ≈ 32,7 triệu giao dịch: nguồn A ≈ 17,7 triệu giao dịch do bộ mô phỏng sinh, nguồn B 15 triệu giao dịch lấy từ một bộ dữ liệu tổng hợp công khai. Bộ phát lại nén 183 ngày mô phỏng vào ≈ 11 giờ 30 phút thật (hệ số nén α = 382), tải trung bình ≈ 790 giao dịch/giây.

## 2. Kiến trúc

Kiến trúc Lambda chia xử lý thành ba tầng: **Batch Layer** tính lại chính xác trên dữ liệu lịch sử theo từng lô, **Speed Layer** xử lý dữ liệu mới tức thì, **Serving Layer** lưu kết quả của hai tầng và hợp nhất chúng khi đọc. Sơ đồ luồng dữ liệu ở `notes/summary.md` mục 3.

Luồng dữ liệu: `data/prepared/{A,B}` → bộ phát lại → Kafka (`tx_a`, `tx_b`, `fraud_feedbacks`) → Data Lake (Parquet trên S3, ba vùng bronze/silver/gold) và MongoDB → dashboard.

| Thành phần | Làm gì | Code |
|---|---|---|
| Bộ phát lại | Đóng vai hai hệ thống thẻ và nguồn nhãn: đọc `data/prepared/`, gửi từng sự kiện vào Kafka đúng thời điểm theo thời gian nén | `replay/producer.py` |
| Kafka | Nhận ba luồng sự kiện, mỗi topic 3 partition | — |
| Ghi bronze | 3 truy vấn Spark Structured Streaming chép bản tin nguyên dạng từ Kafka xuống vùng bronze; sau mỗi micro-batch của `tx_a`, `tx_b` ghi mốc (thời điểm giao dịch nhỏ nhất của micro-batch, chỉ tăng) vào MongoDB | `jobs/bronze.py` |
| Speed Layer | Mỗi micro-batch 1 giây: chuẩn hóa, tính đặc trưng, chấm điểm bằng mô hình mới nhất, ghi điểm và tổng hợp theo giờ vào MongoDB | `jobs/speed.py` |
| Ứng dụng streaming | Một driver Spark chạy cả 3 truy vấn ghi bronze và Speed Layer | `jobs/stream.py` |
| Batch Layer, Tác vụ 1 | Với mỗi ngày mô phỏng đã đóng: bronze → silver và quarantine, tổng hợp theo giờ, đặc trưng vùng gold, đo độ lệch đặc trưng với Speed Layer, thống kê, cập nhật `T_batch`, dọn dữ liệu cũ | `jobs/daily.py` |
| Batch Layer, Tác vụ 2 | Mỗi 7 ngày mô phỏng kể từ ngày 27: huấn luyện Random Forest cho từng nguồn, đánh giá, xuất bản mô hình lên vùng gold | `jobs/train.py` |
| Bộ điều phối | Đọc trạng thái trong MongoDB, chạy Tác vụ 1 cho từng ngày đã đóng và Tác vụ 2 song song | `orchestrator/` |
| Serving Layer | MongoDB: điểm, tổng hợp, đặc trưng terminal, thống kê, chỉ số vận hành, trạng thái điều phối (collection `meta`) | `serving.py` |
| Module dùng chung | Khung dữ liệu, chuẩn hóa, đặc trưng; Batch và Speed Layer cùng gọi nên đặc trưng hai bên cùng định nghĩa | `schema.py`, `normalize.py`, `features.py` |
| Dashboard | Streamlit đọc MongoDB | `dashboard/app.py` |

Đường dẫn trong cột Code tính từ `src/fraud_lambda/`. Bốn cơ chế giữ các thành phần khớp nhau:

- **Thời gian mô phỏng**: mọi thành phần quy đổi thời gian thật sang thời gian mô phỏng theo cùng α (`notes/summary.md` mục 2.3).
- **Đóng ngày theo mốc của bronze**: ngày D đóng khi mốc của cả `tx_a` và `tx_b` vượt cuối ngày D cộng ngưỡng trễ; giao dịch đến sau đó được Tác vụ 1 của ngày sau đếm vào `daily_metrics` (mục 3.1).
- **`T_batch`**: ngày mới nhất Batch Layer đã xử lý xong. Speed Layer lấy tổng hợp của các ngày ≤ `T_batch` từ Batch, phần sau từ chính nó (mục 3.4).
- **Chạy lại được**: bộ phát lại làm tiếp từ file tiến độ, truy vấn streaming từ checkpoint trên Data Lake, bộ điều phối từ `T_batch` (mục 3).

## 3. Cấu trúc repo

```text
src/fraud_lambda/        Package Python của hệ thống (bảng ở chương 2), cùng:
  config.py              Đọc biến môi trường; hằng số topic, đồng hồ mô phỏng, đường dẫn Data Lake
  sources/               Sinh dữ liệu nguồn A, chuẩn bị dữ liệu nguồn B
  orchestrator/sparkapp.py  Tạo SparkApplication khi bộ điều phối chạy trong cụm
tests/                   Kiểm thử pytest (chương 6)
data/raw/about.md        Mô tả bộ dữ liệu gốc của nguồn B
docker/spark/            Image chung: Spark 4.2.1, connector Kafka và S3A, thư viện Python, code src/
docker-compose.yml       Hạ tầng chạy thử trên máy local (chương 7)
.env.example             Mẫu biến môi trường cho máy local
aws/                     Terraform dựng hạ tầng AWS (aws/README.md)
kubernetes/              Manifest trên cụm, Argo CD áp từ git (kubernetes/README.md)
.kube-linter.yaml        Quy tắc kiểm tra manifest
.github/workflows/ci.yml CI (chương 9)
notes/summary.md         Thiết kế chi tiết, bản nháp báo cáo
notes/final-run-plan.md  Kế hoạch lượt chạy cuối trên AWS: thiết lập, tình huống lỗi, cách tính chỉ số
tools/                   Script thu số liệu và tính chỉ số của lượt chạy (notes/final-run-plan.md mục 8)
reports/                 Template slide trình bày, kết quả lượt chạy cuối
pyproject.toml, uv.lock  Dependency, cấu hình ruff, pyright, pytest
```

Khi chạy, dữ liệu sinh ra nằm trong `data/` và không vào git: `data/raw/credit_card_fraud.parquet`, `data/prepared/{A,B}/`, `data/replay/state.json`.

## 4. Dữ liệu

| Nguồn | Gốc | Lệnh chuẩn bị | Thời gian |
|---|---|---|---|
| A | Bộ mô phỏng giao dịch [1], quy mô gấp 10 lần mặc định: khách, terminal, ba kịch bản gian lận | `uv run python -m fraud_lambda.sources.A_generator` | ≈ 30 giây |
| B | Bộ dữ liệu CreditTransAct [2]: tải `credit_card_fraud.parquet` về `data/raw/` trước khi chạy lệnh | `uv run python -m fraud_lambda.sources.B_preparer` | ≈ 2,5 phút |

Mỗi lệnh ghi 183 file `data/prepared/<nguồn>/day=YYYY-MM-DD/data.parquet` (nén zstd), mỗi file một ngày mô phỏng, xếp theo thời điểm giao dịch. File gồm các trường của bản tin cùng cột nhãn (`TX_FRAUD` ở A, `is_fraud` ở B); bộ phát lại tách nhãn ra luồng `fraud_feedbacks`. Lệnh bị ngắt thì chạy lại, script làm tiếp từ ngày còn thiếu. Nguồn B chỉ giữ các trường thô, mọi đặc trưng do hệ thống tính (`notes/summary.md` mục 2.2).

## 5. Cấu hình

Code chỉ đọc địa chỉ, thông tin xác thực và tham số từ biến môi trường. Trên máy local, biến nằm trong `.env` (mẫu `.env.example`) và trong mục `environment` của `docker-compose.yml`. Trong cụm, biến nằm trong ConfigMap `fraud-config` và Secret của MongoDB (`kubernetes/README.md` mục "Ứng dụng").

| Biến | Mặc định | Tác dụng |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:29092` | Địa chỉ Kafka |
| `MONGO_URI` | `mongodb://localhost:27017` | Chuỗi kết nối MongoDB |
| `MONGO_DB` | `fraud` | Tên database |
| `LAKE_BUCKET` | `fraud-lake` | Bucket của Data Lake |
| `LAKE_URI` | `s3a://<LAKE_BUCKET>` | Gốc Data Lake; kiểm thử đặt `file:///...` để chạy không cần S3 |
| `S3_ENDPOINT` | không đặt | Địa chỉ dịch vụ S3 khác AWS (MinIO trên máy local) |
| `S3_PATH_STYLE` | `false` | `true` với MinIO |
| `AWS_REGION` | không đặt | Vùng của bucket |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | không đặt | Khóa truy cập S3. Không đặt thì Spark lấy quyền theo chuỗi mặc định của AWS SDK, trên EC2 là IAM role của máy |
| `REPLAY_ALPHA` | `382` | Hệ số nén α. Phải cùng giá trị ở bộ phát lại và mọi job Spark |
| `KAFKA_PARTITIONS` | `3` | Số partition mỗi topic khi bộ phát lại tạo topic (chạy local; trong cụm do Strimzi tạo) |
| `BRONZE_TRIGGER_SECONDS` | max(30, 3600 / α) | Chu kỳ ghi bronze, giây thật |
| `SPEED_TRIGGER` | `1 second` | Chu kỳ micro-batch của Speed Layer |
| `MAX_OFFSETS_PER_TRIGGER` | `20000` | Số bản tin tối đa Speed Layer đọc mỗi micro-batch |
| `TRAIN_FIRST_DAY`, `TEST_DAYS`, `TRAIN_GAP_DAYS` | `27`, `7`, `7` | Ngày huấn luyện đầu tiên, số ngày của tập kiểm tra, khoảng trống giữa tập huấn luyện và tập kiểm tra (`notes/summary.md` mục 3.2). Lượt thử ngắn đặt `8`, `1`, `0` |
| `SPARK_MASTER_URL` | không đặt | Master của Spark; không đặt thì giữ master do spark-submit hoặc Spark Operator truyền |
| `SPARK_SHUFFLE_PARTITIONS` | `8` | `spark.sql.shuffle.partitions` |
| `SPARK_IMAGE` | không đặt | Có thì bộ điều phối tạo SparkApplication với image này; không thì gọi spark-submit |
| `CONFIG_MAP` | `fraud-config` | ConfigMap bộ điều phối gắn vào SparkApplication nó tạo |
| `SPARK_SUBMIT` | `/opt/spark/bin/spark-submit` | Đường dẫn spark-submit của bộ điều phối |
| `SPARK_DRIVER_MEMORY`, `SPARK_EXECUTOR_MEMORY`, `SPARK_CORES_MAX` | `512m`, `512m`, `1` | Tài nguyên của job do bộ điều phối spark-submit |

Biến `MINIO_ROOT_*`, `MONGO_ROOT_*`, `KAFKA_CLUSTER_ID` trong `.env` chỉ dùng cho `docker-compose.yml`.

## 6. Phát triển và kiểm thử

Python cố định 3.10, bằng Python trong image Spark. Dependency quản lý bằng uv; `pymongo`, `numpy`, `kubernetes` trong `pyproject.toml` phải cùng phiên bản với `docker/spark/requirements.txt`.

```bash
cp .env.example .env                                   # điền mật khẩu và KAFKA_CLUSTER_ID
export UV_PROJECT_ENVIRONMENT=~/.venvs/bigdata         # venv nằm ngoài ổ D:
uv sync --all-groups
uv run ruff check . && uv run ruff format --check . && uv run pyright && uv run pytest
```

- **ruff** kiểm tra lỗi và định dạng; **pyright** kiểm tra kiểu ở mức `strict`, nền Linux.
- **pytest** chạy kiểm thử trong `tests/`: sinh và chuẩn bị dữ liệu, bộ phát lại, chuẩn hóa, đặc trưng, huấn luyện, bộ điều phối, chỉ số đo. Kiểm thử dùng Spark (fixture `spark` trong `tests/conftest.py`) chỉ chạy trên Linux/WSL.
- **Kiểm thử integration** chạy Tác vụ 1 cho 29 ngày, Tác vụ 2 ở ngày 27, rồi Speed Layer chấm điểm ngày 28 bằng mô hình vừa huấn luyện, trên Spark local. Cần MongoDB đang chạy, mất ≈ 7,5 phút, bị loại khỏi lần chạy mặc định:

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

- Biến môi trường đặt riêng cho một lệnh (`REPLAY_ALPHA=1440 docker compose up -d`) thay bằng `$env:REPLAY_ALPHA = 1440; docker compose up -d`. Biến này giữ nguyên đến hết phiên PowerShell.
- Lệnh nhiều dòng nối bằng dấu backtick `` ` `` cuối dòng thay cho `\`.
- Kiểm thử dùng Spark và kiểm thử integration không chạy trên Windows (Windows không có `time.tzset`).

## 7. Chạy trên máy local

`docker-compose.yml` dựng toàn bộ hạ tầng để thử hệ thống trên một máy; MinIO đóng vai S3.

| Service | Vai trò | Cổng trên host |
|---|---|---|
| `kafka` | Kafka 3.8.1, một node, chế độ KRaft (không ZooKeeper) | 29092 |
| `kafbat-ui` | Giao diện xem Kafka | 10000 |
| `spark-master`, `spark-worker` | Cụm Spark standalone, image build từ `docker/spark/Dockerfile`; `./src` gắn vào `/opt/spark/apps/src` nên sửa code không cần build lại | 8080, 8081 (Web UI), 7077, 4040–4041 (Web UI của driver) |
| `minio`, `minio-init` | MinIO và lệnh tạo bucket `fraud-lake` | 9000, 9001 (console) |
| `mongo` | MongoDB 7.0.14, một node | 27017 |

Trong compose, container Spark được gán địa chỉ nội bộ (`kafka:9092`, `minio:9000`, `mongo:27017`); lệnh chạy trên host dùng địa chỉ trong `.env`. `kafbat-ui` gắn file `~/kui/config.yml` (`%USERPROFILE%\kui\config.yml` trên Windows); chưa có file đó thì bật stack không kèm nó: `docker compose up -d kafka minio minio-init mongo spark-master spark-worker`.

Thứ tự chạy, sau khi đã chuẩn bị dữ liệu (chương 4) và nạp `.env` vào phiên shell:

```bash
docker compose up -d
uv run python -m fraud_lambda.replay.producer --create-topics          # 1. tạo topic
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --conf spark.driver.memory=512m \
  --conf spark.executor.memory=512m --conf spark.cores.max=1 \
  /opt/spark/apps/src/fraud_lambda/jobs/stream.py                      # 2. ghi bronze + Speed Layer
docker exec spark-master python3 -m fraud_lambda.orchestrator          # 3. Batch Layer
uv run python -m fraud_lambda.replay.producer [--days N] [--sample F]  # 4. phát lại
uv run --group dashboard streamlit run src/fraud_lambda/dashboard/app.py
```

- `REPLAY_ALPHA` của bộ phát lại lấy từ phiên shell, của container Spark lấy khi bật compose (`REPLAY_ALPHA=... docker compose up -d`); hai giá trị phải bằng nhau. Chạy thử đặt α lớn hơn 382 để lượt chạy ngắn lại.
- `--days N` chỉ phát N ngày đầu, `--sample F` chỉ phát giao dịch của tỷ lệ F khách hàng.
- Bộ phát lại lưu mốc T0 (giờ thật và thời gian mô phỏng lúc khởi động lần đầu) cùng thời gian mô phỏng đã phát tới vào `data/replay/state.json` (đổi bằng `--state`). Chạy lại, nó phát dồn các sự kiện đã quá giờ theo T0 rồi theo nhịp thường; phát một lượt mới từ đầu thì xóa file này. Dừng thành phần nào thì chạy lại lệnh của thành phần đó.

### Demo bằng một lệnh (Windows)

`scripts/demo.ps1` chạy hệ thống với 20% khách hàng, bắt đầu từ ngày mô phỏng 63 với mô hình đã huấn luyện sẵn. Biến môi trường nằm trong `scripts/demo.env`; demo không đọc `.env`.

```text
.\scripts\demo.ps1 -Prepare   # một lần: nạp sẵn ngày 0-62, huấn luyện, lưu vào data/demo/snapshot
.\scripts\demo.ps1            # khôi phục bản đã lưu, bật mọi thành phần, mở dashboard, phát lại
.\scripts\demo.ps1 -Stop      # xóa container và volume của demo (Ctrl+C ở cửa sổ demo cũng làm việc này)
```

## 8. Triển khai trên AWS

Hệ thống chạy thật trên cụm k3s (bản Kubernetes gọn nhẹ) gồm 4 máy EC2, Data Lake là một bucket S3; hai máy EC2 ngoài cụm đóng vai hai hệ thống thẻ, phát dữ liệu vào Kafka. Hạ tầng dựng bằng Terraform. Ba nơi tham gia:

- **GitHub** (`thangdaudau/BigData`): code, manifest Kubernetes, CI (GitHub Actions).
- **Docker Hub** (`daudaucsffdd654/fraud-lambda`): image chung của ứng dụng.
- **AWS** (vùng `ap-southeast-1`): 4 máy EC2 của cụm, 2 máy phát và bucket S3.

```text
                 git push / git tag
lập trình viên ─────────────────────▶ GitHub ──(CI: kiểm tra, build)──▶ Docker Hub
                                        │                                  │
                                        │ Argo CD đọc manifest             │ máy trong cụm kéo image
                                        ▼                                  ▼
                               Argo CD ─────────▶ cụm k3s trên EC2 ─────▶ S3, MongoDB
```

**CI** (GitHub Actions) kiểm tra code và tạo image. **CD** là Argo CD, một chương trình chạy trong cụm, kéo manifest từ GitHub về và áp; không thành phần nào bên ngoài cần quyền vào cụm. Terraform chạy tay từ máy cá nhân. Cụm chạy gì (operator, Kafka, MongoDB, Spark, tài nguyên) mô tả ở `kubernetes/README.md`; hạ tầng AWS ở `aws/README.md`.

### 8.1. Chuẩn bị (một lần)

**Công cụ trên máy cá nhân**

| Công cụ | Dùng để |
|---|---|
| AWS CLI, đăng nhập bằng `aws login` | Terraform và mọi lệnh `aws` |
| Session Manager plugin | Vào shell của máy EC2, chuyển tiếp cổng API của cụm về máy cá nhân |
| Terraform | Dựng và xóa hạ tầng (`aws/`) |
| kubectl, Helm | Làm việc với cụm, cài Argo CD |
| Docker | Build image ở máy cá nhân (khi không dùng CI) |
| kubeconform, kube-linter | Kiểm tra manifest (`python kubernetes/check.py`) |

**Hạn mức EC2.** Cụm cần 16 vCPU (4 máy `m7i.xlarge`, mỗi máy 4 vCPU). Tài khoản AWS mới có hạn mức 8 vCPU cho máy on-demand họ A, C, D, H, I, M, R, T, Z (mã hạn mức `L-1216C47A`) và 8 vCPU cho máy spot cùng họ (`L-34B43A08`). Xem và xin nâng hạn mức, AWS thường duyệt trong vài giờ đến vài ngày:

```bash
aws service-quotas get-service-quota --region ap-southeast-1 --service-code ec2 --quota-code L-1216C47A
aws service-quotas request-service-quota-increase --region ap-southeast-1 --service-code ec2 --quota-code L-1216C47A --desired-value 16
```

Hai máy phát (`c7i.large`, mỗi máy 2 vCPU) thuê spot, dùng 4 vCPU của hạn mức spot. Cụm thuê thêm máy spot (biến `spot_nodes`, mỗi máy 4 vCPU) thì tổng vCPU spot không được vượt hạn mức `L-34B43A08`.

**GitHub.** Trong Settings của repo, mục Secrets and variables → Actions:

- Variable `DOCKERHUB_USERNAME`: tên tài khoản Docker Hub.
- Secret `DOCKERHUB_TOKEN`: access token tạo ở Docker Hub (Account settings → Personal access tokens), quyền Read & Write.

**Docker Hub.** Kho image `fraud-lambda` để công khai: máy trong cụm kéo image không cần đăng nhập.

### 8.2. Dựng hạ tầng

Dựng theo `aws/README.md` mục "Dựng hạ tầng": Terraform tạo 4 máy EC2 cài sẵn k3s, 2 máy phát (mục 8.6), IAM role cho máy, security group và bucket S3. Hạn mức on-demand chưa đủ 16 vCPU thì thuê một phần máy theo giá spot bằng biến `spot_nodes`, vd `terraform -chdir=aws apply -var spot_nodes=2` (2 máy spot, 2 máy on-demand).

Mở đường tới API của cụm (chạy trong một terminal riêng suốt buổi làm việc) và lấy kubeconfig về `.kube/config` theo `aws/README.md` mục "Dùng kubectl từ máy cá nhân". Các lệnh `kubectl`, `helm` dưới đây giả định biến `KUBECONFIG` trỏ tới file đó; trong VS Code đặt biến này bằng `terminal.integrated.env.windows` trong `.vscode/settings.json` (cùng mục của `aws/README.md`):

```bash
kubectl get nodes
```

Đủ 4 máy `Ready` là xong. Tên bucket trong `terraform -chdir=aws output` phải trùng `LAKE_BUCKET` trong `kubernetes/apps/kustomization.yaml`.

### 8.3. Image phiên bản đầu

Image tag phải trùng `newTag` trong `kubernetes/apps/kustomization.yaml`. Hai cách:

- **Qua CI**: `git tag v0.1.0 && git push origin v0.1.0` (mục 9.1).
- **Từ máy cá nhân**:

  ```bash
  docker login
  docker build -f docker/spark/Dockerfile -t daudaucsffdd654/fraud-lambda:0.1.0 .
  docker push daudaucsffdd654/fraud-lambda:0.1.0
  ```

### 8.4. Cài Argo CD và dựng hệ thống

```bash
helm install argocd argo-cd --repo https://argoproj.github.io/argo-helm --version 10.20.9 --namespace argocd --create-namespace -f kubernetes/argocd/values.yaml
kubectl create namespace fraud
kubectl create secret generic fraud-user-password -n fraud --from-literal=password=$(openssl rand -hex 20)
kubectl apply -f kubernetes/argocd/root.yaml
```

Secret `fraud-user-password` chứa mật khẩu của user MongoDB `fraud`, một chuỗi ngẫu nhiên 40 ký tự hex sinh ngay trong lệnh, không in ra và chỉ nằm trong cụm. Operator MongoDB tạo user `fraud` với mật khẩu này rồi sinh Secret chứa chuỗi kết nối, các thành phần của ứng dụng lấy `MONGO_URI` từ đó, nên không ai cần biết mật khẩu. Sau lệnh cuối, Argo CD tự dựng mọi thứ theo thứ tự phụ thuộc (cơ chế ở `kubernetes/README.md`): ba operator, cụm Kafka, replica set MongoDB, rồi ứng dụng.

Repo đang công khai nên Argo CD đọc được không cần đăng nhập. Repo chuyển sang riêng tư thì cấp cho Argo CD một fine-grained personal access token chỉ có quyền đọc nội dung repo:

```bash
kubectl create secret generic fraud-repo -n argocd --from-literal=type=git --from-literal=url=https://github.com/thangdaudau/BigData.git --from-literal=username=thangdaudau --from-literal=password=<token>
kubectl label secret fraud-repo -n argocd argocd.argoproj.io/secret-type=repository
```

### 8.5. Kiểm tra sau khi dựng

```bash
kubectl get applications -n argocd
kubectl get kafkatopics -n fraud
kubectl get mongodbcommunity -n fraud
kubectl get sparkapplications -n fraud
kubectl get pods -n fraud -o wide
```

| Lệnh | Đạt khi |
|---|---|
| `get applications` | `root` và 6 Application con đều `Synced` và `Healthy` |
| `get kafkatopics` | `tx-a`, `tx-b`, `fraud-feedbacks` có `READY` là `True` |
| `get mongodbcommunity` | `fraud-mongo` ở pha `Running` |
| `get sparkapplications` | `stream` ở trạng thái `RUNNING` |
| `get pods -o wide` | 3 Pod `fraud-kafka-dual-role-*` nằm trên 3 máy khác nhau; 3 Pod `fraud-mongo-*` cũng vậy |

Từ lúc áp `root.yaml` tới khi đạt hết mất khoảng 10 phút.

### 8.6. Phát lại dữ liệu

Trên AWS, bộ phát lại đóng vai hai hệ thống thẻ của ngân hàng, mỗi hệ thống một máy EC2 ngoài cụm (`replay A`, `replay B`): máy A phát `tx_a` cùng nhãn của nguồn A, máy B phát `tx_b` cùng nhãn của nguồn B. Máy phát ghi thẳng vào Kafka qua listener ngoài cụm: cổng 32100 (bootstrap) trên IP riêng của máy cụm, rồi tới từng broker ở cổng 32000–32002; security group của cụm chỉ mở các cổng này cho máy phát. Terraform dựng hai máy cùng hạ tầng; cài đặt trên máy mô tả ở `aws/README.md` mục "Máy phát".

**Đưa dữ liệu lên S3** (một lần, sau khi dựng hạ tầng; `data/prepared/` sinh theo chương 4):

```bash
aws s3 sync data/prepared "s3://$(terraform -chdir=aws output -raw s3_bucket)/replay-input/"
```

Máy phát tự chạy bộ phát lại khi bật: chưa có dữ liệu hay Kafka chưa sẵn sàng thì nó thử lại mỗi 10 giây, nên không cần chờ cụm xong mới đưa dữ liệu lên. Spark đọc mỗi topic từ đầu, nên sự kiện phát trước khi Spark chạy không mất (Kafka giữ tối đa 7 ngày).

**Theo dõi** qua Session Manager, ID máy lấy từ `terraform -chdir=aws output replay_nodes_id`:

```bash
aws ssm start-session --region ap-southeast-1 --target <id máy phát>
sudo journalctl -u fraud-replay -f
```

**Đổi lượt phát.** Số ngày, tỷ lệ mẫu và hệ số nén là biến Terraform `replay_days` (mặc định 183), `replay_sample` (1), `replay_alpha` (382, phải bằng `REPLAY_ALPHA` trong `kubernetes/apps/kustomization.yaml`). Đổi biến thì Terraform tạo lại hai máy phát và phát lại từ đầu, vd lượt thử 10 ngày:

```bash
terraform -chdir=aws apply -var replay_days=10
```

**Bắt đầu từ ngày D.** `jobs/preload.py` nạp sẵn bronze của các ngày 0..D-1 lên S3 như thể chúng đã được phát qua Kafka: bản ghi chia theo chu kỳ ghi của truy vấn bronze, kèm nhật ký `_spark_metadata` của sink và checkpoint của truy vấn bronze ở offset 0. Job đặt mốc của hai topic giao dịch qua ngày D-1, nên bộ điều phối chạy batch và huấn luyện cho các ngày đã nạp. Trình tự, vd D = 30, phát đến hết ngày 59:

1. Dựng hạ tầng với `-var replay_first_day=30 -var replay_days=60` (mục 8.2–8.5), chưa đưa gì lên `replay-input/` nên máy phát còn chờ.
2. Đưa dữ liệu các ngày 0–29 lên `s3://<bucket>/preload-input/<nguồn>/`, rồi chạy job trong cụm và dựng lại driver của Speed Layer để truy vấn bronze đọc checkpoint mới:

   ```bash
   kubectl exec -n fraud deploy/orchestrator -- python3 -m fraud_lambda.orchestrator --run preload.py --day 30
   kubectl delete pod -n fraud stream-driver
   ```

3. Chờ `T_batch` = 29 (bảng điều khiển, mục 10), rồi đưa dữ liệu các ngày 23–59 lên `replay-input/` (nhãn của ngày 30–36 lấy từ giao dịch ngày 23–29). Máy phát bắt đầu phát từ ngày 30.

### 8.7. Dừng và xóa

- **Dừng máy giữa các buổi làm**: theo `aws/README.md` mục "Dừng và xóa". Bật lại thì k3s, Argo CD và mọi Pod tự chạy lại; Kafka, MongoDB giữ dữ liệu trên ổ của máy.
- **Xóa hẳn**: làm rỗng bucket rồi xóa hạ tầng.

  ```bash
  aws s3 rm "s3://$(terraform -chdir=aws output -raw s3_bucket)" --recursive
  terraform -chdir=aws destroy
  ```

  Mọi thứ trong cụm (Argo CD, Kafka, MongoDB, dữ liệu trên ổ của máy) mất cùng các máy EC2; lệnh `aws s3 rm` xóa cả dữ liệu phát lại `replay-input/`. Image trên Docker Hub và repo GitHub giữ nguyên, nên dựng lại chỉ cần làm lại từ mục 8.2.

## 9. CI/CD và ra phiên bản

### 9.1. Các job CI

`.github/workflows/ci.yml` chạy trên GitHub Actions:

| Job | Khi nào chạy | Làm gì |
|---|---|---|
| `check` | Mọi push, mọi pull request | `ruff check`, `ruff format --check`, `pyright`, `pytest` |
| `manifests` | Mọi push, mọi pull request | `python3 kubernetes/check.py`: manifest đúng schema (kubeconform) và theo `.kube-linter.yaml` (kube-linter) |
| `image` | Mọi push, mọi pull request | Build image từ `docker/spark/Dockerfile`; kiểm tra `docker-compose.yml` hợp lệ |
| `publish` | Push tag `vX.Y.Z`, sau khi 3 job trên qua | Build image từ commit của tag, đẩy `daudaucsffdd654/fraud-lambda:X.Y.Z` lên Docker Hub, ghi `X.Y.Z` vào `newTag` của `kubernetes/apps/kustomization.yaml` trên nhánh chính và commit |

### 9.2. Argo CD

Argo CD kiểm tra repo mỗi 3 phút. Thấy nhánh chính khác cụm thì áp phần khác biệt (`automated`), đưa thay đổi làm tay bằng `kubectl` về như trong git (`selfHeal`), xóa tài nguyên không còn trong git (`prune`). Trạng thái từng Application xem bằng `kubectl get applications -n argocd` hoặc giao diện Argo CD (`kubernetes/README.md` mục "Lệnh vận hành").

### 9.3. Luồng của từng loại thay đổi

**Đổi code Python** (`src/`, `docker/`):

1. Push lên một nhánh, mở pull request; `check`, `manifests`, `image` phải qua.
2. Merge vào `main`.
3. Gắn tag phiên bản mới và đẩy tag:

   ```bash
   git switch main && git pull
   git tag v0.2.0
   git push origin v0.2.0
   ```

4. Job `publish` đẩy image `0.2.0` và commit `newTag: "0.2.0"` lên `main`.
5. Argo CD áp commit đó: Deployment `orchestrator`, `dashboard` thay Pod bằng image mới; Spark Operator dừng rồi chạy lại SparkApplication `stream` với image mới, `stream` đọc tiếp Kafka từ checkpoint trên S3. ConfigMap cấu hình nhận `SPARK_IMAGE` mới, nên các job `daily`, `train` tạo sau đó dùng image mới.

**Đổi cấu hình Kubernetes** (`kubernetes/`: số executor, bộ nhớ, `REPLAY_ALPHA`, phiên bản operator...): pull request, merge vào `main`; Argo CD áp trong vòng 3 phút. Không cần tag. Đổi giá trị trong ConfigMap thì `stream`, `orchestrator`, `dashboard` được dựng lại với cấu hình mới (cơ chế ở `kubernetes/README.md` mục "Ứng dụng").

**Đổi hạ tầng** (`aws/`): chạy tay `terraform -chdir=aws plan` để xem trước, rồi `terraform -chdir=aws apply`. CI không chạy Terraform. File trạng thái `aws/terraform.tfstate` chứa token của k3s, chỉ nằm trên máy chạy Terraform, không đưa vào git.

### 9.4. Quay về phiên bản cũ

Image cũ vẫn còn trên Docker Hub. Đưa `newTag` về phiên bản cũ bằng một commit, vd hủy commit của job `publish`:

```bash
git revert <commit "Triển khai fraud-lambda X.Y.Z">
git push origin main
```

Argo CD áp lại image cũ như một thay đổi bình thường.

## 10. Theo dõi khi chạy

Dashboard Streamlit đọc MongoDB, gồm ba phần:

- **Top 100 thẻ nghi vấn theo ngày**, mỗi nguồn một cột: mỗi khách lấy điểm rủi ro cao nhất trong ngày, chọn một trong 3 ngày gần nhất.
- **Thống kê theo ngày**: số giao dịch, tổng số tiền, tỷ lệ gian lận theo nguồn; với nguồn B thêm số giao dịch theo từng chiều (ngành hàng, kênh thanh toán, kết quả xác thực).
- **Vận hành**: độ trễ đầu-cuối p50/p95/p99, thông lượng và số bản ghi còn tồn trên Kafka của từng truy vấn streaming, chỉ số chất lượng tích hợp và nhất quán đặc trưng của từng ngày, kết quả đánh giá của từng phiên bản mô hình.

Định nghĩa các chỉ số ở `notes/summary.md` mục 4.

| Môi trường | Mở dashboard |
|---|---|
| Local | `uv run --group dashboard streamlit run src/fraud_lambda/dashboard/app.py` |
| Cụm | `kubectl port-forward -n fraud svc/dashboard 8501:8501`, mở http://localhost:8501 |

Lệnh `kubectl` trên cụm cần biến `KUBECONFIG` trỏ tới `.kube/config`; trong VS Code đặt bằng `terminal.integrated.env.windows` trong `.vscode/settings.json` (mục 8.2).

Các lệnh vận hành khác trên cụm (giao diện Argo CD, log của Speed Layer và bộ điều phối, danh sách job Spark) ở `kubernetes/README.md` mục "Lệnh vận hành".

## Giấy phép

MIT, xem `LICENSE`.

## Tham khảo

[1] [Transaction data simulator — Reproducible Machine Learning for Credit Card Fraud detection - Practical handbook](https://fraud-detection-handbook.github.io/fraud-detection-handbook/Chapter_3_GettingStarted/SimulatedDataset.html)

[2] [Sidratul, M.; Dewanjee, S. — CreditTransAct: A Profile-Driven Dataset for Scalable Credit Card Fraud Detection, Mendeley Data, V1 (2026)](https://data.mendeley.com/datasets/y64bbnm2s3/1)
