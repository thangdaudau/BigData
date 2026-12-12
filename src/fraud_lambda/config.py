"""Cấu hình từ biến môi trường (Kafka, MongoDB, S3, bucket); hằng số topic, đồng hồ mô phỏng."""

from __future__ import annotations

import os
import time
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

# --- Kết nối (biến môi trường; dev local xem .env.example, cụm Kubernetes xem kubernetes/apps) ---
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.environ.get("MONGO_DB", "fraud")
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "fraud-lake")
# Gốc Data Lake; test đặt file:///... để chạy không cần S3
LAKE_URI = os.environ.get("LAKE_URI") or f"s3a://{LAKE_BUCKET}"
# Master cho spark-submit của bộ điều phối khi chạy bằng compose; trong cụm k8s không đặt biến
# này, Spark Operator tự truyền master cho driver
SPARK_MASTER_URL = os.environ.get("SPARK_MASTER_URL", "local[*]")

# --- Topic ---
TOPIC_A = "tx_a"
TOPIC_B = "tx_b"
TOPIC_LABELS = "fraud_feedbacks"
TOPICS = (TOPIC_A, TOPIC_B, TOPIC_LABELS)
SOURCES = ("A", "B")
TX_TOPIC = {"A": TOPIC_A, "B": TOPIC_B}
# Bản ghi nhịp chỉ có trường này (thời gian mô phỏng dạng chuỗi)
HEARTBEAT = "HEARTBEAT"
# Số partition của mỗi topic (bộ phát lại tạo topic, bản ghi nhịp gửi vào từng partition)
KAFKA_PARTITIONS = int(os.environ.get("KAFKA_PARTITIONS", "3"))

# --- Đồng hồ mô phỏng: 183 ngày, 2018-04-01 → 2018-09-30 ---
SIM_START = datetime(2018, 4, 1)
SIM_DAYS = 183
SIM_END = SIM_START + timedelta(days=SIM_DAYS)
# Hệ số nén: 183 ngày mô phỏng trong ≈ 11 giờ 30 phút thật; chạy thử thì đặt REPLAY_ALPHA lớn hơn
ALPHA = float(os.environ.get("REPLAY_ALPHA", "382"))
LABEL_DELAY_DAYS = 7
# Ngưỡng trễ L: chờ 30 giây thật trước khi đóng một ngày mô phỏng
LATE_WALL_SECONDS = 30.0
LATE_EVENT = timedelta(seconds=ALPHA * LATE_WALL_SECONDS)

# --- Đặc trưng ---
WINDOWS = (1, 7, 30)
# Đặc trưng terminal của ngày X: cửa sổ kết thúc ở ngày X - 9 (batch đóng ngày D tính cho
# ngày D + 2, khi đó nhãn mới đủ đến ngày D - 7)
FEATURES_AHEAD_DAYS = 2
TERMINAL_DELAY_DAYS = LABEL_DELAY_DAYS + FEATURES_AHEAD_DAYS

# --- Huấn luyện (chỉ số ngày tính từ 0) ---
# Lượt thử ngắn đặt TRAIN_FIRST_DAY=8, TEST_DAYS=1, TRAIN_GAP_DAYS=0: ngày 8 đóng thì huấn luyện
# trên ngày 0, kiểm tra trên ngày 1
TRAIN_FIRST_DAY = int(os.environ.get("TRAIN_FIRST_DAY", "27"))  # mặc định: ngày mô phỏng thứ 28
TRAIN_EVERY_DAYS = 7
TEST_DAYS = int(os.environ.get("TEST_DAYS", "7"))
# Khoảng trống giữa tập huấn luyện và tập kiểm tra, mặc định bằng độ trễ nhãn
TRAIN_GAP_DAYS = int(os.environ.get("TRAIN_GAP_DAYS", str(LABEL_DELAY_DAYS)))
TRAIN_WINDOW_DAYS = 60
TOP_K = 100

# --- Thời gian của các truy vấn streaming (thật) ---
# Bronze ghi mỗi lần ít nhất một giờ mô phỏng và không dưới 30 giây thật; chạy theo thời gian
# thật (REPLAY_ALPHA = 1) thì mỗi topic có 24 file một ngày
BRONZE_TRIGGER_SECONDS = float(os.environ.get("BRONZE_TRIGGER_SECONDS", max(30.0, 3600 / ALPHA)))
SPEED_TRIGGER = os.environ.get("SPEED_TRIGGER", "1 second")
# Số bản tin Kafka tối đa mỗi micro-batch của Speed Layer (chặn cỡ micro-batch khi đọc bù phần tồn)
MAX_OFFSETS_PER_TRIGGER = int(os.environ.get("MAX_OFFSETS_PER_TRIGGER", "20000"))
# Bronze đọc tối đa 2.000 bản tin mỗi giây của chu kỳ ghi, mỗi topic
BRONZE_MAX_OFFSETS = int(2000 * BRONZE_TRIGGER_SECONDS)
# Collection scored_transactions giữ ≈ 3 ngày mô phỏng
SCORED_TTL_SECONDS = int(3 * 86400 / ALPHA)

# --- Data Lake ---
BRONZE = {TOPIC_A: f"{LAKE_URI}/bronze/tx_a", TOPIC_B: f"{LAKE_URI}/bronze/tx_b"}
BRONZE_LABELS = f"{LAKE_URI}/bronze/fraud_labels"
CHECKPOINTS = f"{LAKE_URI}/_checkpoints"


def silver_path(source: str) -> str:
    return f"{LAKE_URI}/silver/transactions/{source}"


def quarantine_path(source: str) -> str:
    return f"{LAKE_URI}/silver/quarantine/{source}"


def features_path(source: str) -> str:
    return f"{LAKE_URI}/gold/features/{source}"


def models_path(source: str) -> str:
    return f"{LAKE_URI}/gold/models/{source}"


def sim_day(index: int) -> date:
    """Ngày mô phỏng thứ `index` (tính từ 0)."""
    return (SIM_START + timedelta(days=index)).date()


def day_index(d: date) -> int:
    return (d - SIM_START.date()).days


def day_end(index: int) -> datetime:
    """Thời điểm kết thúc ngày mô phỏng `index` (đầu ngày kế tiếp)."""
    return SIM_START + timedelta(days=index + 1)


def use_utc() -> None:
    """Giờ của tiến trình Python là UTC: Spark đổi timestamp sang datetime không múi giờ theo
    giờ địa phương, nên mọi thời gian mô phỏng giữ nguyên khi qua lại Python."""
    os.environ["TZ"] = "UTC"
    time.tzset()


def spark_session(app: str) -> SparkSession:
    """SparkSession với S3A trỏ theo biến môi trường, Parquet nén snappy, giờ UTC. Master lấy
    từ `SPARK_MASTER_URL` nếu có, không thì giữ master spark-submit đã truyền."""
    from pyspark.sql import SparkSession

    use_utc()
    builder = SparkSession.builder.appName(app)
    if master := os.environ.get("SPARK_MASTER_URL"):
        builder = builder.master(master)
    builder = (
        builder.config("spark.sql.session.timeZone", "UTC")
        .config("spark.executorEnv.TZ", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
        # Không ghi vị trí dòng code Python vào mỗi lệnh gọi DataFrame (chỉ để làm đẹp thông báo
        # lỗi): việc ghi tốn một lượt dò import và vài lần gọi sang JVM cho mỗi lệnh, chiếm hơn
        # nửa thời gian một micro-batch của Speed Layer
        .config("spark.python.sql.dataFrameDebugging.enabled", "false")
        # Ghi Parquet theo cách mặc định của Spark. Có jar spark-hadoop-cloud trong image thì
        # Spark tự chuyển sang magic committer của S3A, mà committer này không ghi đè được từng
        # phân vùng (partitionOverwriteMode = dynamic ở trên)
        .config(
            "spark.sql.sources.commitProtocolClass",
            "org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol",
        )
        .config(
            "spark.sql.parquet.output.committer.class",
            "org.apache.parquet.hadoop.ParquetOutputCommitter",
        )
        .config("spark.hadoop.fs.s3a.committer.name", "file")
        .config("spark.hadoop.fs.s3a.committer.magic.enabled", "false")
    )
    if LAKE_URI.startswith("s3a://"):
        builder = builder.config(
            "spark.hadoop.fs.s3a.path.style.access", os.environ.get("S3_PATH_STYLE", "false")
        )
        # Checkpoint streaming ghi thẳng file đích; cách mặc định ghi file tạm rồi đổi tên, mà
        # đổi tên trên S3 là chép lại, tốn khoảng 350 ms mỗi micro-batch
        builder = builder.config(
            "spark.sql.streaming.checkpointFileManagerClass",
            "org.apache.spark.internal.io.cloud.AbortableStreamBasedCheckpointFileManager",
        )
        if endpoint := os.environ.get("S3_ENDPOINT"):
            builder = builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            if endpoint.startswith("http://"):
                builder = builder.config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        if region := os.environ.get("AWS_REGION"):
            builder = builder.config("spark.hadoop.fs.s3a.endpoint.region", region)
        key = os.environ.get("AWS_ACCESS_KEY_ID")
        secret = os.environ.get("AWS_SECRET_ACCESS_KEY")
        if key and secret:
            builder = (
                builder.config("spark.hadoop.fs.s3a.access.key", key)
                .config("spark.hadoop.fs.s3a.secret.key", secret)
                .config(
                    "spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
                )
            )
    return builder.getOrCreate()
