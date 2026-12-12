"""Nạp sẵn bronze của các ngày 0..D-1 lên Data Lake, như thể bộ phát lại đã phát chúng qua
Kafka và truy vấn bronze đã ghi chúng. Sau đó bộ phát lại chạy với `--first-day D`.

spark-submit preload.py --day D [--input <thư mục dữ liệu nạp sẵn>]

Sự kiện lấy từ cùng hàm của bộ phát lại (`tx_events`), chuyển thành bản ghi bronze bằng cùng
hàm của truy vấn bronze (`parse`, `to_bronze`). Bản ghi chia theo chu kỳ ghi của truy vấn bronze
(`BRONZE_TRIGGER_SECONDS` thật, tính theo `REPLAY_ALPHA`): mỗi chu kỳ là một micro-batch, mỗi
ngày có trong micro-batch là một file. Job ghi nhật ký `_spark_metadata` của sink cho các
micro-batch đó và checkpoint của truy vấn bronze trỏ tới offset 0 của topic, nên truy vấn bronze
khởi động sau đó đọc Kafka từ đầu và ghi tiếp từ micro-batch kế tiếp. Cuối cùng job đặt mốc của
hai topic giao dịch qua ngày D - 1 để bộ điều phối chạy batch cho các ngày đã nạp.

Chỉ chạy trên Data Lake chưa có bronze, khi topic Kafka còn rỗng và truy vấn bronze đang dừng:
job xóa bronze và checkpoint bronze đang có.
"""

from __future__ import annotations

import argparse
import json
import tempfile
import time
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from fraud_lambda import serving
from fraud_lambda.config import (
    ALPHA,
    BRONZE_TRIGGER_SECONDS,
    CHECKPOINTS,
    KAFKA_PARTITIONS,
    LAKE_URI,
    LATE_EVENT,
    SIM_START,
    SOURCES,
    TOPICS,
    TX_TOPIC,
    day_end,
    spark_session,
)
from fraud_lambda.jobs.bronze import bronze_path, parse, to_bronze
from fraud_lambda.replay.producer import tx_events
from fraud_lambda.sources import day_file

KAFKA_SCHEMA = "topic string, value string, timestamp timestamp, partition int"
# Nhật ký của file sink gộp các micro-batch trước vào một file sau mỗi 10 micro-batch
# (spark.sql.streaming.fileSink.log.compactInterval mặc định)
COMPACT_INTERVAL = 10
# Kích thước khối S3A ghi trong nhật ký (fs.s3a.block.size mặc định)
BLOCK_SIZE = 32 * 2**20


class Lake:
    """Thao tác file trên Data Lake qua FileSystem của Hadoop trong JVM của driver, cùng cấu
    hình S3A với Spark. PySpark không công khai cổng py4j (`_jvm`, `_jsc`)."""

    def __init__(self, spark: SparkSession) -> None:
        sc = cast(Any, spark.sparkContext)
        self.jvm: Any = sc._jvm
        self.conf: Any = sc._jsc.hadoopConfiguration()

    def _path(self, uri: str) -> tuple[Any, Any]:
        path = self.jvm.org.apache.hadoop.fs.Path(uri)
        return path.getFileSystem(self.conf), path

    def delete(self, uri: str) -> None:
        fs, path = self._path(uri)
        fs.delete(path, True)

    def write(self, uri: str, data: str) -> None:
        fs, path = self._path(uri)
        out = fs.create(path, True)
        out.write(bytearray(data.encode()))
        out.close()

    def files(self, uri: str) -> list[str]:
        fs, path = self._path(uri)
        found: list[str] = []
        it = fs.listFiles(path, True)
        while it.hasNext():
            found.append(str(it.next().getPath().toString()))
        return found

    def move(self, src: str, dst: str) -> dict[str, Any]:
        """Chuyển file, trả mục nhật ký của file sink cho file đích."""
        fs, src_path = self._path(src)
        _, dst_path = self._path(dst)
        fs.mkdirs(dst_path.getParent())
        if not fs.rename(src_path, dst_path):
            raise OSError(f"không chuyển được {src} → {dst}")
        status = fs.getFileStatus(dst_path)
        return {
            "path": str(status.getPath().toString()),
            "size": int(status.getLen()),
            "isDir": False,
            "modificationTime": int(status.getModificationTime()),
            "blockReplication": 1,
            "blockSize": BLOCK_SIZE,
            "action": "add",
        }

    def copy_to_local(self, src: str, dst: Path) -> None:
        fs, src_path = self._path(src)
        _, dst_path = self._path(f"file://{dst}")
        fs.copyToLocalFile(False, src_path, dst_path, True)


def kafka_rows(prepared: Path, day: int, t0: float) -> pa.Table:
    """Sự kiện của ngày `day` dưới dạng bản tin Kafka; thời điểm Kafka là thời điểm thật bộ phát
    lại sẽ gửi nếu bắt đầu phát ngày 0 lúc `t0`."""
    evs = sorted(tx_events(prepared, day, 1.0, "AB"))
    wall = [t0 + (e.time - SIM_START).total_seconds() / ALPHA for e in evs]
    return pa.table(
        {
            "topic": pa.array([e.topic for e in evs], pa.string()),
            "value": pa.array([json.dumps(e.value) for e in evs], pa.string()),
            "timestamp": pa.array([int(w * 1e6) for w in wall], pa.timestamp("us")),
            "partition": pa.array([0] * len(evs), pa.int32()),
        }
    )


def sink_log(entries: list[list[dict[str, Any]]]) -> dict[str, str]:
    """Các file nhật ký `_spark_metadata` (tên file → nội dung) cho các micro-batch 0..K-1;
    `entries[b]` là các file của micro-batch b."""
    logs: dict[str, str] = {}
    for b in range(len(entries)):
        compact = (b + 1) % COMPACT_INTERVAL == 0
        batches = entries[: b + 1] if compact else [entries[b]]
        lines = [json.dumps(e, separators=(",", ":")) for es in batches for e in es]
        logs[f"{b}.compact" if compact else str(b)] = "\n".join(["v1", *lines])
    return logs


def checkpoint(topic: str, n_batches: int, now_ms: int) -> dict[str, str]:
    """Checkpoint của truy vấn bronze đã xong micro-batch `n_batches - 1` ở offset 0 của mọi
    partition (đường dẫn tương đối → nội dung). Spark đọc offset của hai micro-batch cuối khi
    khởi động lại."""
    offsets = json.dumps({topic: {str(p): 0 for p in range(KAFKA_PARTITIONS)}})
    meta = json.dumps({"batchWatermarkMs": 0, "batchTimestampMs": now_ms, "conf": {}})
    files = {"metadata": json.dumps({"id": str(uuid.uuid4())})}
    for b in range(max(0, n_batches - 2), n_batches):
        files[f"offsets/{b}"] = "\n".join(["v1", meta, offsets])
        files[f"commits/{b}"] = "\n".join(["v1", json.dumps({"nextBatchWatermarkMs": 0})])
    return files


def preload(spark: SparkSession, days: int, input_uri: str) -> None:
    lake = Lake(spark)
    staging = f"{LAKE_URI}/_preload"
    for topic in TOPICS:
        lake.delete(bronze_path(topic))
        lake.delete(f"{CHECKPOINTS}/bronze_{topic}")
    lake.delete(staging)

    local = Path(tempfile.mkdtemp())
    for source in SOURCES:
        for day in range(days):
            src = day_file(Path(source), day).as_posix()
            lake.copy_to_local(f"{input_uri}/{src}", local / src)

    # Ngày D - 1 vừa phát xong lúc bắt đầu job
    t0 = time.time() - days * 86400 / ALPHA
    batch = F.floor((F.unix_micros("kafka_ts") / 1e6 - t0) / BRONZE_TRIGGER_SECONDS)
    for day in range(days):
        rows = spark.createDataFrame(kafka_rows(local, day, t0), KAFKA_SCHEMA)
        for topic in TOPICS:
            bronze = to_bronze(parse(rows.where(F.col("topic") == topic), topic), topic)
            (
                bronze.withColumn("batch", batch)
                .repartition("day", "batch")
                .write.mode("append")
                .partitionBy("day", "batch")
                .parquet(f"{staging}/{topic}")
            )
        print(f"Ngày {day}: {rows.count()} bản tin")

    now_ms = int(time.time() * 1000)
    pool = ThreadPoolExecutor(max_workers=16)
    for topic in TOPICS:
        # .../day=2018-04-01/batch=12/part-....parquet → (ngày, chu kỳ ghi)
        by_batch: dict[int, list[tuple[str, str]]] = defaultdict(list)
        for f in lake.files(f"{staging}/{topic}"):
            if f.endswith(".parquet"):
                day_dir, batch_dir = f.split("/")[-3:-1]
                by_batch[int(batch_dir.removeprefix("batch="))].append((f, day_dir))
        root = bronze_path(topic)
        entries: list[list[dict[str, Any]]] = []
        for b, key in enumerate(sorted(by_batch)):
            srcs = [src for src, _ in by_batch[key]]
            dsts = [
                f"{root}/{day_dir}/part-{b:05d}-{uuid.uuid4()}.c000.snappy.parquet"
                for _, day_dir in by_batch[key]
            ]
            entries.append(list(pool.map(lake.move, srcs, dsts)))
        if not entries:  # vd nhãn của 7 ngày đầu: truy vấn bronze bắt đầu như mới
            continue
        for name, text in sink_log(entries).items():
            lake.write(f"{root}/_spark_metadata/{name}", text)
        for name, text in checkpoint(topic, len(entries), now_ms).items():
            lake.write(f"{CHECKPOINTS}/bronze_{topic}/{name}", text)
        print(f"{topic}: {len(entries)} micro-batch, {sum(map(len, entries))} file")
    lake.delete(staging)

    for topic in TX_TOPIC.values():
        serving.update_mark(topic, day_end(days - 1) + LATE_EVENT)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--day", type=int, required=True, help="ngày bắt đầu phát lại; nạp sẵn các ngày trước nó"
    )
    parser.add_argument(
        "--input",
        default=f"{LAKE_URI}/preload-input",
        help="thư mục dữ liệu các ngày nạp sẵn (<nguồn>/day=.../data.parquet)",
    )
    args = parser.parse_args()
    preload(spark_session("preload"), args.day, args.input)
