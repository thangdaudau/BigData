"""Đọc bản tin từ Kafka, ghi bronze, ghi mốc thời điểm giao dịch đã ghi xong (mục 3.1)."""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path
from typing import Any, cast

from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.listener import (
    QueryIdleEvent,
    QueryProgressEvent,
    QueryStartedEvent,
    QueryTerminatedEvent,
    StreamingQueryListener,
)
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.types import StructType

from fraud_lambda import serving
from fraud_lambda.config import (
    BRONZE,
    BRONZE_LABELS,
    BRONZE_MAX_OFFSETS,
    BRONZE_TRIGGER_SECONDS,
    CHECKPOINTS,
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_LABELS,
    TOPICS,
)
from fraud_lambda.schema import EVENT_TIME_FIELD, MESSAGE, TIME_FORMAT

MARK_PREFIX = "watermark_"
# Dạng thời gian trong tiến trình micro-batch của Spark (UTC), vd 2026-12-12T03:04:05.678Z
PROGRESS_TIME_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


def kafka_stream(spark: SparkSession, topics: str, max_offsets: int) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", topics)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max_offsets)
        .load()
    )


def parse(kafka_df: DataFrame, topic: str) -> DataFrame:
    """Bản tin Kafka → các trường của bản tin, cùng `kafka_ts` và `partition`."""
    return kafka_df.select(
        F.from_json(F.col("value").cast("string"), MESSAGE[topic]).alias("m"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("partition"),
    ).select("m.*", "kafka_ts", "partition")


def _time(name: str) -> Column:
    return F.try_to_timestamp(F.col(name), F.lit(TIME_FORMAT))


def bronze_path(topic: str) -> str:
    return BRONZE_LABELS if topic == TOPIC_LABELS else BRONZE[topic]


def to_bronze(msgs: DataFrame, topic: str) -> DataFrame:
    """Thêm phân vùng `day` theo thời điểm của bản tin."""
    time_field = "FEEDBACK_DATETIME" if topic == TOPIC_LABELS else EVENT_TIME_FIELD[topic]
    return msgs.drop("partition").withColumn("day", F.to_date(_time(time_field)))


def batch_min(topic: str) -> Column:
    """Thời điểm giao dịch nhỏ nhất của lô (bản ghi sai định dạng thời gian bị bỏ qua)."""
    return F.min(_time(EVENT_TIME_FIELD[topic])).alias("min")


def start_bronze_query(spark: SparkSession, topic: str) -> StreamingQuery:
    msgs = parse(kafka_stream(spark, topic, BRONZE_MAX_OFFSETS), topic)
    if topic != TOPIC_LABELS:
        msgs = msgs.observe(f"{MARK_PREFIX}{topic}", batch_min(topic))
    # Một task ghi cả micro-batch: mỗi ngày có trong micro-batch thành đúng một file
    return (
        to_bronze(msgs, topic)
        .coalesce(1)
        .writeStream.format("parquet")
        .option("path", bronze_path(topic))
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze_{topic}")
        .partitionBy("day")
        .trigger(processingTime=f"{BRONZE_TRIGGER_SECONDS} seconds")
        .queryName(f"bronze_{topic}")
        .start()
    )


def offsets_behind(sources: list[dict[str, Any]]) -> int | None:
    """Số bản ghi còn tồn trên Kafka sau micro-batch: lớn nhất qua các partition đã đọc."""
    values = [
        int(s["metrics"]["maxOffsetsBehindLatest"])
        for s in sources
        if "maxOffsetsBehindLatest" in (s.get("metrics") or {})
    ]
    return max(values) if values else None


def rss_mb(pid: int | str) -> float | None:
    """Bộ nhớ thật (RSS, MiB) của một tiến trình, đọc từ /proc."""
    try:
        status = Path(f"/proc/{pid}/status").read_text()
    except OSError:
        return None
    for line in status.splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) / 1024
    return None


def driver_memory(jvm: Any) -> dict[str, float | None]:
    """Bộ nhớ của driver (MiB): heap và ngoài heap của JVM, tổng thời gian GC (ms), RSS của
    JVM (tiến trình cha của Python) và của tiến trình Python."""
    management = jvm.java.lang.management.ManagementFactory
    memory = management.getMemoryMXBean()
    heap = memory.getHeapMemoryUsage()
    gc_ms = sum(int(gc.getCollectionTime()) for gc in management.getGarbageCollectorMXBeans())
    return {
        "heap_used_mb": heap.getUsed() / 2**20,
        "heap_committed_mb": heap.getCommitted() / 2**20,
        "nonheap_used_mb": memory.getNonHeapMemoryUsage().getUsed() / 2**20,
        "gc_ms": gc_ms,
        "jvm_rss_mb": rss_mb(os.getppid()),
        "python_rss_mb": rss_mb("self"),
    }


class MarkListener(StreamingQueryListener):
    """Sau mỗi lô đã commit của truy vấn bronze giao dịch, ghi mốc của topic vào `meta`;
    ghi tiến trình của mọi truy vấn (thông lượng, số bản ghi tồn, thời gian từng pha, bộ nhớ
    driver) vào `stream_progress`."""

    def __init__(self, spark: SparkSession) -> None:
        # Cổng py4j sang JVM của driver; PySpark không công khai thuộc tính này
        self.jvm: Any = cast(Any, spark.sparkContext)._jvm

    def onQueryStarted(self, event: QueryStartedEvent) -> None:
        pass

    def onQueryProgress(self, event: QueryProgressEvent) -> None:
        p = event.progress
        doc: dict[str, Any] = {
            "_id": f"{p.name}:{p.batchId}",
            "name": p.name,
            "batch": p.batchId,
            "at": datetime.strptime(p.timestamp, PROGRESS_TIME_FORMAT),
            "rows": p.numInputRows,
            "input_rate": p.inputRowsPerSecond,
            "process_rate": p.processedRowsPerSecond,
            "offsets_behind": offsets_behind([dict(s) for s in p.sources]),
            "duration_ms": dict(p.durationMs),
            **driver_memory(self.jvm),
        }
        serving.record_progress(doc)
        for name, row in p.observedMetrics.items():
            if name.startswith(MARK_PREFIX) and (t := row["min"]) is not None:
                serving.update_mark(name.removeprefix(MARK_PREFIX), t)

    def onQueryIdle(self, event: QueryIdleEvent) -> None:
        pass

    def onQueryTerminated(self, event: QueryTerminatedEvent) -> None:
        pass


def start_bronze(spark: SparkSession) -> list[StreamingQuery]:
    spark.streams.addListener(MarkListener(spark))
    return [start_bronze_query(spark, t) for t in TOPICS]


def read_bronze(spark: SparkSession, topic: str) -> DataFrame:
    """Đọc bronze của topic từ thư mục gốc của sink (Spark dùng `_spark_metadata` để bỏ file của
    lô hỏng); chưa có dữ liệu thì trả bảng rỗng cùng khung."""
    try:
        return spark.read.parquet(bronze_path(topic))
    except AnalysisException:
        schema = StructType(MESSAGE[topic].fields).add("kafka_ts", "timestamp").add("day", "date")
        return spark.createDataFrame([], schema)
