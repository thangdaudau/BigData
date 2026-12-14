"""Serving Layer trên MongoDB: tên collection, index, trạng thái điều phối trong `meta`."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterable, Iterator
from datetime import date, datetime
from functools import cache
from typing import TYPE_CHECKING, Any

from pymongo import ASCENDING, MongoClient, ReplaceOne
from pymongo.collection import Collection
from pymongo.database import Database
from pymongo.errors import OperationFailure

from fraud_lambda.config import MONGO_DB, MONGO_URI, SCORED_TTL_SECONDS

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, Row, SparkSession
    from pyspark.sql.types import StructType

Doc = dict[str, Any]

# Tổng hợp theo giờ: mỗi ngày mô phỏng một collection, tên `<tiền tố>_<ngày>` (hourly_name)
HOURLY_BATCH = "customer_hourly_batch"
HOURLY_SPEED = "customer_hourly_speed"
TERMINAL = "terminal_features"
SCORED = "scored_transactions"
DAILY_METRICS = "daily_metrics"
DAILY_STATS = "daily_stats"
# Chỉ số vận hành của Speed Layer (mục 4.2): tiến trình từng micro-batch, độ trễ đầu-cuối
STREAM_PROGRESS = "stream_progress"
SPEED_LATENCY = "speed_latency"
META = "meta"

# Độ trễ đếm theo ô rộng 0,1 giây: khóa "k" là số giao dịch có độ trễ trong [k/10, (k+1)/10)
LATENCY_BUCKET_SECONDS = 0.1
# Chỉ số vận hành giữ 30 ngày thật
METRICS_TTL_SECONDS = 30 * 86400

# Index của collection tổng hợp giờ cho truy vấn đọc ở Speed Layer (jobs/speed.py, prior_hourly).
# Phần Batch dùng index phủ: MongoDB trả kết quả từ index, không đọc document.
HOURLY_INDEX = {
    HOURLY_BATCH: [
        ("customer_id", ASCENDING),
        ("hour", ASCENDING),
        ("nb_tx", ASCENDING),
        ("sum_amount", ASCENDING),
    ],
    HOURLY_SPEED: [("customer_id", ASCENDING), ("hour", ASCENDING)],
}

BULK_SIZE = 1000
# Mã lỗi IndexNotFound của MongoDB
INDEX_NOT_FOUND = 27


@cache
def db() -> Database[Doc]:
    """Database của hệ thống; mỗi tiến trình (driver, executor) một client."""
    client: MongoClient[Doc] = MongoClient(MONGO_URI, tz_aware=False)
    return client[MONGO_DB]


def ensure_ttl_index(coll: Collection[Doc], field: str, seconds: int) -> None:
    """TTL index trên `field`. Index đã có với TTL khác (TTL của `scored_transactions` đổi theo
    REPLAY_ALPHA) thì xóa rồi tạo lại."""
    name = f"{field}_1"
    current = coll.index_information().get(name)
    if current is not None and current.get("expireAfterSeconds") != seconds:
        try:
            coll.drop_index(name)
        except OperationFailure as e:
            if e.code != INDEX_NOT_FOUND:  # tiến trình khác vừa xóa trước
                raise
    coll.create_index(field, expireAfterSeconds=seconds)


def ensure_indexes() -> None:
    d = db()
    d[TERMINAL].create_index("day")
    d[SCORED].create_index("event_time")
    ensure_ttl_index(d[SCORED], "scored_at", SCORED_TTL_SECONDS)
    for name in (STREAM_PROGRESS, SPEED_LATENCY):
        ensure_ttl_index(d[name], "at", METRICS_TTL_SECONDS)


def hourly_name(prefix: str, day: date) -> str:
    """Collection tổng hợp giờ của ngày `day` (`prefix` là HOURLY_BATCH hoặc HOURLY_SPEED)."""
    return f"{prefix}_{day:%Y-%m-%d}"


def ensure_hourly(prefix: str, day: date) -> str:
    """Tên collection tổng hợp giờ của ngày `day`, tạo index trước khi ghi."""
    name = hourly_name(prefix, day)
    db()[name].create_index(HOURLY_INDEX[prefix])
    return name


def drop_hourly_before(prefix: str, day: date) -> None:
    """Xóa các collection tổng hợp giờ của mọi ngày trước `day`."""
    d = db()
    first = hourly_name(prefix, day)
    for name in d.list_collection_names(filter={"name": {"$regex": f"^{prefix}_"}}):
        if name < first:
            d.drop_collection(name)


def hourly_id(customer_id: str, hour: datetime) -> str:
    return f"{customer_id}|{hour:%Y-%m-%dT%H}"


def terminal_id_key(terminal_id: int, day: datetime) -> str:
    return f"{terminal_id}|{day:%Y-%m-%d}"


def upsert_many(coll: Collection[Doc], docs: Iterable[Doc]) -> None:
    """Thay thế theo `_id` (thêm mới nếu chưa có), theo từng lô."""
    ops: list[ReplaceOne[Doc]] = []
    for doc in docs:
        ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
        if len(ops) == BULK_SIZE:
            coll.bulk_write(ops, ordered=False)
            ops = []
    if ops:
        coll.bulk_write(ops, ordered=False)


def write_dataframe(df: DataFrame, collection: str, to_doc: Callable[[Row], Doc]) -> None:
    """Upsert từng dòng của `df` (đổi bằng `to_doc`) vào `collection`, chạy trên executor."""

    def write(rows: Iterator[Row]) -> None:
        upsert_many(db()[collection], (to_doc(r) for r in rows))

    df.foreachPartition(write)


def read_dataframe(
    spark: SparkSession,
    collection: str,
    filters: list[Doc],
    schema: StructType,
) -> DataFrame:
    """Đọc phân tán: mỗi bộ lọc trong `filters` là một partition, executor đọc bằng pymongo."""
    names = schema.fieldNames()

    def read(f: Doc) -> Iterator[tuple[Any, ...]]:
        for doc in db()[collection].find(f, {n: 1 for n in names}):
            yield tuple(doc.get(n) for n in names)

    rdd = spark.sparkContext.parallelize(filters, max(1, len(filters))).flatMap(read)
    return spark.createDataFrame(rdd, schema)


# --- chỉ số vận hành ---


class Laps:
    """Đo thời gian từng bước: mỗi lần gọi `laps("tên")` cộng thời gian từ lần gọi trước (hoặc
    từ lúc tạo) vào bước đó, đơn vị giây."""

    def __init__(self) -> None:
        self.steps: dict[str, float] = {}
        self._last = time.perf_counter()

    def __call__(self, step: str) -> None:
        now = time.perf_counter()
        self.steps[step] = round(self.steps.get(step, 0.0) + now - self._last, 3)
        self._last = now


def latency_buckets(latencies: Iterable[float]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for s in latencies:
        k = str(max(0, int(s / LATENCY_BUCKET_SECONDS)))
        counts[k] = counts.get(k, 0) + 1
    return counts


def latency_quantiles(buckets: dict[str, int], qs: Iterable[float]) -> list[float]:
    """Phân vị độ trễ (giây, cận trên của ô) từ số đếm theo ô."""
    items = sorted((int(k), n) for k, n in buckets.items())
    total = sum(n for _, n in items)
    out: list[float] = []
    for q in qs:
        seen = 0
        for k, n in items:
            seen += n
            if seen >= q * total:
                out.append(round((k + 1) * LATENCY_BUCKET_SECONDS, 1))
                break
    return out


def record_latency(
    batch_id: int, source: str, at: datetime, buckets: dict[str, int], stats: Doc
) -> None:
    """Số đếm độ trễ theo ô (latency_buckets) của một micro-batch kèm `stats` (thời gian từng
    bước, cỡ dữ liệu tra); ghi lại cùng `_id` nếu micro-batch chạy lại."""
    if buckets:
        db()[SPEED_LATENCY].replace_one(
            {"_id": f"{batch_id}:{source}"},
            {
                "batch": batch_id,
                "source": source,
                "at": at,
                "n": sum(buckets.values()),
                "buckets": buckets,
                **stats,
            },
            upsert=True,
        )


def scored_before(tx_ids: list[str], batch_id: int) -> list[str]:
    """Các mã trong `tx_ids` đã được micro-batch trước `batch_id` ghi vào `scored_transactions`."""
    found = db()[SCORED].find({"_id": {"$in": tx_ids}, "batch_id": {"$lt": batch_id}}, {"_id": 1})
    return [doc["_id"] for doc in found]


def record_progress(doc: Doc) -> None:
    """Tiến trình một micro-batch của một truy vấn streaming (`_id` = tên truy vấn:batch)."""
    db()[STREAM_PROGRESS].replace_one({"_id": doc["_id"]}, doc, upsert=True)


# --- meta ---


def get_t_batch() -> int:
    """Chỉ số ngày mới nhất batch đã xử lý xong (-1 nếu chưa có)."""
    doc = db()[META].find_one({"_id": "batch"})
    return -1 if doc is None else int(doc["t_batch"])


def set_t_batch(day: int) -> None:
    db()[META].update_one({"_id": "batch"}, {"$max": {"t_batch": day}}, upsert=True)


def update_mark(topic: str, t: datetime) -> None:
    """Ghi mốc của topic: thời điểm giao dịch nhỏ nhất của lô bronze vừa ghi xong (chỉ tăng)."""
    db()[META].update_one({"_id": "watermark"}, {"$max": {topic: t}}, upsert=True)


def read_watermarks() -> dict[str, datetime]:
    doc = db()[META].find_one({"_id": "watermark"}) or {}
    return {topic: t for topic, t in doc.items() if topic != "_id"}


def get_meta(key: str) -> Doc | None:
    return db()[META].find_one({"_id": key})


def set_meta(key: str, fields: Doc) -> None:
    db()[META].update_one({"_id": key}, {"$set": fields}, upsert=True)
