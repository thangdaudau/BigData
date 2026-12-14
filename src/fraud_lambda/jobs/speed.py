"""Speed Layer: chuẩn hóa, tính đặc trưng và chấm điểm từng micro-batch (mục 3.3)."""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from functools import partial
from typing import Any, cast

import pyarrow as pa
from pymongo import UpdateOne
from pymongo.errors import BulkWriteError
from pyspark import Accumulator
from pyspark import util as pyspark_util
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.types import (
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from fraud_lambda import serving
from fraud_lambda.config import (
    CHECKPOINTS,
    MAX_OFFSETS_PER_TRIGGER,
    SPEED_TRIGGER,
    TOPIC_A,
    TOPIC_B,
    TX_TOPIC,
    WINDOWS,
    day_end,
)
from fraud_lambda.features import MAX_WINDOW_HOURS, build_features
from fraud_lambda.jobs.bronze import kafka_stream, parse
from fraud_lambda.normalize import split, to_common
from fraud_lambda.schema import (
    COMPUTED_FEATURES,
    SILVER_COLUMNS,
    TERMINAL_FEATURES,
)

# Mỗi micro-batch chia theo khách hàng một lần thành `defaultParallelism` partition (tổng số core
# của các executor): tra MongoDB, tính đặc trưng, chấm điểm và ghi kết quả chạy song song trên
# executor, trên chính các partition đó; driver chỉ lập kế hoạch và gom số liệu đo của từng
# partition. AQE tắt để số partition giữ đúng như đặt. Phép nối và gom nhóm theo (customer_id, …)
# dùng luôn cách chia theo customer_id (requireAllClusterKeysForCoPartition = false). Chỉ bảng
# terminal (vài nghìn dòng) được broadcast. Whole-stage codegen tắt: với vài nghìn dòng, biên dịch
# mã sinh ra cho từng kế hoạch tốn hơn phần tính toán nó tiết kiệm được.
SPEED_SQL_CONF = {
    "spark.sql.adaptive.enabled": "false",
    "spark.sql.autoBroadcastJoinThreshold": "-1",
    "spark.sql.codegen.wholeStage": "false",
    "spark.sql.requireAllClusterKeysForCoPartition": "false",
}

PRIOR_SCHEMA = StructType(
    [
        StructField("customer_id", StringType()),
        StructField("hour", TimestampType()),
        StructField("nb_tx", LongType()),
        StructField("sum_amount", DoubleType()),
    ]
)
TERMINAL_SCHEMA = StructType(
    [
        StructField("terminal_id", LongType()),
        StructField("day", DateType()),
        *[StructField(c, DoubleType()) for c in TERMINAL_FEATURES],
    ]
)
SEEN_SCHEMA = StructType(
    [StructField("customer_id", StringType()), StructField("tx_id", StringType())]
)
# Số liệu đo của một partition khi ghi kết quả: số giao dịch, số đếm độ trễ theo ô (JSON), thời
# gian hai bước ghi
WRITE_STATS_SCHEMA = StructType(
    [
        StructField("n", LongType()),
        StructField("buckets", StringType()),
        StructField("upsert_scored", DoubleType()),
        StructField("inc_hourly", DoubleType()),
    ]
)

# Kiểu Arrow của các kiểu cột trên; thời điểm theo UTC như múi giờ phiên
ARROW_TYPES: dict[str, pa.DataType] = {
    "string": pa.string(),
    "timestamp": pa.timestamp("us", tz="UTC"),
    "bigint": pa.int64(),
    "double": pa.float64(),
    "date": pa.date32(),
}

# Mô hình hiện hành đã nạp: nguồn → (phiên bản, mô hình)
_models: dict[str, tuple[str, PipelineModel]] = {}
# Hai nguồn của một micro-batch xử lý song song: phần lớn thời gian mỗi nguồn là chờ JVM (tối
# ưu kế hoạch, chạy job), lúc đó luồng Python nhả GIL
_pool = ThreadPoolExecutor(max_workers=2)
# Trên executor: các collection tổng hợp giờ trong cửa sổ của partition (≈ 31 ngày) đọc song song
_mongo_pool = ThreadPoolExecutor(max_workers=8)

ArrowBatches = Iterator[pa.RecordBatch]


def inherit_job_properties(f: Callable[[str], int]) -> Callable[[str], int]:
    """Hàm chạy ở luồng khác mang theo thuộc tính job của luồng gọi (nhóm job, mô tả của
    micro-batch). PySpark không khai báo đủ kiểu của inheritable_thread_target."""
    wrapped: Callable[[str], int] = cast(Any, pyspark_util).inheritable_thread_target(f)
    return wrapped


def current_model(source: str) -> tuple[str, PipelineModel] | None:
    """Mô hình hiện hành của nguồn theo `meta`; phiên bản đổi thì nạp lại."""
    doc = serving.get_meta(f"model:{source}")
    if doc is None:
        return None
    cached = _models.get(source)
    if cached is None or cached[0] != doc["version"]:
        _models[source] = (doc["version"], PipelineModel.load(doc["path"]))
    return _models[source]


def partition_rows(batches: ArrowBatches) -> list[dict[str, Any]]:
    """Các dòng của một partition (mapInArrow); thời điểm về UTC không kèm múi giờ như MongoDB."""
    return [
        {k: v.replace(tzinfo=None) if isinstance(v, datetime) else v for k, v in row.items()}
        for b in batches
        for row in b.to_pylist()
    ]


def arrow_batch(rows: list[dict[str, Any]], schema: StructType) -> pa.RecordBatch:
    """Lô Arrow trả về từ mapInArrow; thời điểm không kèm múi giờ được hiểu là UTC."""
    arrow_schema = pa.schema([(f.name, ARROW_TYPES[f.dataType.simpleString()]) for f in schema])
    return pa.RecordBatch.from_pylist(rows, schema=arrow_schema)


def merge_prior(
    rows: Iterable[dict[str, Any]], tx_hours: dict[str, list[datetime]]
) -> list[dict[str, Any]]:
    """Gộp tổng hợp giờ trước khi tính đặc trưng khách hàng.

    `tx_hours`: các giờ có giao dịch của từng khách trong micro-batch. Với mỗi giờ h, các mốc
    h − (24n − 1) của cửa sổ n ngày chia trục thời gian thành các khoảng; mọi dòng cùng khách
    nằm trong cùng những cửa sổ (xét mọi giờ h) được cộng thành một dòng, đặt ở giờ của dòng
    đầu tiên trong nhóm. customer_features chỉ dùng tổng các dòng trong từng cửa sổ nên cho kết
    quả như với `rows`; dòng ngoài mọi cửa sổ bị bỏ. Một khách có một giờ giao dịch còn tối đa
    3 dòng (số cửa sổ), thay vì một dòng cho mỗi giờ có giao dịch trong 30 ngày.
    """
    spans = [timedelta(hours=24 * n - 1) for n in WINDOWS]
    groups: dict[tuple[str, tuple[bool, ...]], dict[str, Any]] = {}
    for r in rows:
        cust, hour = r["customer_id"], r["hour"]
        key = tuple(h - s <= hour <= h for h in tx_hours[cust] for s in spans)
        if not any(key):
            continue
        group = groups.get((cust, key))
        if group is None:
            groups[(cust, key)] = {
                "customer_id": cust,
                "hour": hour,
                "nb_tx": r["nb_tx"],
                "sum_amount": r["sum_amount"],
            }
        else:
            group["nb_tx"] += r["nb_tx"]
            group["sum_amount"] += r["sum_amount"]
    return list(groups.values())


def without_batch(doc: dict[str, Any], batch_id: int) -> dict[str, Any] | None:
    """Bỏ phần micro-batch `batch_id` đã cộng vào document tổng hợp giờ của Speed Layer.
    Micro-batch chạy lại sau khi driver dừng giữa chừng thấy phần `$inc` của lần chạy trước;
    trừ đi để đặc trưng không đếm giao dịch của chính nó hai lần."""
    if doc.get("last_batch_id") != batch_id:
        return doc
    nb = doc["nb_tx"] - doc["batch_nb"]
    if nb == 0:
        return None
    return doc | {"nb_tx": nb, "sum_amount": doc["sum_amount"] - doc["batch_sum"]}


def prior_hourly(
    tx_hours: dict[str, list[datetime]], t_batch: int, batch_id: int
) -> tuple[int, list[dict[str, Any]]]:
    """(số document đọc được, tổng hợp giờ đã gộp) của các khách trong `tx_hours`, hợp nhất theo
    `t_batch`: ngày ≤ t_batch lấy từ collection của Batch, ngày sau đó lấy từ collection của Speed
    Layer. Document của mỗi ngày được gộp ngay khi đọc, rồi gộp lần nữa qua các ngày."""
    t_batch_end = day_end(t_batch)
    hours = [h for hs in tx_hours.values() for h in hs]
    first_hour, last_hour = min(hours), max(hours)
    lo = first_hour - timedelta(hours=MAX_WINDOW_HOURS)
    fields = {n: 1 for n in PRIOR_SCHEMA.fieldNames()} | {"_id": 0}
    query = {"customer_id": {"$in": list(tx_hours)}, "hour": {"$gte": lo, "$lte": last_hour}}
    own = {"last_batch_id": 1, "batch_nb": 1, "batch_sum": 1}

    def read(day: date) -> tuple[int, list[dict[str, Any]]]:
        d = serving.db()
        n = 0

        def counted(docs: Iterable[dict[str, Any]]) -> Iterator[dict[str, Any]]:
            nonlocal n
            for doc in docs:
                n += 1
                yield doc

        if datetime(day.year, day.month, day.day) < t_batch_end:
            docs = counted(d[serving.hourly_name(serving.HOURLY_BATCH, day)].find(query, fields))
        else:
            found = d[serving.hourly_name(serving.HOURLY_SPEED, day)].find(query, fields | own)
            docs = (k for doc in counted(found) if (k := without_batch(doc, batch_id)) is not None)
        merged = merge_prior(docs, tx_hours)
        return n, merged

    days = [lo.date() + timedelta(days=i) for i in range((last_hour.date() - lo.date()).days + 1)]
    parts = list(_mongo_pool.map(read, days))
    return sum(n for n, _ in parts), merge_prior((r for _, m in parts for r in m), tx_hours)


# --- Các hàm chạy trên executor, mỗi lần gọi là một partition (mapInArrow) ---


def seen_partition(batch_id: int, n_seen: Accumulator[int], batches: ArrowBatches) -> ArrowBatches:
    """Mã giao dịch của partition đã được micro-batch trước ghi vào `scored_transactions`."""
    customer = {r["tx_id"]: r["customer_id"] for r in partition_rows(batches)}
    seen = serving.scored_before(list(customer), batch_id) if customer else []
    n_seen.add(len(seen))
    yield arrow_batch([{"customer_id": customer[s], "tx_id": s} for s in seen], SEEN_SCHEMA)


def prior_partition(
    t_batch: int, batch_id: int, counts: dict[str, Accumulator[int]], batches: ArrowBatches
) -> ArrowBatches:
    """Tổng hợp giờ đã gộp (merge_prior) của các khách trong partition; mỗi khách chỉ nằm trong
    một partition. Dòng vào: (customer_id, hour) có giao dịch."""
    tx_hours: dict[str, set[datetime]] = defaultdict(set)
    for r in partition_rows(batches):
        tx_hours[r["customer_id"]].add(r["hour"])
    if not tx_hours:
        return
    n_rows, merged = prior_hourly({c: sorted(h) for c, h in tx_hours.items()}, t_batch, batch_id)
    counts["n_customers"].add(len(tx_hours))
    counts["n_prior"].add(n_rows)
    counts["n_prior_merged"].add(len(merged))
    yield arrow_batch(merged, PRIOR_SCHEMA)


def terminal_partition(batches: ArrowBatches) -> ArrowBatches:
    """Đặc trưng terminal theo (terminal_id, day) của partition."""
    ids = [
        serving.terminal_id_key(
            r["terminal_id"], datetime(r["day"].year, r["day"].month, r["day"].day)
        )
        for r in partition_rows(batches)
    ]
    if not ids:
        return
    rows = [
        {
            "terminal_id": doc["terminal_id"],
            "day": doc["day"].date(),
            **{c: float(doc[c]) for c in TERMINAL_FEATURES},
        }
        for doc in serving.db()[serving.TERMINAL].find({"_id": {"$in": ids}})
    ]
    yield arrow_batch(rows, TERMINAL_SCHEMA)


def write_partition(batch_id: int, version: str | None, batches: ArrowBatches) -> ArrowBatches:
    """Ghi giao dịch đã chấm của partition vào `scored_transactions` và cộng tổng hợp giờ; mọi
    giao dịch của một khách nằm trong cùng partition, nên mỗi (khách, giờ) chỉ một lệnh `$inc`."""
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    docs: list[dict[str, Any]] = [
        {"_id": r["tx_id"], **r, "model_version": version, "scored_at": now, "batch_id": batch_id}
        for r in partition_rows(batches)
    ]
    if not docs:
        return
    laps = serving.Laps()
    serving.upsert_many(serving.db()[serving.SCORED], docs)
    laps("upsert_scored")
    add_hourly_speed(docs, batch_id)
    laps("inc_hourly")
    latencies = [(now - cast(datetime, d["kafka_ts"])).total_seconds() for d in docs]
    stats = {"n": len(docs), "buckets": json.dumps(serving.latency_buckets(latencies))}
    yield arrow_batch([stats | laps.steps], WRITE_STATS_SCHEMA)


def score(feats: DataFrame, source: str) -> tuple[DataFrame, str | None]:
    """Thêm cột `risk_score` (xác suất lớp gian lận); chưa có mô hình thì để trống."""
    model = current_model(source)
    if model is None:
        return feats.withColumn("risk_score", F.lit(None).cast("double")), None
    version, pipeline = model
    scored = pipeline.transform(feats).withColumn(
        "risk_score", vector_to_array(F.col("probability"))[1]
    )
    return scored, version


def add_hourly_speed(docs: list[dict[str, Any]], batch_id: int) -> None:
    """Một lệnh `$inc` cho mỗi (khách, giờ); bỏ qua nếu micro-batch này đã cộng rồi. Phần của
    micro-batch giữ lại trong `batch_nb`, `batch_sum` cho `without_batch`."""
    totals: dict[tuple[str, datetime], list[float]] = defaultdict(lambda: [0, 0.0])
    for doc in docs:
        hour = doc["event_time"].replace(minute=0, second=0, microsecond=0)
        t = totals[(doc["customer_id"], hour)]
        t[0] += 1
        t[1] += doc["amount"]
    by_day: dict[date, list[UpdateOne]] = defaultdict(list)
    for (cust, hour), (nb, amount) in totals.items():
        op = UpdateOne(
            {
                "_id": serving.hourly_id(cust, hour),
                "$or": [{"last_batch_id": {"$lt": batch_id}}, {"last_batch_id": None}],
            },
            {
                "$inc": {"nb_tx": int(nb), "sum_amount": amount},
                "$set": {
                    "customer_id": cust,
                    "hour": hour,
                    "last_batch_id": batch_id,
                    "batch_nb": int(nb),
                    "batch_sum": amount,
                },
            },
            upsert=True,
        )
        by_day[hour.date()].append(op)
    for day, ops in by_day.items():
        coll = serving.db()[serving.ensure_hourly(serving.HOURLY_SPEED, day)]
        try:
            coll.bulk_write(ops, ordered=False)
        except BulkWriteError as e:
            # Trùng khóa: document đã có last_batch_id ≥ batch_id, tức micro-batch đã được cộng
            if any(err["code"] != 11000 for err in e.details["writeErrors"]):
                raise


def process_source(spark: SparkSession, kafka_rows: DataFrame, source: str, batch_id: int) -> int:
    topic = TX_TOPIC[source]
    msgs = parse(kafka_rows.where(F.col("topic") == topic), topic)
    msgs = msgs.drop("partition")
    # Chia theo khách một lần; bỏ lặp (bộ phát chạy lại thì Kafka có bản tin lặp) theo
    # (customer_id, tx_id) chạy luôn trên các partition đó
    common = to_common(msgs, source).repartition(
        spark.sparkContext.defaultParallelism, "customer_id"
    )
    return score_source(spark, split(common, source).valid, source, batch_id)


def speed_features(
    tx: DataFrame, source: str, batch_id: int, t_batch: int, counts: dict[str, Accumulator[int]]
) -> DataFrame:
    """Đặc trưng của các giao dịch chưa chấm trong `tx`. `tx` đã chia theo customer_id; các bước
    tra MongoDB chạy trong từng partition, mỗi khách nằm trong đúng một partition."""
    n = tx.sparkSession.sparkContext.defaultParallelism
    # Giao dịch lặp đã chấm ở micro-batch trước: giữ kết quả cũ, không chấm và cộng lại
    seen = tx.select("customer_id", "tx_id").mapInArrow(
        partial(seen_partition, batch_id, counts["n_seen"]), SEEN_SCHEMA
    )
    fresh = tx.join(seen, ["customer_id", "tx_id"], "left_anti")
    keys = (
        fresh.select("customer_id", F.date_trunc("hour", "event_time").alias("hour"))
        .distinct()
        .repartition(n, "customer_id")
    )
    prior = keys.mapInArrow(partial(prior_partition, t_batch, batch_id, counts), PRIOR_SCHEMA)
    terminal = None
    if source == "A":
        terminal = F.broadcast(
            fresh.select("terminal_id", F.to_date("event_time").alias("day"))
            .distinct()
            .mapInArrow(terminal_partition, TERMINAL_SCHEMA)
        )
    return build_features(fresh, prior, terminal)


def score_source(spark: SparkSession, tx: DataFrame, source: str, batch_id: int) -> int:
    laps = serving.Laps()
    sc = spark.sparkContext
    n = sc.defaultParallelism
    counts = {k: sc.accumulator(0) for k in ("n_seen", "n_customers", "n_prior", "n_prior_merged")}
    # Giữ cách chia theo khách cho mọi bước sau và chặn bộ tối ưu đẩy phép nối xuống dưới nó
    tx = tx.persist()
    try:
        feats = speed_features(tx, source, batch_id, serving.get_t_batch(), counts)
        scored, version = score(feats, source)
        columns = [*SILVER_COLUMNS[source], "kafka_ts", *COMPUTED_FEATURES[source], "risk_score"]
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        written = (
            scored.select(*columns)
            .repartition(n, "customer_id")
            .mapInArrow(partial(write_partition, batch_id, version), WRITE_STATS_SCHEMA)
        )
        laps("plan")
        parts = written.collect()
        laps("run")
    finally:
        tx.unpersist()
    if not parts:
        return 0
    buckets: Counter[str] = Counter()
    for p in parts:
        buckets.update(json.loads(p["buckets"]))
    stats = {
        "steps": laps.steps
        | {k: max(p[k] for p in parts) for k in ("upsert_scored", "inc_hourly")},
        "n_partitions": len(parts),
        **{k: acc.value for k, acc in counts.items()},
    }
    serving.record_latency(batch_id, source, now, dict(buckets), stats)
    return sum(p["n"] for p in parts)


def process_batch(kafka_rows: DataFrame, batch_id: int) -> None:
    # Phiên Spark riêng của truy vấn speed (Spark tạo khi khởi động truy vấn)
    spark = kafka_rows.sparkSession
    for key, value in SPEED_SQL_CONF.items():
        spark.conf.set(key, value)
    spark.conf.set("spark.sql.shuffle.partitions", str(spark.sparkContext.defaultParallelism))
    # persist (không localCheckpoint): dữ liệu tính ở job đầu tiên cần nó, không tốn một job riêng
    kafka_rows = kafka_rows.select("topic", "value", "timestamp", "partition").persist()

    @inherit_job_properties
    def run(source: str) -> int:
        return process_source(spark, kafka_rows, source, batch_id)

    list(_pool.map(run, ("A", "B")))
    kafka_rows.unpersist()


def start_speed(spark: SparkSession) -> StreamingQuery:
    return (
        kafka_stream(spark, f"{TOPIC_A},{TOPIC_B}", MAX_OFFSETS_PER_TRIGGER)
        .writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", f"{CHECKPOINTS}/speed")
        .trigger(processingTime=SPEED_TRIGGER)
        .queryName("speed")
        .start()
    )
