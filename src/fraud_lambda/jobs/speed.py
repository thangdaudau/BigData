"""Speed Layer: chuẩn hóa, tính đặc trưng và chấm điểm từng micro-batch (mục 3.3)."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from typing import Any, cast

import pyarrow as pa
from pymongo import UpdateOne
from pymongo.errors import BulkWriteError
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
from fraud_lambda.normalize import normalize
from fraud_lambda.schema import (
    COMPUTED_FEATURES,
    SILVER_COLUMNS,
    TERMINAL_FEATURES,
)

# Một micro-batch chỉ vài nghìn dòng nên xử lý trong một partition: dữ liệu vào và các bảng tra
# từ Mongo đều gom về một partition, phép nhóm và phép nối khỏi chia lại dữ liệu (shuffle) và
# khỏi broadcast (mỗi lần broadcast là một job riêng). AQE tắt vì kế hoạch AQE không mang theo
# thông tin "một partition" sang bước sau. Whole-stage codegen tắt: với vài nghìn dòng, biên
# dịch mã sinh ra cho từng kế hoạch tốn hơn phần tính toán nó tiết kiệm được. Bảng tra dựng từ
# Arrow (local_frame) luôn đi qua RDD, executor mới giải mã: driver chỉ giữ các lô Arrow, không
# chép bảng thành từng dòng trong mỗi kế hoạch dùng tới nó.
SPEED_SQL_CONF = {
    "spark.sql.adaptive.enabled": "false",
    "spark.sql.autoBroadcastJoinThreshold": "-1",
    "spark.sql.shuffle.partitions": "1",
    "spark.sql.codegen.wholeStage": "false",
    "spark.sql.execution.arrow.localRelationThreshold": "0",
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

# Kiểu Arrow của các kiểu cột trong hai bảng trên; thời điểm lưu trong Mongo là UTC không kèm
# múi giờ, Spark hiểu theo múi giờ phiên (UTC)
ARROW_TYPES: dict[str, pa.DataType] = {
    "string": pa.string(),
    "timestamp": pa.timestamp("us"),
    "bigint": pa.int64(),
    "double": pa.float64(),
    "date": pa.date32(),
}

# Mô hình hiện hành đã nạp: nguồn → (phiên bản, mô hình)
_models: dict[str, tuple[str, PipelineModel]] = {}
# Hai nguồn của một micro-batch xử lý song song: phần lớn thời gian mỗi nguồn là chờ JVM (tối
# ưu kế hoạch, chạy job) và chờ Mongo, lúc đó luồng Python nhả GIL
_pool = ThreadPoolExecutor(max_workers=2)
# Các collection tổng hợp giờ trong cửa sổ của micro-batch (≈ 31 ngày) đọc song song
_mongo_pool = ThreadPoolExecutor(max_workers=8)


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


def local_frame(spark: SparkSession, rows: list[dict[str, Any]], schema: StructType) -> DataFrame:
    """Bảng nhỏ trên driver thành DataFrame một partition. Chuyển qua Arrow để executor đọc ngay
    trong JVM; bảng tạo từ list Python phải nhờ một tiến trình Python ở executor giải mã."""
    arrow_schema = pa.schema([(f.name, ARROW_TYPES[f.dataType.simpleString()]) for f in schema])
    table = pa.Table.from_pylist(rows, schema=arrow_schema)
    return spark.createDataFrame(table, schema).coalesce(1)


def merge_prior(
    rows: list[dict[str, Any]], tx_hours: dict[str, list[datetime]]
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
    customers: list[str], first_hour: datetime, last_hour: datetime, batch_id: int
) -> list[dict[str, Any]]:
    """Tổng hợp theo giờ của các khách, hợp nhất theo `T_batch`: ngày ≤ T_batch lấy từ collection
    của Batch, ngày sau đó lấy từ collection của Speed Layer."""
    t_batch_end = day_end(serving.get_t_batch())
    lo = first_hour - timedelta(hours=MAX_WINDOW_HOURS)
    fields = {n: 1 for n in PRIOR_SCHEMA.fieldNames()} | {"_id": 0}
    query = {"customer_id": {"$in": customers}, "hour": {"$gte": lo, "$lte": last_hour}}
    own = {"last_batch_id": 1, "batch_nb": 1, "batch_sum": 1}

    def read(day: date) -> list[dict[str, Any]]:
        d = serving.db()
        if datetime(day.year, day.month, day.day) < t_batch_end:
            return list(d[serving.hourly_name(serving.HOURLY_BATCH, day)].find(query, fields))
        docs = d[serving.hourly_name(serving.HOURLY_SPEED, day)].find(query, fields | own)
        return [kept for doc in docs if (kept := without_batch(doc, batch_id)) is not None]

    days = [lo.date() + timedelta(days=i) for i in range((last_hour.date() - lo.date()).days + 1)]
    return [row for rows in _mongo_pool.map(read, days) for row in rows]


def terminal_lookup(spark: SparkSession, keys: list[tuple[int, date]]) -> DataFrame:
    ids = [serving.terminal_id_key(t, datetime(d.year, d.month, d.day)) for t, d in keys]
    rows = [
        {
            "terminal_id": doc["terminal_id"],
            "day": doc["day"].date(),
            **{c: float(doc[c]) for c in TERMINAL_FEATURES},
        }
        for doc in serving.db()[serving.TERMINAL].find({"_id": {"$in": ids}})
    ]
    return local_frame(spark, rows, TERMINAL_SCHEMA)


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
    # Bộ phát chạy lại thì Kafka có bản tin lặp: bỏ trùng trong micro-batch
    tx = normalize(msgs, source).valid.dropDuplicates(["tx_id"]).persist()
    try:
        return score_source(spark, tx, source, batch_id)
    finally:
        tx.unpersist()


def score_source(spark: SparkSession, tx: DataFrame, source: str, batch_id: int) -> int:
    laps = serving.Laps()
    # Mã giao dịch, khách, giờ và (terminal, ngày) của micro-batch, lấy về driver trong một lần
    key_cols = [F.col("customer_id"), F.date_trunc("hour", "event_time").alias("hour")]
    if source == "A":
        key_cols += [F.col("terminal_id"), F.to_date("event_time").alias("day")]
    keys = tx.select("tx_id", *key_cols).collect()
    # Giao dịch lặp đã chấm ở micro-batch trước: giữ kết quả cũ, không chấm và cộng lại
    seen = serving.scored_before([r["tx_id"] for r in keys], batch_id)
    if seen:
        tx = tx.where(~F.col("tx_id").isin(seen))
        dropped = set(seen)
        keys = [r for r in keys if r["tx_id"] not in dropped]
    if not keys:
        return 0
    laps("keys")
    hours = [r["hour"] for r in keys]
    customers = list({r["customer_id"] for r in keys})
    prior_rows = prior_hourly(customers, min(hours), max(hours), batch_id)
    laps("prior_mongo")
    tx_hours: dict[str, set[datetime]] = defaultdict(set)
    for r in keys:
        tx_hours[r["customer_id"]].add(r["hour"])
    merged = merge_prior(prior_rows, {c: sorted(h) for c, h in tx_hours.items()})
    prior = local_frame(spark, merged, PRIOR_SCHEMA)
    terminal = None
    if source == "A":
        terminal = terminal_lookup(spark, list({(r["terminal_id"], r["day"]) for r in keys}))
    laps("lookup_frames")
    scored, version = score(build_features(tx, prior, terminal), source)
    columns = [*SILVER_COLUMNS[source], "kafka_ts", *COMPUTED_FEATURES[source], "risk_score"]
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    docs: list[dict[str, Any]] = [
        {
            "_id": r["tx_id"],
            **r.asDict(),
            "model_version": version,
            "scored_at": now,
            "batch_id": batch_id,
        }
        for r in scored.select(*columns).collect()
    ]
    laps("score_collect")
    serving.upsert_many(serving.db()[serving.SCORED], docs)
    laps("upsert_scored")
    add_hourly_speed(docs, batch_id)
    laps("inc_hourly")
    latencies = [(now - d["kafka_ts"]).total_seconds() for d in docs]
    stats = {
        "steps": laps.steps,
        "n_customers": len(customers),
        "n_prior": len(prior_rows),
        "n_prior_merged": len(merged),
        "n_seen": len(seen),
    }
    serving.record_latency(batch_id, source, now, latencies, stats)
    return len(docs)


def process_batch(kafka_rows: DataFrame, batch_id: int) -> None:
    # Phiên Spark riêng của truy vấn speed (Spark tạo khi khởi động truy vấn)
    spark = kafka_rows.sparkSession
    for key, value in SPEED_SQL_CONF.items():
        spark.conf.set(key, value)
    # persist (không localCheckpoint): dữ liệu tính ở job đầu tiên cần nó, không tốn một job riêng
    kafka_rows = kafka_rows.select("topic", "value", "timestamp", "partition").coalesce(1).persist()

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
