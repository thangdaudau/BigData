"""Speed Layer: chuẩn hóa, tính đặc trưng và chấm điểm từng micro-batch (mục 3.3)."""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any

from pymongo import UpdateOne
from pymongo.errors import BulkWriteError
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.types import DateType, DoubleType, LongType, StructField, StructType

from fraud_lambda import serving
from fraud_lambda.config import (
    CHECKPOINTS,
    HEARTBEAT,
    SPEED_TRIGGER,
    TOPIC_A,
    TOPIC_B,
    TX_TOPIC,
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

PRIOR_SCHEMA = "customer_id string, hour timestamp, nb_tx long, sum_amount double"
TERMINAL_SCHEMA = StructType(
    [
        StructField("terminal_id", LongType()),
        StructField("day", DateType()),
        *[StructField(c, DoubleType()) for c in TERMINAL_FEATURES],
    ]
)

# Mô hình hiện hành đã nạp: nguồn → (phiên bản, mô hình)
_models: dict[str, tuple[str, PipelineModel]] = {}


def current_model(source: str) -> tuple[str, PipelineModel] | None:
    """Mô hình hiện hành của nguồn theo `meta`; phiên bản đổi thì nạp lại."""
    doc = serving.get_meta(f"model:{source}")
    if doc is None:
        return None
    cached = _models.get(source)
    if cached is None or cached[0] != doc["version"]:
        _models[source] = (doc["version"], PipelineModel.load(doc["path"]))
    return _models[source]


def prior_hourly(
    spark: SparkSession, customers: list[str], first_hour: datetime, last_hour: datetime
) -> DataFrame:
    """Tổng hợp theo giờ của các khách, hợp nhất theo `T_batch`: giờ thuộc ngày ≤ T_batch lấy
    từ `customer_hourly_batch`, còn lại từ `customer_hourly_speed`."""
    t_batch_end = day_end(serving.get_t_batch())
    lo = first_hour - timedelta(hours=MAX_WINDOW_HOURS)
    d = serving.db()
    rows: list[tuple[Any, ...]] = []
    for coll, hours in (
        (serving.HOURLY_BATCH, {"$gte": lo, "$lte": last_hour, "$lt": t_batch_end}),
        (serving.HOURLY_SPEED, {"$gte": max(lo, t_batch_end), "$lte": last_hour}),
    ):
        for doc in d[coll].find({"customer_id": {"$in": customers}, "hour": hours}):
            rows.append((doc["customer_id"], doc["hour"], doc["nb_tx"], doc["sum_amount"]))
    return spark.createDataFrame(rows, PRIOR_SCHEMA)


def terminal_lookup(spark: SparkSession, keys: list[tuple[int, date]]) -> DataFrame:
    ids = [serving.terminal_id_key(t, datetime(d.year, d.month, d.day)) for t, d in keys]
    rows = [
        (doc["terminal_id"], doc["day"].date(), *[float(doc[c]) for c in TERMINAL_FEATURES])
        for doc in serving.db()[serving.TERMINAL].find({"_id": {"$in": ids}})
    ]
    return spark.createDataFrame(rows, TERMINAL_SCHEMA)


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
    """Một lệnh `$inc` cho mỗi (khách, giờ); bỏ qua nếu micro-batch này đã cộng rồi."""
    totals: dict[tuple[str, datetime], list[float]] = defaultdict(lambda: [0, 0.0])
    for doc in docs:
        hour = doc["event_time"].replace(minute=0, second=0, microsecond=0)
        t = totals[(doc["customer_id"], hour)]
        t[0] += 1
        t[1] += doc["amount"]
    ops: list[UpdateOne] = [
        UpdateOne(
            {
                "_id": serving.hourly_id(cust, hour),
                "$or": [{"last_batch_id": {"$lt": batch_id}}, {"last_batch_id": None}],
            },
            {
                "$inc": {"nb_tx": int(nb), "sum_amount": amount},
                "$set": {"customer_id": cust, "hour": hour, "last_batch_id": batch_id},
            },
            upsert=True,
        )
        for (cust, hour), (nb, amount) in totals.items()
    ]
    if not ops:
        return
    try:
        serving.db()[serving.HOURLY_SPEED].bulk_write(ops, ordered=False)
    except BulkWriteError as e:
        # Trùng khóa: document đã có last_batch_id ≥ batch_id, tức micro-batch đã được cộng
        if any(err["code"] != 11000 for err in e.details["writeErrors"]):
            raise


def process_source(spark: SparkSession, kafka_rows: DataFrame, source: str, batch_id: int) -> int:
    topic = TX_TOPIC[source]
    msgs = parse(kafka_rows.where(F.col("topic") == topic), topic)
    msgs = msgs.where(F.col(HEARTBEAT).isNull()).drop("partition")
    tx = normalize(msgs, source).valid.localCheckpoint()
    bounds = tx.agg(
        F.min(F.date_trunc("hour", "event_time")), F.max(F.date_trunc("hour", "event_time"))
    ).first()
    if bounds is None or bounds[0] is None:
        return 0
    customers = [r[0] for r in tx.select("customer_id").distinct().collect()]
    prior = prior_hourly(spark, customers, bounds[0], bounds[1])
    terminal = None
    if source == "A":
        keys = tx.select("terminal_id", F.to_date("event_time")).distinct().collect()
        terminal = terminal_lookup(spark, [(r[0], r[1]) for r in keys])
    scored, version = score(build_features(tx, prior, terminal), source)
    columns = [*SILVER_COLUMNS[source], "kafka_ts", *COMPUTED_FEATURES[source], "risk_score"]
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    docs: list[dict[str, Any]] = [
        {"_id": r["tx_id"], **r.asDict(), "model_version": version, "scored_at": now}
        for r in scored.select(*columns).collect()
    ]
    serving.upsert_many(serving.db()[serving.SCORED], docs)
    add_hourly_speed(docs, batch_id)
    latencies = [(now - d["kafka_ts"]).total_seconds() for d in docs]
    serving.record_latency(batch_id, source, now, latencies)
    return len(docs)


def process_batch(kafka_rows: DataFrame, batch_id: int) -> None:
    spark = kafka_rows.sparkSession
    kafka_rows = kafka_rows.select("topic", "value", "timestamp", "partition").localCheckpoint()
    for source in ("A", "B"):
        process_source(spark, kafka_rows, source, batch_id)


def start_speed(spark: SparkSession) -> StreamingQuery:
    return (
        kafka_stream(spark, f"{TOPIC_A},{TOPIC_B}")
        .writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", f"{CHECKPOINTS}/speed")
        .trigger(processingTime=SPEED_TRIGGER)
        .queryName("speed")
        .start()
    )
