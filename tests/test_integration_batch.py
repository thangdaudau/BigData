"""Thử nhỏ: Tác vụ 1 cho 29 ngày, Tác vụ 2 ở ngày 27, rồi Speed chấm điểm ngày 28 bằng mô hình
vừa huấn luyện và Tác vụ 1 của ngày 28 so đặc trưng Speed với Batch.

Cần MongoDB và Data Lake trên đĩa:
    LAKE_URI=file:///tmp/... MONGO_DB=fraud_it MONGO_URI=... pytest -m integration
"""

import json
import time
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from test_sources import write_raw_b

from fraud_lambda import serving
from fraud_lambda.config import LAKE_URI, MONGO_DB, SIM_START, TOPICS, features_path
from fraud_lambda.jobs.bronze import bronze_path, parse, to_bronze
from fraud_lambda.jobs.daily import run_day
from fraud_lambda.jobs.speed import process_batch
from fraud_lambda.jobs.train import run_train
from fraud_lambda.replay.producer import Event, events
from fraud_lambda.sources import A_generator, B_preparer

pytestmark = pytest.mark.integration
N_DAYS = 29
TRAIN_DAY = 27
KAFKA_SCHEMA = "topic string, value string, timestamp timestamp, partition int"


@pytest.fixture(scope="module")
def prepared(tmp_path_factory: pytest.TempPathFactory) -> Path:
    if not LAKE_URI.startswith("file://") or MONGO_DB == "fraud":
        pytest.skip("cần LAKE_URI=file://... và MONGO_DB riêng cho thử nghiệm")
    serving.db().client.drop_database(MONGO_DB)
    root = tmp_path_factory.mktemp("prepared")
    A_generator.generate(root / "A", n_customers=300, n_terminals=600, radius=8.0, n_days=N_DAYS)
    raw = root / "raw.parquet"
    write_raw_b(raw, 6000)
    B_preparer.prepare(raw, root / "B", n_days=N_DAYS, chunk_row_groups=10)
    return root


def kafka_rows(spark: SparkSession, evs: list[Event]) -> DataFrame:
    """Bản tin như Spark đọc từ Kafka (value là JSON của bộ phát lại), chia ngẫu nhiên thành 3
    partition: giao dịch của cùng một khách nằm ở nhiều partition."""
    now = datetime(2026, 1, 1)
    rows = [(e.topic, json.dumps(e.value), now, 0) for e in evs]
    return spark.createDataFrame(rows, KAFKA_SCHEMA).repartition(3)


def write_bronze(spark: SparkSession, evs: list[Event]) -> None:
    df = kafka_rows(spark, evs).cache()
    for topic in TOPICS:
        msgs = parse(df.where(df["topic"] == topic), topic)
        to_bronze(msgs, topic).write.mode("append").partitionBy("day").parquet(bronze_path(topic))
    df.unpersist()


@pytest.fixture(scope="module")
def pipeline_run(spark: SparkSession, prepared: Path) -> Iterator[None]:
    evs = list(events(prepared, N_DAYS, 1.0, None))
    day28 = SIM_START + timedelta(days=TRAIN_DAY + 1)
    write_bronze(spark, [e for e in evs if e.time < day28])
    started = time.time()
    for day in range(TRAIN_DAY + 1):
        run_day(spark, day)
        if day == 2:
            print(f"3 ngày đầu: {time.time() - started:.0f} s")
    run_train(spark, TRAIN_DAY)

    # Speed chấm điểm ngày 28 theo 4 micro-batch, rồi bronze ngày 28 và batch của ngày 28
    today = [e for e in evs if e.time >= day28 and e.topic != "fraud_feedbacks"]
    size = len(today) // 4 + 1
    for batch_id, start in enumerate(range(0, len(today), size)):
        process_batch(kafka_rows(spark, today[start : start + size]), batch_id)
    write_bronze(spark, [e for e in evs if e.time >= day28])
    run_day(spark, TRAIN_DAY + 1)
    print(f"Tổng: {time.time() - started:.0f} s")
    yield


def test_integration_counts(pipeline_run: None) -> None:
    metrics = list(serving.db()[serving.DAILY_METRICS].find())
    assert len(metrics) == 2 * N_DAYS
    last_day = SIM_START + timedelta(days=N_DAYS - 1)
    for m in metrics:
        assert m["n_bronze"] == m["n_silver"] + m["n_quarantine"] + m["n_duplicates"]
        assert m["n_silver"] > 0
        # Tác vụ 1 của ngày sau đếm bản ghi đến muộn; ngày cuối không có ngày sau
        assert m.get("n_late") == (None if m["day"] == last_day else 0)
    assert serving.get_t_batch() == N_DAYS - 1


def test_integration_model_and_speed(spark: SparkSession, pipeline_run: None) -> None:
    for source in "AB":
        model = serving.get_meta(f"model:{source}")
        assert model is not None and model["version"] == f"day{TRAIN_DAY:03d}"
        ev = serving.get_meta(f"eval:{source}:day{TRAIN_DAY:03d}")
        assert ev is not None and ev["n_train"] > 0 and ev["pr_auc"] is not None
        print(source, {k: ev[k] for k in ("n_train", "n_test", "pr_auc", "cp_at_100")})
        n_gold = spark.read.parquet(features_path(source)).count()
        assert n_gold == sum(
            m["n_silver"] for m in serving.db()[serving.DAILY_METRICS].find({"source": source})
        )
    scored = serving.db()[serving.SCORED]
    assert scored.count_documents({"risk_score": None}) == 0
    assert scored.count_documents({}) > 0


def test_integration_speed_runs_on_executors(spark: SparkSession, pipeline_run: None) -> None:
    """Mỗi micro-batch của mỗi nguồn ghi kết quả từ đủ các partition song song của Spark."""
    docs = list(serving.db()[serving.SPEED_LATENCY].find())
    assert len(docs) == 2 * 4
    for d in docs:
        assert d["n_partitions"] == spark.sparkContext.defaultParallelism > 1, d["_id"]


def test_integration_speed_matches_batch(pipeline_run: None) -> None:
    for source in "AB":
        m = serving.db()[serving.DAILY_METRICS].find_one(
            {"_id": f"{(SIM_START + timedelta(days=N_DAYS - 1)).date()}|{source}"}
        )
        assert m is not None
        assert m["n_compared"] == m["n_silver"]
        assert m["feature_mismatch_rate"] == 0.0
