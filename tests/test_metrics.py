import json
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession

from fraud_lambda.config import TOPIC_A
from fraud_lambda.jobs.bronze import batch_min, offsets_behind, parse
from fraud_lambda.orchestrator import sparkapp
from fraud_lambda.serving import latency_buckets, latency_quantiles


def test_batch_min_skips_bad_times(spark: SparkSession) -> None:
    times = ["2018-04-02 08:00:00", "2018-04-02 07:30:00", "not a time", None]
    rows = [
        (TOPIC_A, json.dumps({"TRANSACTION_ID": i, "TX_DATETIME": t}), datetime(2026, 1, 1), 0)
        for i, t in enumerate(times)
    ]
    schema = "topic string, value string, timestamp timestamp, partition int"
    kafka = spark.createDataFrame(rows, schema)
    (row,) = parse(kafka, TOPIC_A).agg(batch_min(TOPIC_A)).collect()
    assert row["min"] == datetime(2018, 4, 2, 7, 30)


def test_latency_quantiles() -> None:
    # 90 giao dịch trễ 0,05 giây (ô 0), 9 trễ 1,23 giây (ô 12), 1 trễ 7 giây (ô 70)
    buckets = latency_buckets([0.05] * 90 + [1.23] * 9 + [7.0])
    assert buckets == {"0": 90, "12": 9, "70": 1}
    assert latency_quantiles(buckets, (0.5, 0.95, 0.99, 1.0)) == [0.1, 1.3, 1.3, 7.1]


def test_offsets_behind_takes_max_over_sources() -> None:
    sources = [
        {"metrics": {"maxOffsetsBehindLatest": "12", "avgOffsetsBehindLatest": "4.0"}},
        {"metrics": {"maxOffsetsBehindLatest": "30"}},
    ]
    assert offsets_behind(sources) == 30
    assert offsets_behind([{"metrics": {}}]) is None


def test_spark_application() -> None:
    app = sparkapp.application("daily-5-1", Path("/opt/spark/apps/jobs/daily.py"), 5, "u/img:1")
    spec = app["spec"]
    assert app["metadata"]["labels"] == {sparkapp.LABEL: "orchestrator"}
    assert spec["mainApplicationFile"] == "local:///opt/spark/apps/jobs/daily.py"
    assert spec["arguments"] == ["--day", "5"]
    assert spec["image"] == "u/img:1"
    for role in ("driver", "executor"):
        assert spec[role]["envFrom"] == [{"configMapRef": {"name": sparkapp.CONFIG_MAP}}]
