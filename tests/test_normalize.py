from datetime import datetime
from typing import Any

import pytest
from pyspark.sql import SparkSession

from fraud_lambda.normalize import normalize, split, to_common
from fraud_lambda.schema import B_CATEGORICAL, MESSAGE_A, MESSAGE_B, SILVER_COLUMNS


def a_msg(tx: int | None, ts: str | None, amount: float | None, cust: int | None = 7) -> Any:
    return (tx, ts, cust, 42, amount)


def test_normalize_a(spark: SparkSession) -> None:
    rows = [
        a_msg(1, "2018-04-01 10:00:00", 10.0),
        a_msg(1, "2018-04-01 10:00:00", 10.0),  # gửi lặp
        a_msg(2, "2018-04-02 11:30:00", 5.5),
        a_msg(None, "2018-04-01 10:00:00", 1.0),
        a_msg(3, None, 1.0),
        a_msg(4, "not a time", 1.0),
        a_msg(5, "2018-04-01 10:00:00", 0.0),
        a_msg(6, "2018-04-01 10:00:00", None),
        a_msg(7, "2018-10-01 00:00:00", 1.0),
        a_msg(8, "2018-04-01 10:00:00", 1.0, cust=None),
    ]
    out = normalize(spark.createDataFrame(rows, MESSAGE_A), "A")
    valid = sorted(out.valid.collect(), key=lambda r: r["tx_id"])
    assert out.valid.columns == SILVER_COLUMNS["A"]
    assert [r["tx_id"] for r in valid] == ["A:1", "A:2"]
    assert valid[0]["customer_id"] == "A:7"
    assert valid[0]["event_time"] == datetime(2018, 4, 1, 10)
    assert valid[1]["amount"] == 5.5
    assert valid[0]["terminal_id"] == 42
    reasons = {r["TRANSACTION_ID"]: r["reason"] for r in out.quarantine.collect()}
    assert reasons == {
        None: "missing_id",
        3: "missing_time",
        4: "missing_time",
        5: "bad_amount",
        6: "bad_amount",
        7: "out_of_range",
        8: "missing_id",
    }
    assert "TX_AMOUNT" in out.quarantine.columns


def test_normalize_b(spark: SparkSession) -> None:
    cats = [f"{c}_v" for c in B_CATEGORICAL]
    row = ("TXN_1", "2018-06-14 19:42:07", "CUST_A_1", 109.24, 50.9, 0, 1059, *cats)
    out = normalize(spark.createDataFrame([row], MESSAGE_B), "B")
    (r,) = out.valid.collect()
    assert out.valid.columns == SILVER_COLUMNS["B"]
    assert r["tx_id"] == "B:TXN_1"
    assert r["customer_id"] == "B:CUST_A_1"
    assert r["source"] == "B"
    assert r["merchant_category"] == "merchant_category_v"
    assert r["account_age_days"] == 1059
    assert out.quarantine.count() == 0


def test_dedupe_keeps_customer_partitioning(
    spark: SparkSession, capsys: pytest.CaptureFixture[str]
) -> None:
    """Khung chung đã chia theo customer_id (Speed Layer) thì bỏ lặp không chia lại dữ liệu."""
    rows = [a_msg(1, "2018-04-01 10:00:00", 10.0), a_msg(1, "2018-04-01 10:00:00", 10.0)]
    common = to_common(spark.createDataFrame(rows, MESSAGE_A), "A").repartition(2, "customer_id")
    valid = split(common, "A").valid
    assert valid.count() == 1
    valid.explain()
    plan = capsys.readouterr().out
    assert plan.count("Exchange") == 1, plan
