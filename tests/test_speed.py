import re
from datetime import datetime, timedelta
from typing import Any

import pytest
from pyspark.sql import SparkSession

from fraud_lambda.jobs.speed import SPEED_SQL_CONF, merge_prior, speed_features, without_batch
from fraud_lambda.serving import Laps

HOUR = datetime(2018, 5, 1, 10)


def window_sums(rows: list[dict[str, Any]], cust: str, h: datetime) -> list[tuple[int, float]]:
    """(số giao dịch, tổng tiền) của khách trong cửa sổ 1, 7, 30 ngày kết thúc ở giờ `h`."""
    out: list[tuple[int, float]] = []
    for n in (1, 7, 30):
        win = [
            r
            for r in rows
            if r["customer_id"] == cust and h - timedelta(hours=24 * n - 1) <= r["hour"] <= h
        ]
        out.append((sum(r["nb_tx"] for r in win), sum(r["sum_amount"] for r in win)))
    return out


def test_merge_prior_keeps_every_window_sum() -> None:
    # Khách c1 có giao dịch ở giờ HOUR và HOUR + 2 trong micro-batch; tổng hợp giờ của c1 mỗi 5 giờ
    # trong 40 ngày trước, thêm một giờ giữa hai giờ giao dịch. Khách c2 chỉ có giờ HOUR.
    rows: list[dict[str, Any]] = [
        {
            "customer_id": c,
            "hour": HOUR - timedelta(hours=k),
            "nb_tx": k % 3 + 1,
            "sum_amount": 1.5 * k,
        }
        for c in ("c1", "c2")
        for k in range(0, 40 * 24, 5)
    ]
    rows.append(
        {"customer_id": "c1", "hour": HOUR + timedelta(hours=1), "nb_tx": 2, "sum_amount": 7.0}
    )
    tx_hours = {"c1": [HOUR, HOUR + timedelta(hours=2)], "c2": [HOUR]}

    merged = merge_prior(rows, tx_hours)

    for cust, hours in tx_hours.items():
        for h in hours:
            got = window_sums(merged, cust, h)
            want = window_sums(rows, cust, h)
            assert [g[0] for g in got] == [w[0] for w in want], (cust, h)
            assert [g[1] for g in got] == pytest.approx([w[1] for w in want]), (cust, h)
    # c2 (một giờ giao dịch): 3 khoảng giữa các mốc cửa sổ; dòng ngoài mọi cửa sổ bị bỏ
    assert sum(r["customer_id"] == "c2" for r in merged) == 3
    assert sum(r["customer_id"] == "c1" for r in merged) <= 7
    assert all(set(r) == {"customer_id", "hour", "nb_tx", "sum_amount"} for r in merged)
    # Gộp từng phần (mỗi ngày một phần, như khi đọc từng collection) rồi gộp lại: như gộp một lần
    by_day: dict[object, list[dict[str, Any]]] = {}
    for r in rows:
        by_day.setdefault(r["hour"].date(), []).append(r)
    parts = [m for day_rows in by_day.values() for m in merge_prior(day_rows, tx_hours)]
    assert sorted(map(str, merge_prior(parts, tx_hours))) == sorted(map(str, merged))


def test_replayed_batch_does_not_count_itself() -> None:
    # Micro-batch 5 cộng 2 giao dịch (15,0) vào giờ đã có 3 giao dịch (30,0) của micro-batch 4,
    # rồi driver dừng trước khi Spark ghi nhận micro-batch 5
    doc = {
        "customer_id": "c1",
        "hour": HOUR,
        "nb_tx": 5,
        "sum_amount": 45.0,
        "last_batch_id": 5,
        "batch_nb": 2,
        "batch_sum": 15.0,
    }
    replayed = without_batch(doc, 5)
    assert replayed is not None
    assert (replayed["nb_tx"], replayed["sum_amount"]) == (3, pytest.approx(30.0))
    # Giờ chỉ có giao dịch của chính micro-batch 5: lần chạy lại không thấy gì
    assert without_batch(doc | {"nb_tx": 2, "sum_amount": 15.0}, 5) is None
    # Micro-batch sau thấy đủ phần đã cộng
    assert without_batch(doc, 6) == doc
    # Document của Batch Layer không có last_batch_id
    batch_doc = {"customer_id": "c1", "hour": HOUR, "nb_tx": 4, "sum_amount": 9.5}
    assert without_batch(batch_doc, 5) == batch_doc


def test_laps_accumulate_per_step() -> None:
    laps = Laps()
    laps("a")
    laps("b")
    laps("a")
    assert set(laps.steps) == {"a", "b"}
    assert all(v >= 0 for v in laps.steps.values())


def test_speed_plan_partitions_by_customer_once(
    spark: SparkSession, capsys: pytest.CaptureFixture[str]
) -> None:
    """Giao dịch chia theo khách một lần; chỉ các bảng tra nhỏ (giao dịch đã chấm, tổng hợp giờ
    đã gộp, cặp terminal–ngày) được chia lại, bước ghi không chia lại."""
    sc = spark.sparkContext
    n = sc.defaultParallelism
    keys = ["spark.sql.shuffle.partitions", *SPEED_SQL_CONF]
    old = {k: spark.conf.get(k) for k in keys}
    spark.conf.set("spark.sql.shuffle.partitions", str(n))
    for k, v in SPEED_SQL_CONF.items():
        spark.conf.set(k, v)
    tx = (
        spark.createDataFrame(
            [("A:1", "c1", HOUR, 5.0, 7)],
            "tx_id string, customer_id string, event_time timestamp, amount double, "
            "terminal_id bigint",
        )
        .repartition(n, "customer_id")
        .dropDuplicates(["customer_id", "tx_id"])
        .persist()
    )
    try:
        counts = {k: sc.accumulator(0) for k in ("n_seen", "n_customers", "n_prior")}
        counts["n_prior_merged"] = sc.accumulator(0)
        feats = speed_features(tx, "A", 1, 0, counts)
        feats.repartition(n, "customer_id").explain()
        plan = capsys.readouterr().out
    finally:
        tx.unpersist()
        for k, v in old.items():
            if v is None:
                spark.conf.unset(k)
            else:
                spark.conf.set(k, v)
    exchanges = re.findall(
        r"\+- Exchange hashpartitioning\(([a-z_]+)#.*?(\w+), \[plan_id=(\d+)", plan
    )
    by_kind = {(col, origin) for col, origin, _ in exchanges}
    assert by_kind == {
        ("customer_id", "REPARTITION_BY_NUM"),  # chia giao dịch đầu vào (persist)
        ("customer_id", "ENSURE_REQUIREMENTS"),  # giao dịch đã chấm
        ("p_customer", "ENSURE_REQUIREMENTS"),  # tổng hợp giờ đã gộp
        ("terminal_id", "ENSURE_REQUIREMENTS"),  # cặp terminal–ngày, rồi broadcast
    }, plan
    assert len({pid for _, origin, pid in exchanges if origin == "REPARTITION_BY_NUM"}) == 1, plan
    # Bước ghi (repartition theo khách) không chia lại: không có Exchange trên phép nối terminal
    assert "Exchange" not in plan.split("BroadcastHashJoin")[0], plan
