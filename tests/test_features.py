from datetime import date, datetime, timedelta
from typing import Any

import numpy as np
import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fraud_lambda.config import SIM_START
from fraud_lambda.features import (
    build_features,
    customer_feature_rows,
    customer_features,
    hourly_aggregates,
    terminal_features,
    time_features,
)
from fraud_lambda.jobs.speed import PRIOR_SCHEMA, merge_prior
from fraud_lambda.schema import CUSTOMER_FEATURES, TERMINAL_FEATURES

TX_SCHEMA = "tx_id string, customer_id string, event_time timestamp, amount double"


def random_tx(n_days: int, n: int, seed: int = 0) -> list[tuple[str, str, datetime, float]]:
    """Giao dịch ngẫu nhiên của 4 khách trong `n_days` ngày; mỗi giây có tối đa một giao dịch."""
    rng = np.random.default_rng(seed)
    seconds = rng.choice(n_days * 86400, n, replace=False)
    seconds.sort()
    return [
        (
            f"t{i}",
            f"A:{int(rng.integers(4))}",
            SIM_START + timedelta(seconds=int(s)),
            float(np.round(rng.uniform(1, 100), 2)),
        )
        for i, s in enumerate(seconds)
    ]


def brute_force(rows: list[tuple[str, str, datetime, float]], tx_id: str) -> dict[str, float]:
    _, cust, t, amount = next(r for r in rows if r[0] == tx_id)
    hour = t.replace(minute=0, second=0)
    out: dict[str, float] = {}
    for n in (1, 7, 30):
        lo = hour - timedelta(hours=24 * n - 1)
        win = [r[3] for r in rows if r[1] == cust and lo <= r[2] <= t]
        out[f"CUSTOMER_ID_NB_TX_{n}DAY_WINDOW"] = len(win)
        out[f"CUSTOMER_ID_AVG_AMOUNT_{n}DAY_WINDOW"] = sum(win) / len(win)
    out["CUSTOMER_ID_AMOUNT_RATIO_30DAY_WINDOW"] = (
        amount / out["CUSTOMER_ID_AVG_AMOUNT_30DAY_WINDOW"]
    )
    return out


def features_by_id(df: DataFrame) -> dict[str, dict[str, Any]]:
    return {r["tx_id"]: r.asDict() for r in df.collect()}


def test_customer_features_match_brute_force(spark: SparkSession) -> None:
    rows = random_tx(9, 300)
    last_day = SIM_START + timedelta(days=8)
    df = spark.createDataFrame(rows, TX_SCHEMA)
    prior = hourly_aggregates(df.where(F.col("event_time") < F.lit(last_day)))
    today = df.where(F.col("event_time") >= F.lit(last_day))
    got = features_by_id(customer_features(today, prior))
    assert len(got) == today.count() > 0
    for tx_id, feats in got.items():
        want = brute_force(rows, tx_id)
        for name in CUSTOMER_FEATURES:
            assert feats[name] == pytest.approx(want[name]), (tx_id, name)


def test_merged_prior_gives_same_features(spark: SparkSession) -> None:
    """Speed Layer gộp tổng hợp giờ (merge_prior) trước khi tính đặc trưng: kết quả không đổi."""
    rows = random_tx(35, 3000, seed=2)
    micro = rows[-40:]  # micro-batch: 40 giao dịch cuối, trải qua vài giờ
    start = micro[0][2]
    prior_rows = [
        r.asDict()
        for r in hourly_aggregates(
            spark.createDataFrame([r for r in rows if r[2] < start], TX_SCHEMA)
        ).collect()
    ]
    tx_hours: dict[str, list[datetime]] = {}
    for _, cust, t, _ in micro:
        tx_hours.setdefault(cust, []).append(t.replace(minute=0, second=0))
    merged = merge_prior(prior_rows, {c: sorted(set(h)) for c, h in tx_hours.items()})
    assert len(merged) < len(prior_rows) / 10

    def frame(prior: list[dict[str, Any]]) -> DataFrame:
        cols = PRIOR_SCHEMA.fieldNames()
        return spark.createDataFrame([tuple(r[c] for c in cols) for r in prior], PRIOR_SCHEMA)

    tx = spark.createDataFrame(micro, TX_SCHEMA)
    want = features_by_id(customer_features(tx, frame(prior_rows)))
    got = features_by_id(customer_features(tx, frame(merged)))
    assert got.keys() == want.keys()
    for tx_id, feats in want.items():
        for name in CUSTOMER_FEATURES:
            assert got[tx_id][name] == pytest.approx(feats[name], rel=1e-9), (tx_id, name)


def test_python_customer_features_match_spark(spark: SparkSession) -> None:
    """Speed Layer tính đặc trưng khách hàng bằng Python trong từng partition: cùng kết quả với
    customer_features (Batch), với tổng hợp giờ gốc lẫn đã gộp."""
    rows = random_tx(35, 3000, seed=3)
    micro = rows[-60:]
    start = micro[0][2]
    prior_rows = [
        r.asDict()
        for r in hourly_aggregates(
            spark.createDataFrame([r for r in rows if r[2] < start], TX_SCHEMA)
        ).collect()
    ]
    want = features_by_id(
        customer_features(
            spark.createDataFrame(micro, TX_SCHEMA),
            spark.createDataFrame(
                [tuple(r[c] for c in PRIOR_SCHEMA.fieldNames()) for r in prior_rows], PRIOR_SCHEMA
            ),
        )
    )
    keys = ("tx_id", "customer_id", "event_time", "amount")
    tx: list[dict[str, Any]] = [dict(zip(keys, r, strict=True)) for r in micro]
    tx_hours: dict[str, list[datetime]] = {}
    for r in tx:
        tx_hours.setdefault(r["customer_id"], []).append(
            r["event_time"].replace(minute=0, second=0)
        )
    merged = merge_prior(prior_rows, {c: sorted(set(h)) for c, h in tx_hours.items()})
    for prior in (prior_rows, merged):
        got = customer_feature_rows(tx, prior)
        assert len(got) == len(tx) == len(want)
        for r, feats in zip(tx, got, strict=True):
            assert set(feats) == set(CUSTOMER_FEATURES)
            for name in CUSTOMER_FEATURES:
                assert feats[name] == pytest.approx(want[r["tx_id"]][name], rel=1e-9), name


def test_batch_and_speed_give_same_features(spark: SparkSession) -> None:
    """Batch tính cả ngày một lần; Speed tính từng micro-batch, cộng dồn tổng hợp theo giờ."""
    rows = random_tx(3, 400, seed=1)
    df = spark.createDataFrame(rows, TX_SCHEMA)
    day2 = SIM_START + timedelta(days=2)
    prior = hourly_aggregates(df.where(F.col("event_time") < F.lit(day2)))
    today_rows = [r for r in rows if r[2] >= day2]
    batch = features_by_id(customer_features(spark.createDataFrame(today_rows, TX_SCHEMA), prior))

    speed: dict[str, dict[str, Any]] = {}
    seen: list[tuple[str, str, datetime, float]] = []
    size = len(today_rows) // 7 + 1
    for start in range(0, len(today_rows), size):
        micro = today_rows[start : start + size]
        speed_prior = prior.unionByName(hourly_aggregates(spark.createDataFrame(seen, TX_SCHEMA)))
        speed |= features_by_id(
            customer_features(spark.createDataFrame(micro, TX_SCHEMA), speed_prior)
        )
        seen += micro

    assert batch.keys() == speed.keys()
    for tx_id, feats in batch.items():
        for name in CUSTOMER_FEATURES:
            assert speed[tx_id][name] == pytest.approx(feats[name], rel=1e-9), (tx_id, name)


def test_time_features(spark: SparkSession) -> None:
    rows = [
        ("a", "A:1", datetime(2018, 4, 7, 6, 59), 1.0),  # thứ Bảy, 6:59
        ("b", "A:1", datetime(2018, 4, 9, 7, 0), 1.0),  # thứ Hai, 7:00
    ]
    got = features_by_id(time_features(spark.createDataFrame(rows, TX_SCHEMA)))
    assert (got["a"]["TX_DURING_WEEKEND"], got["a"]["TX_DURING_NIGHT"]) == (1, 1)
    assert (got["b"]["TX_DURING_WEEKEND"], got["b"]["TX_DURING_NIGHT"]) == (0, 0)


def test_terminal_features(spark: SparkSession) -> None:
    # Ngày đích 40: cửa sổ n ngày kết thúc ở ngày 31; nhãn chỉ tính nếu phản hồi ≤ ngày 38
    def tx(tx_id: str, terminal: int, day: int) -> tuple[str, int, datetime]:
        return (tx_id, terminal, SIM_START + timedelta(days=day, hours=12))

    silver = spark.createDataFrame(
        [
            tx("x1", 1, 31),  # trong cả 3 cửa sổ, gian lận
            tx("x2", 1, 31),
            tx("x3", 1, 27),  # chỉ trong cửa sổ 7 và 30 ngày, gian lận
            tx("x4", 1, 1),  # trong cửa sổ 30 ngày
            tx("x5", 1, 32),  # sau cửa sổ
            tx("x6", 1, 31),  # gian lận nhưng nhãn về muộn
            tx("y1", 2, 10),  # terminal 2 chỉ có giao dịch ngoài cửa sổ 1 và 7 ngày
        ],
        "tx_id string, terminal_id long, event_time timestamp",
    )

    def label(tx_id: str, day: int) -> tuple[str, date]:
        return (tx_id, (SIM_START + timedelta(days=day)).date())

    labels = spark.createDataFrame(
        [label("x1", 38), label("x3", 34), label("x6", 39), label("y9", 1)],
        "tx_id string, feedback_day date",
    )
    got = {r["terminal_id"]: r.asDict() for r in terminal_features(silver, labels, 40).collect()}
    assert set(got) == {1, 2}
    t1, t2 = got[1], got[2]
    assert t1["day"] == (SIM_START + timedelta(days=40)).date()
    assert t1["TERMINAL_ID_NB_TX_1DAY_WINDOW"] == 3
    assert t1["TERMINAL_ID_RISK_1DAY_WINDOW"] == pytest.approx(1 / 3)
    assert t1["TERMINAL_ID_NB_TX_7DAY_WINDOW"] == 4
    assert t1["TERMINAL_ID_RISK_7DAY_WINDOW"] == pytest.approx(2 / 4)
    assert t1["TERMINAL_ID_NB_TX_30DAY_WINDOW"] == 4  # ngày 1 nằm ngoài cửa sổ 2..31
    assert t2["TERMINAL_ID_NB_TX_1DAY_WINDOW"] == 0
    assert t2["TERMINAL_ID_RISK_1DAY_WINDOW"] == 0
    assert t2["TERMINAL_ID_NB_TX_30DAY_WINDOW"] == 1


def test_build_features_fills_missing_terminal(spark: SparkSession) -> None:
    tx = spark.createDataFrame(
        [("A:1", "A", datetime(2018, 4, 3, 1), "A:9", 10.0, 5)],
        "tx_id string, source string, event_time timestamp, customer_id string, "
        "amount double, terminal_id long",
    )
    prior = spark.createDataFrame(
        [], "customer_id string, hour timestamp, nb_tx long, sum_amount double"
    )
    terminal = spark.createDataFrame(
        [(6, date(2018, 4, 3), *[1.0] * 6)],
        "terminal_id long, day date, " + ", ".join(f"{c} double" for c in TERMINAL_FEATURES),
    )
    (row,) = build_features(tx, prior, terminal).collect()
    assert all(row[c] == 0.0 for c in TERMINAL_FEATURES)
    assert row["CUSTOMER_ID_NB_TX_1DAY_WINDOW"] == 1
    assert row["CUSTOMER_ID_AMOUNT_RATIO_30DAY_WINDOW"] == 1.0
