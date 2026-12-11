from datetime import date

import pytest
from pyspark.sql import SparkSession

from fraud_lambda.jobs.train import Split, card_precision_at_k, split_days


def test_split_days() -> None:
    # Ngày thứ 28 (chỉ số 27): huấn luyện 0–6, bỏ trống 7–13, kiểm tra 14–20
    assert split_days(27) == Split(0, 6, 14, 20)
    assert split_days(100) == Split(20, 79, 87, 93)


def test_card_precision_at_k(spark: SparkSession) -> None:
    d1, d2 = date(2018, 5, 1), date(2018, 5, 2)
    rows = [
        # Ngày 1: thẻ c1 (gian lận) điểm 0,9; c2 (hợp pháp) 0,8; c3 (gian lận) 0,1
        (d1, "c1", 0.9, 1),
        (d1, "c1", 0.2, 0),
        (d1, "c2", 0.8, 0),
        (d1, "c3", 0.1, 1),
        # Ngày 2: c1 có giao dịch gian lận điểm thấp nhưng điểm cao nhất của thẻ là 0,7
        (d2, "c1", 0.7, 0),
        (d2, "c1", 0.05, 1),
        (d2, "c2", 0.6, 1),
    ]
    df = spark.createDataFrame(
        rows, "day date, customer_id string, risk_score double, TX_FRAUD int"
    )
    # k = 2: ngày 1 có c1, c2 → 1/2; ngày 2 có c1, c2 → 2/2
    assert card_precision_at_k(df, 2) == pytest.approx((0.5 + 1.0) / 2)
