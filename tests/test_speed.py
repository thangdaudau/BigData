from datetime import datetime

import pytest

from fraud_lambda.jobs.speed import without_batch
from fraud_lambda.serving import Laps

HOUR = datetime(2018, 5, 1, 10)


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
