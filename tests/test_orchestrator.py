from datetime import timedelta

from fraud_lambda.config import LATE_EVENT, TOPIC_A, TOPIC_B, TOPIC_LABELS, day_end
from fraud_lambda.orchestrator.__main__ import closed_through, latest_due, train_due


def test_closed_through() -> None:
    end1 = day_end(1) + LATE_EVENT  # ngày 1 đóng khi mốc chạm thời điểm này
    assert closed_through({TOPIC_A: end1, TOPIC_B: end1}) == 1
    # Lấy mốc nhỏ hơn trong hai topic giao dịch
    assert closed_through({TOPIC_A: end1, TOPIC_B: end1 - timedelta(seconds=1)}) == 0
    # Topic nhãn không tham gia
    assert closed_through({TOPIC_A: end1, TOPIC_B: end1, TOPIC_LABELS: day_end(0)}) == 1
    # Thiếu mốc của một topic giao dịch thì chưa ngày nào đóng
    assert closed_through({TOPIC_A: end1, TOPIC_LABELS: end1}) == -1


def test_train_schedule() -> None:
    assert [d for d in range(50) if train_due(d)] == [27, 34, 41, 48]
    assert latest_due(40, -1) == 34
    assert latest_due(40, 34) is None
    assert latest_due(26, -1) is None
