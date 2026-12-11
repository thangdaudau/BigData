from datetime import datetime, timedelta

from fraud_lambda.config import LATE_EVENT, TOPICS, day_end
from fraud_lambda.orchestrator.__main__ import closed_through, latest_due, topic_mark, train_due


def test_topic_mark_needs_every_partition() -> None:
    t = datetime(2018, 4, 2)
    assert topic_mark({0: t, 1: t}, 3) is None
    assert topic_mark({0: t, 1: t - timedelta(hours=1), 2: t}, 3) == t - timedelta(hours=1)


def test_closed_through() -> None:
    end1 = day_end(1) + LATE_EVENT  # ngày 1 đóng khi mốc chạm thời điểm này
    marks = {t: {0: end1, 1: end1, 2: end1} for t in TOPICS}
    assert closed_through(marks, 3) == 1
    marks[TOPICS[2]][1] = end1 - timedelta(seconds=1)
    assert closed_through(marks, 3) == 0
    del marks[TOPICS[0]]
    assert closed_through(marks, 3) == -1


def test_train_schedule() -> None:
    assert [d for d in range(50) if train_due(d)] == [27, 34, 41, 48]
    assert latest_due(40, -1) == 34
    assert latest_due(40, 34) is None
    assert latest_due(26, -1) is None
