from datetime import date, datetime, timedelta

from run_report import (
    Segment,
    daily_runs,
    loss_check,
    parse_line,
    recovery_end,
    replay_segments,
    to_sim,
)

from fraud_lambda.config import ALPHA

T = datetime(2026, 12, 14, 6, 0)


def test_parse_line_formats() -> None:
    # kubectl logs --timestamps: RFC 3339, 9 chữ số thập phân, Z
    assert parse_line("2026-12-14T06:00:01.123456789Z Batch ngày 3") == (
        datetime(2026, 12, 14, 6, 0, 1, 123456),
        "Batch ngày 3",
    )
    # journalctl -o short-iso-precise: có múi giờ, đổi về UTC
    t, text = parse_line("2026-12-14T13:00:00.5+07:00 ip-10-0-0-1 python3[7]: Phát từ x")
    assert t == datetime(2026, 12, 14, 6, 0, 0, 500000)
    assert text.endswith("Phát từ x")
    assert parse_line("Batch ngày 3") == (None, "Batch ngày 3")


def test_to_sim_follows_latest_start() -> None:
    lines = [
        (T, "python3[7]: Phát từ 2018-04-01 00:00:00 đến hết ngày 182, α = 382"),
        (T + timedelta(seconds=600), "python3[9]: Phát từ 2018-04-02 00:00:00 đến hết ngày 182"),
    ]
    segs = replay_segments(lines)
    assert segs == [
        Segment(T, datetime(2018, 4, 1)),
        Segment(T + timedelta(seconds=600), datetime(2018, 4, 2)),
    ]
    assert to_sim(segs, T - timedelta(seconds=1)) is None
    assert to_sim(segs, T + timedelta(seconds=10)) == datetime(2018, 4, 1) + timedelta(
        seconds=10 * ALPHA
    )
    # Sau lần chạy lại, thời gian mô phỏng tính từ chỗ bộ phát làm tiếp
    assert to_sim(segs, T + timedelta(seconds=610)) == datetime(2018, 4, 2) + timedelta(
        seconds=10 * ALPHA
    )


def series(values: list[float], start: datetime, step: int = 60) -> list[tuple[datetime, float]]:
    return [(start + timedelta(seconds=i * step), v) for i, v in enumerate(values)]


def test_recovery_end() -> None:
    fault = T + timedelta(hours=1)
    before = series([2.0] * 60, T)  # p99 của micro-batch 2 giây trong 1 giờ trước lỗi
    # Driver dừng 1 phút không có micro-batch, rồi độ trễ lên 35 giây, giảm dần, về 1,9 ở phút 6
    after = series([35.0, 20.0, 8.0, 3.0, 1.9, 2.0], fault + timedelta(minutes=2))
    assert recovery_end(before + after, fault) == fault + timedelta(minutes=6)
    # Không vượt mức nền: hồi phục ngay
    assert recovery_end(before + series([1.5, 2.0, 1.8], fault), fault) == fault
    # Chưa trở về mức nền trong 1 giờ
    assert recovery_end(before + series([30.0] * 70, fault), fault) is None


def test_daily_runs_keeps_last_run() -> None:
    lines = [
        (T, "Batch ngày 64"),  # bộ điều phối bị xóa giữa chừng, không có dòng kết thúc
        (T + timedelta(seconds=90), "Batch ngày 64"),
        (T + timedelta(seconds=215), "Batch ngày 64: mã 0, 124 s"),
        (None, "Batch ngày 65"),
        (None, "Batch ngày 65: mã 0, 130 s"),
    ]
    runs = daily_runs(lines)
    assert runs[64].start == T + timedelta(seconds=90)
    assert runs[64].seconds == 125
    assert runs[65].start is None and runs[65].seconds == 130


def test_loss_check_counts_late_and_duplicates() -> None:
    d1, d2 = datetime(2018, 5, 1), datetime(2018, 5, 2)
    metrics = [
        {"source": "A", "day": d1, "n_bronze": 1002, "n_duplicates": 4, "n_late": 0},
        # 3 giao dịch ngày 1 vào bronze sau khi ngày 1 đóng, đếm ở document ngày 2
        {"source": "A", "day": d2, "n_bronze": 900, "n_duplicates": 0, "n_late": 3},
    ]
    prepared = {("A", date(2018, 5, 1)): (1001, 9), ("A", date(2018, 5, 2)): (899, 7)}
    assert loss_check(metrics, prepared) == [
        ("A", date(2018, 5, 1), 1001, 1001),
        ("A", date(2018, 5, 2), 900, 899),
    ]
