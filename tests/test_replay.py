from datetime import datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from test_sources import write_raw_b

from fraud_lambda.config import SIM_START, TOPIC_A, TOPIC_B, TOPIC_LABELS
from fraud_lambda.replay.producer import (
    events,
    keep_customer,
    load_state,
    save_state,
    sim_now,
    wall_time,
)
from fraud_lambda.sources import A_generator, B_preparer, day_file

N_DAYS = 9


@pytest.fixture(scope="module")
def prepared(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("prepared")
    A_generator.generate(root / "A", n_customers=300, n_terminals=600, radius=8.0, n_days=N_DAYS)
    raw = root / "raw.parquet"
    write_raw_b(raw, 3000)
    B_preparer.prepare(raw, root / "B", n_days=N_DAYS, chunk_row_groups=10)
    return root


def test_clock_round_trip() -> None:
    t0 = SIM_START
    t = SIM_START + timedelta(days=1)
    w = wall_time(t, t0, 1000.0, 183)
    assert w == pytest.approx(1000.0 + 86400 / 183)
    assert sim_now(w, t0, 1000.0, 183) == t


def test_state_round_trip(tmp_path: Path) -> None:
    path = tmp_path / "replay" / "state.json"
    assert load_state(path) is None
    t = SIM_START + timedelta(days=2, hours=3, seconds=7)
    save_state(path, t)
    assert load_state(path) == t
    save_state(path, t + timedelta(seconds=1))
    assert load_state(path) == t + timedelta(seconds=1)
    assert [p.name for p in path.parent.iterdir()] == ["state.json"]


def test_sampling_is_stable() -> None:
    ids = [f"CUST_{i}" for i in range(2000)]
    kept = [c for c in ids if keep_customer(c, 0.25)]
    assert 400 < len(kept) < 600
    assert kept == [c for c in ids if keep_customer(c, 0.25)]
    assert all(keep_customer(c, 1.0) for c in ids)


def test_events_sorted_with_delayed_labels(prepared: Path) -> None:
    evs = list(events(prepared, N_DAYS, 1.0, None))
    times = [e.time for e in evs]
    assert times == sorted(times)
    a_rows = sum(pq.read_metadata(day_file(prepared / "A", d)).num_rows for d in range(N_DAYS))
    assert sum(e.topic == TOPIC_A for e in evs) == a_rows
    assert sum(e.topic == TOPIC_B for e in evs) == 3000

    labels = [e for e in evs if e.topic == TOPIC_LABELS]
    # Nhãn chỉ có cho giao dịch gian lận của ngày 0, 1 (phát ở ngày 7, 8)
    frauds = {
        (src, str(r[id_col]), r[t_col] + timedelta(days=7))
        for src, id_col, t_col, lab in (
            ("A", "TRANSACTION_ID", "TX_DATETIME", "TX_FRAUD"),
            ("B", "transaction_id", "transaction_datetime", "is_fraud"),
        )
        for d in (0, 1)
        for r in pq.read_table(day_file(prepared / src, d)).to_pylist()
        if r[lab] == 1
    }
    got = {
        (
            e.value["SOURCE"],
            e.value["TRANSACTION_ID"],
            datetime.strptime(e.value["FEEDBACK_DATETIME"], "%Y-%m-%d %H:%M:%S"),
        )
        for e in labels
    }
    assert got == frauds and frauds
    assert all(e.key == f"{e.value['SOURCE']}:{e.value['TRANSACTION_ID']}" for e in labels)

    a = next(e for e in evs if e.topic == TOPIC_A)
    assert set(a.value) == {
        "TRANSACTION_ID",
        "TX_DATETIME",
        "CUSTOMER_ID",
        "TERMINAL_ID",
        "TX_AMOUNT",
    }
    assert a.key == str(a.value["CUSTOMER_ID"])
    b = next(e for e in evs if e.topic == TOPIC_B)
    assert set(b.value) == set(B_preparer.MESSAGE_COLUMNS)


def test_events_resume_after(prepared: Path) -> None:
    after = SIM_START + timedelta(days=3, hours=5)
    full = [e for e in events(prepared, N_DAYS, 1.0, None) if e.time > after]
    assert list(events(prepared, N_DAYS, 1.0, after)) == full


def test_events_from_first_day(prepared: Path) -> None:
    start = SIM_START + timedelta(days=8)
    full = [e for e in events(prepared, N_DAYS, 1.0, None) if e.time >= start]
    assert full
    assert list(events(prepared, N_DAYS, 1.0, None, first_day=8)) == full
    # Chạy lại sau khi đã phát một phần: tiến độ trong file trạng thái được ưu tiên
    after = start + timedelta(hours=5)
    assert list(events(prepared, N_DAYS, 1.0, after, first_day=8)) == [
        e for e in full if e.time > after
    ]


def test_sampled_labels_follow_transactions(prepared: Path) -> None:
    evs = list(events(prepared, N_DAYS, 0.3, None))
    a_customers = {e.key for e in evs if e.topic == TOPIC_A}
    assert all(keep_customer(c, 0.3) for c in a_customers)
    sent_ids = {("A", str(e.value["TRANSACTION_ID"])) for e in evs if e.topic == TOPIC_A}
    sent_ids |= {("B", str(e.value["transaction_id"])) for e in evs if e.topic == TOPIC_B}
    labelled = {
        (e.value["SOURCE"], e.value["TRANSACTION_ID"]) for e in evs if e.topic == TOPIC_LABELS
    }
    assert labelled and labelled <= sent_ids


def test_events_of_one_source(prepared: Path) -> None:
    evs = list(events(prepared, N_DAYS, 1.0, None, "A"))
    assert {e.topic for e in evs} == {TOPIC_A, TOPIC_LABELS}
    assert {e.value["SOURCE"] for e in evs if e.topic == TOPIC_LABELS} == {"A"}
    both = list(events(prepared, N_DAYS, 1.0, None))
    assert [e for e in both if e.topic == TOPIC_A] == [e for e in evs if e.topic == TOPIC_A]
