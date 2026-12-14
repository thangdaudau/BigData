import sys
import time
import types
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from test_sources import write_raw_b

import fraud_lambda.replay.producer as producer_mod
from fraud_lambda.config import ALPHA, SIM_START, TOPIC_A, TOPIC_B, TOPIC_LABELS
from fraud_lambda.replay.producer import (
    DeliveryError,
    Event,
    State,
    events,
    keep_customer,
    load_state,
    replay,
    run,
    save_state,
    sent_until,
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
    s = State(1797178918.484861, SIM_START, t)
    save_state(path, s)
    assert load_state(path) == s
    save_state(path, State(s.t0_wall, s.t0_sim, t + timedelta(seconds=1)))
    assert load_state(path) == State(s.t0_wall, s.t0_sim, t + timedelta(seconds=1))
    assert [p.name for p in path.parent.iterdir()] == ["state.json"]


def test_sent_until() -> None:
    cutoff = SIM_START + timedelta(hours=1)

    def at(t: datetime) -> Event:
        return Event(t, 0, TOPIC_A, "c", {})

    assert sent_until(cutoff, None) == cutoff
    # Sự kiện kế tiếp đã quá giờ (đang phát dồn): mốc dừng ở giây trước nó
    assert sent_until(cutoff, at(SIM_START + timedelta(minutes=5))) == SIM_START + timedelta(
        minutes=4, seconds=59
    )
    assert sent_until(cutoff, at(SIM_START + timedelta(minutes=5, microseconds=300))) == (
        SIM_START + timedelta(minutes=5)
    )
    assert sent_until(cutoff, at(cutoff + timedelta(seconds=3))) == cutoff
    assert sent_until(cutoff, at(cutoff)) == cutoff - timedelta(seconds=1)


# --- vòng phát (run) với producer và đồng hồ giả ---


class Clock:
    """Giờ thật giả: mỗi lần đọc trôi `tick` giây, `sleep` trôi đúng khoảng ngủ."""

    def __init__(self, start: float, tick: float = 1e-4) -> None:
        self.t, self.tick = start, tick

    def __call__(self) -> float:
        self.t += self.tick
        return self.t

    def sleep(self, d: float) -> None:
        self.t += d


class Crash(Exception):
    """Tiến trình bộ phát lại chết giữa chừng."""


class FakeDelivery:
    def __init__(self) -> None:
        self.errbacks: list[Callable[[BaseException], object]] = []

    def add_errback(self, fn: Callable[[BaseException], object], /) -> object:
        self.errbacks.append(fn)
        return self


def ident(topic: str, value: dict[str, Any]) -> str:
    """Mã của một sự kiện: `id` của sự kiện dựng tay, không thì topic và nội dung bản tin."""
    return str(value["id"]) if "id" in value else f"{topic}|{sorted(value.items())}"


class FakeProducer:
    """Giữ bản tin trong bộ đệm tới `flush`; bản tin thứ `fail_at` (đếm từ 0) bị Kafka từ chối,
    lần gửi thứ `crash_at` làm tiến trình chết."""

    def __init__(self, clock: Clock, fail_at: int = -1, crash_at: int = -1) -> None:
        self.clock, self.fail_at, self.crash_at = clock, fail_at, crash_at
        self.n = 0
        self.buffer: list[tuple[str, FakeDelivery]] = []
        self.acked: list[str] = []
        self.sent_at: dict[str, float] = {}

    def send(self, topic: str, *, key: str, value: dict[str, Any]) -> FakeDelivery:
        if self.n == self.crash_at:
            raise Crash
        d = FakeDelivery()
        tx = ident(topic, value)
        self.buffer.append((tx if self.n != self.fail_at else "", d))
        self.sent_at.setdefault(tx, self.clock.t)
        self.n += 1
        return d

    def flush(self) -> None:
        for tx, d in self.buffer:
            if tx:
                self.acked.append(tx)
            else:
                for fn in d.errbacks:
                    fn(RuntimeError("NotLeaderForPartitionError"))
        self.buffer = []


def make_events(n: int, step: timedelta, start: datetime = SIM_START) -> list[Event]:
    """n sự kiện, mỗi giây mô phỏng có hai sự kiện liền nhau, cách nhau `step`."""
    return [
        Event(start + step * (i // 2), i, TOPIC_A, f"c{i % 7}", {"id": f"t{i}"}) for i in range(n)
    ]


def check_saves(
    monkeypatch: pytest.MonkeyPatch,
    evs: list[Event],
    producer: FakeProducer,
    before: FakeProducer | None = None,
) -> list[State]:
    """Ghi lại mọi lần lưu tiến độ và kiểm: mọi sự kiện có thời gian ≤ mốc đã được xác nhận (ở
    lần chạy này hoặc lần chạy `before`)."""
    saves: list[State] = []

    def save(path: Path, state: State) -> None:
        acked = set(producer.acked) | set(before.acked if before else [])
        missing = [e for e in evs if e.time <= state.sent and e.value["id"] not in acked]
        assert not missing, f"lưu mốc {state.sent} khi chưa xác nhận {missing[:3]}"
        saves.append(state)
        save_state(path, state)

    monkeypatch.setattr(producer_mod, "save_state", save)
    return saves


def remaining(evs: list[Event], state: State | None) -> Iterator[Event]:
    return iter([e for e in evs if state is None or e.time > state.sent])


def test_run_follows_the_clock(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    evs = make_events(400, timedelta(minutes=1))
    clock = Clock(1000.0)
    prod = FakeProducer(clock)
    saves = check_saves(monkeypatch, evs, prod)
    state_path = tmp_path / "state.json"
    assert run(prod, iter(evs), state_path, 1000.0, SIM_START, clock, clock.sleep) == 400
    assert prod.acked == [e.value["id"] for e in evs]
    for e in evs:
        due = wall_time(e.time, SIM_START, 1000.0, ALPHA)
        assert due - 1e-3 <= prod.sent_at[e.value["id"]] <= due + 0.01
    state = load_state(state_path)
    assert state is not None and state.sent >= evs[-1].time
    assert (state.t0_wall, state.t0_sim) == (1000.0, SIM_START)
    # Lưu tiến độ khoảng mỗi giây thật
    assert len(saves) >= int(wall_time(evs[-1].time, SIM_START, 1000.0, ALPHA) - 1000.0)


def test_failed_delivery_stops_before_saving_past_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    evs = make_events(400, timedelta(minutes=1))
    state_path = tmp_path / "state.json"
    clock = Clock(1000.0)
    first = FakeProducer(clock, fail_at=150)
    check_saves(monkeypatch, evs, first)
    with pytest.raises(DeliveryError):
        run(first, iter(evs), state_path, 1000.0, SIM_START, clock, clock.sleep)
    state = load_state(state_path)
    assert state is not None and state.sent < evs[150].time
    assert "t150" not in first.acked

    # systemd chạy lại tiến trình: gửi lại từ mốc đã lưu, không mất sự kiện nào
    clock.t += 10
    second = FakeProducer(clock)
    check_saves(monkeypatch, evs, second, first)
    run(second, remaining(evs, state), state_path, state.t0_wall, state.t0_sim, clock, clock.sleep)
    assert {e.value["id"] for e in evs} == set(first.acked) | set(second.acked)
    # Chỉ gửi lại các sự kiện sau mốc đã lưu
    assert all(e.time > state.sent for e in evs if e.value["id"] in second.acked)


def test_restart_catches_up_from_t0(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    evs = make_events(2000, timedelta(minutes=1))
    state_path = tmp_path / "state.json"
    t0 = 1000.0
    clock = Clock(t0)
    first = FakeProducer(clock, crash_at=500)
    check_saves(monkeypatch, evs, first)
    with pytest.raises(Crash):
        run(first, iter(evs), state_path, t0, SIM_START, clock, clock.sleep)
    state = load_state(state_path)
    assert state is not None

    # Máy dừng 30 giây thật (≈ 3,2 giờ mô phỏng) rồi chạy lại
    restart = clock.t + 30
    clock.t = restart
    second = FakeProducer(clock)
    check_saves(monkeypatch, evs, second, first)
    run(second, remaining(evs, state), state_path, state.t0_wall, state.t0_sim, clock, clock.sleep)
    assert {e.value["id"] for e in evs} == set(first.acked) | set(second.acked)

    caught_up = sim_now(restart, SIM_START, t0, ALPHA)
    backlog = [e for e in evs if state.sent < e.time <= caught_up]
    later = [e for e in evs if e.time > caught_up]
    assert len(backlog) > 100 and later
    # Phần tồn gửi ngay khi chạy lại, phần sau gửi đúng giờ tính từ T0 ban đầu
    assert all(second.sent_at[e.value["id"]] < restart + 1 for e in backlog)
    for e in later:
        due = wall_time(e.time, SIM_START, t0, ALPHA)
        assert due - 1e-3 <= second.sent_at[e.value["id"]] <= due + 0.01


def test_catch_up_saves_progress_every_second(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 30.000 sự kiện đã quá giờ; mỗi lần đọc đồng hồ tốn 0,1 ms nên phát dồn mất vài giây thật
    evs = make_events(30000, timedelta(seconds=1))
    clock = Clock(1000.0 + 86400 / ALPHA)
    prod = FakeProducer(clock)
    saves = check_saves(monkeypatch, evs, prod)
    run(prod, iter(evs), tmp_path / "state.json", 1000.0, SIM_START, clock, clock.sleep)
    assert prod.acked == [e.value["id"] for e in evs]
    marks = [s.sent for s in saves]
    assert len(marks) >= 3 and marks == sorted(marks)
    # Các lần lưu giữa chừng nằm trước sự kiện cuối: tiến độ được lưu trong lúc phát dồn
    assert marks[-2] < evs[-1].time


# --- replay(): đọc trạng thái, cấu hình producer, đặt T0 ---


class KafkaStub(FakeProducer):
    """Thay KafkaProducer của thư viện kafka."""

    last: "KafkaStub | None" = None
    crash_at_next = -1

    def __init__(self, **config: Any) -> None:
        super().__init__(Clock(0.0), crash_at=KafkaStub.crash_at_next)
        self.config = config
        KafkaStub.last = self

    def close(self) -> None:
        pass


@pytest.fixture
def kafka_stub(monkeypatch: pytest.MonkeyPatch) -> type[KafkaStub]:
    mod = types.ModuleType("kafka")
    setattr(mod, "KafkaProducer", KafkaStub)  # noqa: B010 (gán thuộc tính cho module giả)
    monkeypatch.setitem(sys.modules, "kafka", mod)
    KafkaStub.last, KafkaStub.crash_at_next = None, -1
    return KafkaStub


def test_replay_resumes_on_the_t0_clock(
    prepared: Path,
    tmp_path: Path,
    kafka_stub: type[KafkaStub],
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # T0 cách đây 30 ngày mô phỏng: mọi sự kiện còn lại của 9 ngày đã quá giờ, được phát dồn ngay,
    # bộ phát lại không phải chờ lần nào
    def no_wait(d: float) -> None:
        raise AssertionError(f"bộ phát lại chờ {d:.1f} giây thay vì phát dồn")

    monkeypatch.setattr(time, "sleep", no_wait)
    path = tmp_path / "state.json"
    t0_wall = time.time() - 30 * 86400 / ALPHA
    sent = SIM_START + timedelta(days=3, hours=5)
    save_state(path, State(t0_wall, SIM_START, sent))
    replay(prepared, N_DAYS, 0, 1.0, path, "AB")

    stub = kafka_stub.last
    assert stub is not None
    assert stub.config["acks"] == "all"
    assert stub.config["retries"] > 0
    assert stub.config["max_in_flight_requests_per_connection"] == 1
    expected = [ident(e.topic, e.value) for e in events(prepared, N_DAYS, 1.0, sent)]
    assert expected and stub.acked == expected
    state = load_state(path)
    assert state is not None
    assert (state.t0_wall, state.t0_sim) == (t0_wall, SIM_START)
    assert state.sent >= SIM_START + timedelta(days=N_DAYS - 1)
    # Dòng "Phát từ" ghi đồng hồ mô phỏng lúc chạy lại (≈ ngày 30), không phải mốc đã phát
    first = capsys.readouterr().out.splitlines()[0]
    assert first.startswith(f"Phát từ {(SIM_START + timedelta(days=30)):%Y-%m-%d}")


def test_replay_first_start_sets_t0(
    prepared: Path, tmp_path: Path, kafka_stub: type[KafkaStub], capsys: pytest.CaptureFixture[str]
) -> None:
    kafka_stub.crash_at_next = 0
    before = time.time()
    with pytest.raises(Crash):
        replay(prepared, N_DAYS, 8, 1.0, tmp_path / "state.json", "AB")
    first = capsys.readouterr().out.splitlines()[0]
    start = SIM_START + timedelta(days=8)
    assert first.startswith(f"Phát từ {start:%Y-%m-%d %H:%M:%S}")
    t0 = datetime.strptime(first.split("T0 = ")[1][:19], "%Y-%m-%d %H:%M:%S")
    assert abs(t0.replace(tzinfo=timezone.utc).timestamp() - before) < 2
    assert f"↔ {start:%Y-%m-%d %H:%M:%S}" in first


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
