"""Bộ phát lại: gửi giao dịch A, B và nhãn phản hồi vào Kafka theo thời gian nén.

Chạy từ thư mục gốc dự án:
`python -m fraud_lambda.replay.producer [--days N] [--first-day D] [--sample F]`.
Hệ số nén lấy từ biến môi trường `REPLAY_ALPHA` (mặc định 382), cùng giá trị với các thành phần
khác. File trạng thái (`--state`) giữ T0 (giờ thật và thời gian mô phỏng lúc bắt đầu phát) và
mốc đã phát, cập nhật mỗi giây sau khi Kafka xác nhận mọi sự kiện đã gửi. Chạy lại thì đồng hồ mô
phỏng vẫn tính từ T0: các sự kiện của khoảng đã dừng được gửi ngay, rồi phát theo nhịp thường.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import time
import zlib
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Protocol

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from fraud_lambda.config import (
    ALPHA,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_PARTITIONS,
    LABEL_DELAY_DAYS,
    SIM_DAYS,
    SIM_START,
    TOPIC_A,
    TOPIC_B,
    TOPIC_LABELS,
    TOPICS,
)
from fraud_lambda.sources import day_file

FMT = "%Y-%m-%d %H:%M:%S"
LABEL_DELAY = timedelta(days=LABEL_DELAY_DAYS)


@dataclass(frozen=True, order=True)
class Event:
    time: datetime  # thời gian mô phỏng của sự kiện
    seq: int  # thứ tự trong cùng thời điểm (giữ thứ tự ổn định)
    topic: str
    key: str
    value: dict[str, Any]


def wall_time(t_event: datetime, t0_sim: datetime, t0_wall: float, alpha: float) -> float:
    """Thời điểm thật (epoch giây) gửi sự kiện có thời gian mô phỏng `t_event`."""
    return t0_wall + (t_event - t0_sim).total_seconds() / alpha


def sim_now(wall: float, t0_sim: datetime, t0_wall: float, alpha: float) -> datetime:
    return t0_sim + timedelta(seconds=alpha * (wall - t0_wall))


def keep_customer(customer_id: str, sample: float) -> bool:
    """Lấy mẫu khách ổn định theo mã (cùng khách luôn được chọn hoặc bỏ ở mọi ngày)."""
    return sample >= 1 or zlib.crc32(customer_id.encode()) < sample * 2**32


def _rows(path: Path, columns: list[str] | None = None) -> list[dict[str, Any]]:
    table = pq.read_table(path, columns=columns)
    for name in ("TX_AMOUNT", "transaction_amount", "session_duration_sec"):
        if name in table.column_names:
            i = table.schema.get_field_index(name)
            rounded = pc.round(table[name].cast(pa.float64()), 2)
            table = table.set_column(i, name, rounded)
    return table.to_pylist()


def tx_events(prepared: Path, day: int, sample: float, sources: str) -> Iterator[Event]:
    """Giao dịch của ngày `day` của các nguồn trong `sources` và nhãn của giao dịch gian lận ngày
    `day - 7` của chúng, chưa xếp theo thời gian."""
    for source, topic in (("A", TOPIC_A), ("B", TOPIC_B)):
        if source not in sources:
            continue
        time_col, id_col, cust_col, label_col = (
            ("TX_DATETIME", "TRANSACTION_ID", "CUSTOMER_ID", "TX_FRAUD")
            if source == "A"
            else ("transaction_datetime", "transaction_id", "customer_id", "is_fraud")
        )
        for i, row in enumerate(_rows(day_file(prepared / source, day))):
            cust = str(row[cust_col])
            if not keep_customer(cust, sample):
                continue
            t: datetime = row.pop(time_col)
            del row[label_col]
            value = {time_col: t.strftime(FMT), **row}
            yield Event(t, i, topic, cust, value)
        if day >= LABEL_DELAY_DAYS:
            past = day_file(prepared / source, day - LABEL_DELAY_DAYS)
            for i, row in enumerate(_rows(past, [time_col, id_col, cust_col, label_col])):
                if row[label_col] != 1 or not keep_customer(str(row[cust_col]), sample):
                    continue
                feedback: datetime = row[time_col] + LABEL_DELAY
                tx_id = str(row[id_col])
                value = {
                    "SOURCE": source,
                    "TRANSACTION_ID": tx_id,
                    "TX_FRAUD": 1,
                    "FEEDBACK_DATETIME": feedback.strftime(FMT),
                }
                yield Event(feedback, i, TOPIC_LABELS, f"{source}:{tx_id}", value)


def events(
    prepared: Path,
    days: int,
    sample: float,
    after: datetime | None,
    sources: str = "AB",
    first_day: int = 0,
) -> Iterator[Event]:
    """Mọi sự kiện của các nguồn trong `sources` từ ngày `first_day` đến hết ngày `days - 1`,
    xếp theo thời gian mô phỏng, bỏ các sự kiện ≤ `after`."""
    first = first_day if after is None else max(first_day, (after - SIM_START).days)
    for day in range(first, days):
        for e in sorted(tx_events(prepared, day, sample, sources)):
            if after is None or e.time > after:
                yield e


@dataclass(frozen=True)
class State:
    t0_wall: float  # giờ thật (epoch giây) lúc bắt đầu phát lần đầu
    t0_sim: datetime  # thời gian mô phỏng ứng với t0_wall
    sent: datetime  # mọi sự kiện có thời gian mô phỏng ≤ sent đã được Kafka xác nhận


def load_state(path: Path) -> State | None:
    """Trạng thái của lần chạy trước (None nếu chưa có file)."""
    if not path.exists():
        return None
    d = json.loads(path.read_text())
    return State(
        d["t0_wall"], datetime.strptime(d["t0_sim"], FMT), datetime.strptime(d["t_sim"], FMT)
    )


def save_state(path: Path, state: State) -> None:
    """Ghi file tạm rồi đổi tên, để bị ngắt giữa chừng cũng không để lại file hỏng."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(
        json.dumps(
            {
                "t0_wall": state.t0_wall,
                "t0_sim": state.t0_sim.strftime(FMT),
                "t_sim": state.sent.strftime(FMT),
            }
        )
    )
    os.replace(tmp, path)


def sent_until(cutoff: datetime, nxt: Event | None) -> datetime:
    """Mốc tiến độ (theo giây) khi đã gửi mọi sự kiện có thời gian ≤ `cutoff` đứng trước `nxt`,
    sự kiện đầu tiên chưa gửi: mọi sự kiện có thời gian ≤ mốc đã được gửi. Các sự kiện cùng giây
    với `nxt` đã gửi thì lần chạy sau gửi lại."""
    if nxt is None:
        return cutoff
    return min(cutoff, (nxt.time - timedelta(microseconds=1)).replace(microsecond=0))


class Delivery(Protocol):
    def add_errback(self, fn: Callable[[BaseException], object], /) -> object: ...


class Producer(Protocol):
    def send(self, topic: str, *, key: str, value: dict[str, Any]) -> Delivery: ...
    def flush(self) -> None: ...


class DeliveryError(RuntimeError):
    """Kafka không nhận một sự kiện sau mọi lần gửi lại."""


def run(
    producer: Producer,
    pending: Iterator[Event],
    state_path: Path,
    t0_wall: float,
    t0_sim: datetime,
    clock: Callable[[], float] = time.time,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Gửi các sự kiện của `pending` (đã xếp theo thời gian) đúng lúc theo đồng hồ mô phỏng tính
    từ T0; sự kiện đã quá giờ được gửi ngay. Mỗi giây chờ Kafka xác nhận mọi sự kiện đã gửi rồi
    mới lưu tiến độ; có sự kiện gửi lỗi thì dừng bằng `DeliveryError`, không lưu tiến độ qua nó.
    Trả về số sự kiện đã gửi."""
    failures: list[BaseException] = []
    nxt = next(pending, None)
    sent = saves = 0
    next_save = clock() + 1
    while True:
        cutoff = sim_now(clock(), t0_sim, t0_wall, ALPHA).replace(microsecond=0)
        # Lúc phát dồn, vẫn dừng gửi mỗi giây để lưu tiến độ
        while nxt is not None and nxt.time <= cutoff and clock() < next_save:
            producer.send(nxt.topic, key=nxt.key, value=nxt.value).add_errback(failures.append)
            sent += 1
            nxt = next(pending, None)
        if clock() >= next_save or nxt is None:
            producer.flush()
            if failures:
                raise DeliveryError(f"{len(failures)} sự kiện gửi lỗi") from failures[0]
            save_state(state_path, State(t0_wall, t0_sim, sent_until(cutoff, nxt)))
            next_save = clock() + 1
            saves += 1
            if saves % 10 == 0:
                print(f"{cutoff}: đã gửi {sent} sự kiện")
            if nxt is None:
                return sent
            continue
        sleep(max(0.0, min(next_save, wall_time(nxt.time, t0_sim, t0_wall, ALPHA)) - clock()))


# Hai hàm dưới import thư viện Kafka bên trong: job nạp sẵn (jobs/preload.py) dùng tx_events
# trong image Spark, image này không cài thư viện Kafka cho Python


def create_topics() -> None:
    from kafka import KafkaAdminClient
    from kafka.admin import NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    for topic in TOPICS:
        with contextlib.suppress(TopicAlreadyExistsError):
            admin.create_topics([NewTopic(topic, KAFKA_PARTITIONS, 1)])
    admin.close()


def replay(
    prepared: Path, days: int, first_day: int, sample: float, state_path: Path, sources: str
) -> None:
    from kafka import KafkaProducer

    # Bản tin chỉ được xác nhận khi mọi bản sao đang đồng bộ (ít nhất min.insync.replicas) đã ghi;
    # gửi lỗi (broker dừng, partition đổi leader) thì gửi lại, mỗi kết nối một yêu cầu để giữ thứ
    # tự trong partition
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda k: str(k).encode(),
        value_serializer=lambda v: json.dumps(v).encode(),
        linger_ms=20,
        acks="all",
        retries=30,
        retry_backoff_ms=1000,
        max_in_flight_requests_per_connection=1,
    )
    state = load_state(state_path)
    if state is None:
        t0_wall, t0_sim, after = time.time(), SIM_START + timedelta(days=first_day), None
    else:
        t0_wall, t0_sim, after = state.t0_wall, state.t0_sim, state.sent
    t0 = datetime.fromtimestamp(t0_wall, timezone.utc)
    print(
        f"Phát từ {sim_now(time.time(), t0_sim, t0_wall, ALPHA):{FMT}} đến hết ngày {days - 1}, "
        f"α = {ALPHA}; T0 = {t0:{FMT}} UTC ↔ {t0_sim:{FMT}}, đã phát tới {after or '-'}"
    )
    sent = run(
        producer,
        events(prepared, days, sample, after, sources, first_day),
        state_path,
        t0_wall,
        t0_sim,
        time.time,
        time.sleep,
    )
    producer.close()
    print(f"Xong: {sent} sự kiện")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepared", type=Path, default=Path("data/prepared"))
    parser.add_argument("--days", type=int, default=SIM_DAYS, help="số ngày phát, tính từ ngày 0")
    parser.add_argument(
        "--first-day",
        type=int,
        default=0,
        help="ngày bắt đầu phát (các ngày trước đó nạp sẵn bằng jobs/preload.py)",
    )
    parser.add_argument("--sample", type=float, default=1.0, help="tỷ lệ khách được phát")
    parser.add_argument(
        "--state", type=Path, default=Path("data/replay/state.json"), help="file lưu tiến độ phát"
    )
    parser.add_argument(
        "--source", choices=["A", "B"], help="chỉ phát giao dịch và nhãn của một nguồn"
    )
    parser.add_argument(
        "--create-topics", action="store_true", help="chỉ tạo topic (chạy trước Spark)"
    )
    args = parser.parse_args()
    if args.create_topics:
        create_topics()
    else:
        replay(
            args.prepared, args.days, args.first_day, args.sample, args.state, args.source or "AB"
        )
