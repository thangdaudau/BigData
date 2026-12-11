"""Bộ điều phối: đọc `meta`, chạy batch của ngày đã đóng và huấn luyện lại (mục 3).

`python3 -m fraud_lambda.orchestrator [--until D]`. Có biến `SPARK_IMAGE` (chạy trong cụm
Kubernetes) thì mỗi job là một SparkApplication, không thì gọi spark-submit (compose).
"""

from __future__ import annotations

import argparse
import os
import subprocess
import time
from datetime import datetime
from pathlib import Path
from typing import Protocol

from fraud_lambda import serving
from fraud_lambda.config import (
    KAFKA_PARTITIONS,
    LATE_EVENT,
    SIM_DAYS,
    SPARK_MASTER_URL,
    TOPICS,
    TRAIN_EVERY_DAYS,
    TRAIN_FIRST_DAY,
    day_end,
)
from fraud_lambda.orchestrator import sparkapp

JOBS = Path(__file__).resolve().parent.parent / "jobs"
SPARK_SUBMIT = os.environ.get("SPARK_SUBMIT", "/opt/spark/bin/spark-submit")
SUBMIT_CONF = {
    "spark.driver.memory": os.environ.get("SPARK_DRIVER_MEMORY", "512m"),
    "spark.executor.memory": os.environ.get("SPARK_EXECUTOR_MEMORY", "512m"),
    "spark.cores.max": os.environ.get("SPARK_CORES_MAX", "1"),
}
POLL_SECONDS = 2.0


def topic_mark(parts: dict[int, datetime], n_partitions: int) -> datetime | None:
    """Mốc của topic: nhỏ nhất qua các partition; partition nào chưa có nhịp thì chưa có mốc."""
    if any(p not in parts for p in range(n_partitions)):
        return None
    return min(parts[p] for p in range(n_partitions))


def closed_through(marks: dict[str, dict[int, datetime]], n_partitions: int) -> int:
    """Ngày mới nhất đã đóng: mốc của cả ba topic vượt quá cuối ngày cộng ngưỡng trễ L."""
    topic_marks = [topic_mark(marks.get(t, {}), n_partitions) for t in TOPICS]
    if any(m is None for m in topic_marks):
        return -1
    low = min(m for m in topic_marks if m is not None)
    day = -1
    while day + 1 < SIM_DAYS and low >= day_end(day + 1) + LATE_EVENT:
        day += 1
    return day


def train_due(day: int) -> bool:
    return day >= TRAIN_FIRST_DAY and (day - TRAIN_FIRST_DAY) % TRAIN_EVERY_DAYS == 0


def latest_due(t_batch: int, done: int) -> int | None:
    """Lần huấn luyện mới nhất cần chạy (sau `done`), tính đến ngày `t_batch`."""
    due = [d for d in range(done + 1, t_batch + 1) if train_due(d)]
    return due[-1] if due else None


def submit(job: str, day: int) -> list[str]:
    conf = [arg for k, v in SUBMIT_CONF.items() for arg in ("--conf", f"{k}={v}")]
    return [SPARK_SUBMIT, "--master", SPARK_MASTER_URL, *conf, str(JOBS / job), "--day", str(day)]


class Job(Protocol):
    def poll(self) -> int | None:
        """Mã thoát nếu job đã xong, None nếu còn chạy."""
        ...


class Launcher(Protocol):
    def start(self, job: str, day: int) -> Job: ...


class SparkSubmit:
    """Gọi spark-submit tới Spark master của compose."""

    def start(self, job: str, day: int) -> Job:
        return subprocess.Popen(submit(job, day))


class SparkOperator:
    """Tạo SparkApplication cho Spark Operator trong cụm Kubernetes."""

    def __init__(self, image: str) -> None:
        self.image = image
        self.cluster = sparkapp.Cluster()
        # Job còn sót từ bộ điều phối trước (vd Pod bị dựng lại) sẽ chạy trùng với job mới
        self.cluster.delete_launched()

    def start(self, job: str, day: int) -> Job:
        name = f"{Path(job).stem}-{day}-{int(time.time())}"
        self.cluster.create(sparkapp.application(name, JOBS / job, day, self.image))
        return sparkapp.SparkAppJob(self.cluster, name)


def make_launcher() -> Launcher:
    image = os.environ.get("SPARK_IMAGE")
    return SparkOperator(image) if image else SparkSubmit()


def run(launcher: Launcher, job: str, day: int) -> int:
    """Chạy job và chờ đến khi xong, trả mã thoát."""
    j = launcher.start(job, day)
    while (code := j.poll()) is None:
        time.sleep(POLL_SECONDS)
    return code


def main(until: int) -> None:
    serving.ensure_indexes()
    launcher = make_launcher()
    train_done = int((serving.get_meta("train") or {}).get("done_day", -1))
    running: tuple[int, Job] | None = None
    pending: int | None = latest_due(serving.get_t_batch(), train_done)
    while True:
        t_batch: int = serving.get_t_batch()
        if running is not None and (code := running[1].poll()) is not None:
            train_day: int = running[0]
            if code == 0:
                serving.set_meta("train", {"done_day": train_day})
            else:
                print(f"Huấn luyện ngày {train_day} lỗi (mã {code}), chạy lại")
                pending = train_day if pending is None else max(train_day, pending)
            running = None
        if running is None and pending is not None:
            print(f"Huấn luyện ngày {pending}")
            running = (pending, launcher.start("train.py", pending))
            pending = None
        if t_batch >= until and running is None and pending is None:
            print(f"Đã xử lý đến ngày {until}")
            return

        day: int = t_batch + 1
        if day <= min(until, closed_through(serving.read_marks(), KAFKA_PARTITIONS)):
            print(f"Batch ngày {day}")
            started = time.time()
            rc = run(launcher, "daily.py", day)
            print(f"Batch ngày {day}: mã {rc}, {time.time() - started:.0f} s")
            if rc == 0 and train_due(day):
                pending = day
            continue
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--until", type=int, default=SIM_DAYS - 1, help="ngày cuối cần xử lý")
    main(parser.parse_args().until)
