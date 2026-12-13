"""Thí nghiệm mở rộng ngang: chạy một job Batch Layer với số executor cho trước, chờ xong, in một
dòng JSON kết quả (`notes/final-run-plan.md` mục 6).

Chạy trong Pod bộ điều phối (có quyền tạo SparkApplication và đọc MongoDB), script đẩy qua stdin:

    kubectl exec -i -n fraud deploy/orchestrator -- python3 - daily.py 181 4 < tools/scale_run.py

Tham số: job (`daily.py` hoặc `train.py`), ngày, số executor. Job chạy lại ghi đè số liệu của
ngày đó (`daily_metrics` với `daily.py`, mô hình và kết quả đánh giá với `train.py`), nên chỉ
chạy sau khi đã xuất số liệu của lượt chạy.
"""

from __future__ import annotations

import json
import os
import sys
import time
from datetime import timedelta

from fraud_lambda import serving
from fraud_lambda.config import SIM_START, SOURCES
from fraud_lambda.orchestrator import sparkapp
from fraud_lambda.orchestrator.__main__ import JOBS

POLL_SECONDS = 5


def main(job: str, day: int, executors: int) -> None:
    name = f"scale-{job.removesuffix('.py')}-{day}-e{executors}-{int(time.time())}"
    body = sparkapp.application(name, JOBS / job, day, os.environ["SPARK_IMAGE"])
    body["spec"]["executor"]["instances"] = executors
    cluster = sparkapp.Cluster()
    started = time.time()
    cluster.create(body)
    run = sparkapp.SparkAppJob(cluster, name)
    while (code := run.poll()) is None:
        time.sleep(POLL_SECONDS)
    out: dict[str, object] = {
        "job": job,
        "day": day,
        "executors": executors,
        "code": code,
        "wall_seconds": round(time.time() - started, 1),
    }
    if job == "daily.py":
        day_key = (SIM_START + timedelta(days=day)).date().isoformat()
        doc = serving.db()[serving.DAILY_METRICS].find_one({"_id": f"{day_key}|B"}) or {}
        out |= {"batch_seconds": doc.get("batch_seconds"), "steps": doc.get("steps")}
    else:
        for source in SOURCES:
            ev = serving.get_meta(f"eval:{source}:day{day:03d}") or {}
            out[f"train_seconds_{source}"] = ev.get("train_seconds")
            out[f"n_train_{source}"] = ev.get("n_train")
    print(json.dumps(out), flush=True)


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]), int(sys.argv[3]))
