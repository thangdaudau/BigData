"""Xuất số liệu của một lượt chạy ra stdout, mỗi dòng một JSON `{"c": loại, "d": document}`.

Chạy trong Pod của cụm (có sẵn code, quyền MongoDB và S3), script đẩy qua stdin:

    kubectl exec -i -n fraud deploy/dashboard -- python3 - < tools/dump_metrics.py > dump.jsonl

Loại bản ghi: các collection chỉ số (`meta`, `daily_metrics`, `daily_stats`, `stream_progress`,
`speed_latency`), `collstats` (số document, dung lượng từng collection), `s3` (số file, dung
lượng từng vùng của Data Lake), `labels` (số bản ghi nhãn ở bronze theo ngày), `dump` (thời điểm
xuất).
"""

from __future__ import annotations

import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone
from typing import Any

import pyarrow.fs as pafs
import pyarrow.parquet as pq
from bson import json_util

from fraud_lambda import config, serving

COLLECTIONS = (
    serving.META,
    serving.DAILY_METRICS,
    serving.DAILY_STATS,
    serving.STREAM_PROGRESS,
    serving.SPEED_LATENCY,
)


def emit(kind: str, doc: Any) -> None:
    sys.stdout.write(json.dumps({"c": kind, "d": json.loads(json_util.dumps(doc))}) + "\n")


def dump_mongo() -> None:
    d = serving.db()
    for name in COLLECTIONS:
        for doc in d[name].find():
            emit(name, doc)
    for name in sorted(d.list_collection_names()):
        s = d.command("collStats", name)
        emit(
            "collstats",
            {
                "name": name,
                "count": s["count"],
                "size": s["size"],
                "storage_size": s["storageSize"],
                "index_size": s["totalIndexSize"],
            },
        )


def dump_s3() -> None:
    s3 = pafs.S3FileSystem(region=os.environ["AWS_REGION"])
    files = s3.get_file_info(pafs.FileSelector(config.LAKE_BUCKET, recursive=True))
    n_files: Counter[str] = Counter()
    n_bytes: Counter[str] = Counter()
    labels: Counter[str] = Counter()
    for f in files:
        if f.type != pafs.FileType.File:
            continue
        rel = f.path.split("/", 1)[1]
        zone = "/".join(rel.split("/")[:2]) if rel.startswith("bronze/") else rel.split("/")[0]
        n_files[zone] += 1
        n_bytes[zone] += f.size or 0
        if rel.startswith("bronze/fraud_labels/day=") and rel.endswith(".parquet"):
            day = rel.split("day=")[1].split("/")[0]
            with s3.open_input_file(f.path) as fh:
                labels[day] += pq.ParquetFile(fh).metadata.num_rows
    for zone in sorted(n_files):
        emit("s3", {"zone": zone, "files": n_files[zone], "bytes": n_bytes[zone]})
    for day in sorted(labels):
        emit("labels", {"day": day, "n": labels[day]})


if __name__ == "__main__":
    emit("dump", {"at": datetime.now(timezone.utc)})
    dump_mongo()
    dump_s3()
