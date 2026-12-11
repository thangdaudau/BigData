"""Chuẩn bị nguồn B: lấy phần dữ liệu thô của bộ CreditTransAct, gán thời điểm, chia theo ngày.

Chạy từ thư mục gốc dự án: `python -m fraud_lambda.sources.B_preparer`.
Hai bước, chạy lại thì làm tiếp từ chỗ dừng:
1. Đọc file gốc theo từng phần. Mỗi giao dịch được gán `transaction_datetime`: ngày ngẫu nhiên đều
   trong khoảng mô phỏng, giờ ngẫu nhiên đều trong khung giờ gốc `time_of_transaction`. Mỗi phần
   ghi thành các file tạm theo ngày trong `<out>/_tmp/`, xong phần nào đánh dấu phần đó.
2. Mỗi ngày gộp các file tạm, xếp theo thời điểm, ghi file của ngày rồi xóa file tạm.
"""

from __future__ import annotations

import argparse
import shutil
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from numpy.typing import NDArray

from fraud_lambda.config import SIM_DAYS, SIM_START
from fraud_lambda.sources import day_file, write_day

SEED = 0
CHUNK_ROW_GROUPS = 64  # với file gốc (480 row group), mỗi phần ≈ 2 triệu dòng

# Trường của bản tin `tx_b` theo thứ tự (notes/summary.md, mục 2.2)
MESSAGE_COLUMNS = [
    "transaction_id",
    "transaction_datetime",
    "customer_id",
    "transaction_amount",
    "merchant_category",
    "merchant_location",
    "card_present_cnp",
    "order_shipping_speed",
    "ip_address_type",
    "network_carrier_type",
    "session_duration_sec",
    "failed_attempts_before_success",
    "cvv_match_status",
    "three_ds_auth_result",
    "tokenization_used",
    "account_age_days",
    "account_credential_change_recency",
    "segment",
]
LABEL = "is_fraud"
SLOT = "time_of_transaction"
# Khung giờ gốc → [giờ bắt đầu, giờ kết thúc)
SLOT_HOURS = {
    "late_night_0_5": (0, 6),
    "morning_6_12": (6, 12),
    "afternoon_12_18": (12, 18),
    "evening_18_24": (18, 24),
}
READ_COLUMNS = [c for c in MESSAGE_COLUMNS if c != "transaction_datetime"] + [SLOT, LABEL]
# Cột chữ đọc dạng từ điển cho nhẹ bộ nhớ (mọi cột chữ trừ hai mã)
CATEGORY_COLUMNS = [
    "merchant_category",
    "merchant_location",
    "card_present_cnp",
    "order_shipping_speed",
    "ip_address_type",
    "network_carrier_type",
    "cvv_match_status",
    "three_ds_auth_result",
    "tokenization_used",
    "account_credential_change_recency",
    "segment",
    SLOT,
]


def assign_datetime(
    slots: pa.ChunkedArray[Any], n_days: int, rng: np.random.Generator
) -> tuple[NDArray[np.datetime64], NDArray[np.int64]]:
    """Thời điểm giao dịch và chỉ số ngày, cho mỗi giá trị khung giờ trong `slots`."""
    idx_arrow = pc.index_in(slots, value_set=pa.array(list(SLOT_HOURS)))
    if idx_arrow.null_count:
        raise ValueError(f"Khung giờ lạ: {pc.unique(pc.filter(slots, pc.is_null(idx_arrow)))}")
    idx = np.asarray(idx_arrow.to_numpy(zero_copy_only=False), dtype=np.int64)
    hours = np.array(list(SLOT_HOURS.values()), dtype=np.int64) * 3600
    day = (rng.random(idx.size) * n_days).astype(np.int64)
    start, end = hours[idx, 0], hours[idx, 1]
    second = start + (rng.random(idx.size) * (end - start)).astype(np.int64)
    ts = np.datetime64(SIM_START, "s") + (day * 86400 + second).astype("timedelta64[s]")
    return ts, day


def decode_dictionaries(table: pa.Table) -> pa.Table:
    """Đổi các cột chữ đọc dạng từ điển (CATEGORY_COLUMNS) về cột chữ thường."""
    for name in CATEGORY_COLUMNS:
        if name in table.column_names:
            i = table.schema.get_field_index(name)
            table = table.set_column(i, name, table[name].cast(pa.string()))
    return table


def bucket(raw: Path, tmp: Path, n_days: int, chunk_row_groups: int, seed: int) -> None:
    """Bước 1: mỗi phần (`chunk_row_groups` row group liền nhau) của file gốc thành
    `tmp/day=<chỉ số ngày>/chunk-<phần>.parquet`."""
    source = pq.ParquetFile(raw, read_dictionary=CATEGORY_COLUMNS)
    n_groups: int = source.num_row_groups
    for i, first in enumerate(range(0, n_groups, chunk_row_groups)):
        done = tmp / f"chunk-{i}.done"
        if done.exists():
            continue
        groups = list(range(first, min(first + chunk_row_groups, n_groups)))
        table = source.read_row_groups(groups, columns=READ_COLUMNS)
        ts, day = assign_datetime(table[SLOT], n_days, np.random.default_rng([seed, i]))
        table = table.append_column("transaction_datetime", pa.array(ts))
        table = table.select([*MESSAGE_COLUMNS, LABEL])
        order = np.argsort(day, kind="stable")
        bounds = np.searchsorted(day[order], np.arange(n_days + 1))
        table = table.take(order)
        for d in range(n_days):
            part = table.slice(bounds[d], bounds[d + 1] - bounds[d])
            if part.num_rows == 0:
                continue
            path = tmp / f"day={d}" / f"chunk-{i}.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(decode_dictionaries(part), path)
        done.touch()
        print(f"Phần {i}: {table.num_rows} giao dịch")


def merge(tmp: Path, out_dir: Path, n_days: int) -> None:
    """Bước 2: gộp file tạm của từng ngày thành file của ngày, xếp theo thời điểm."""
    for d in range(n_days):
        path = day_file(out_dir, d)
        parts = tmp / f"day={d}"
        if not path.exists():
            table = pa.concat_tables([pq.read_table(f) for f in sorted(parts.glob("*.parquet"))])
            table = table.sort_by(
                [("transaction_datetime", "ascending"), ("transaction_id", "ascending")]
            )
            write_day(table, path)
            print(f"{path.parent.name}: {table.num_rows} giao dịch")
        shutil.rmtree(parts, ignore_errors=True)


def prepare(
    raw: Path,
    out_dir: Path,
    n_days: int = SIM_DAYS,
    chunk_row_groups: int = CHUNK_ROW_GROUPS,
    seed: int = SEED,
) -> None:
    if all(day_file(out_dir, d).exists() for d in range(n_days)):
        print(f"Đã có đủ {n_days} ngày trong {out_dir}")
        return
    tmp = out_dir / "_tmp"
    bucket(raw, tmp, n_days, chunk_row_groups, seed)
    merge(tmp, out_dir, n_days)
    shutil.rmtree(tmp)
    print(f"Xong: {n_days} ngày trong {out_dir}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=Path("data/raw/credit_card_fraud.parquet"))
    parser.add_argument("--out", type=Path, default=Path("data/prepared/B"))
    args = parser.parse_args()
    prepare(args.raw, args.out)
