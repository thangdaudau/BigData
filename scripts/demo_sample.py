"""Lấy mẫu 20% khách của `data/prepared` vào `data/demo` cho demo trên máy cá nhân.

Nguồn A lấy khách ở một dải của bản đồ mô phỏng: khách chỉ quẹt thẻ ở thiết bị gần mình, nên các
thiết bị của dải đó giữ gần đủ lịch sử. Nguồn B lấy theo mã khách như `--sample` của bộ phát lại.
Chạy lại thì bỏ qua các ngày đã có file.
"""

import argparse
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from fraud_lambda.replay.producer import keep_customer
from fraud_lambda.sources import day_file, write_day
from fraud_lambda.sources.A_generator import GRID, N_CUSTOMERS, SEED, IntArray

SAMPLE = 0.2
PREPARED = Path("data/prepared")


def customers_a() -> IntArray:
    """Khách có hoành độ trong 20% bên trái bản đồ (cùng phép sinh với `make_profiles`)."""
    xy = np.random.default_rng([SEED, 0]).uniform(0, GRID, (N_CUSTOMERS, 2))
    return np.flatnonzero(xy[:, 0] < GRID * SAMPLE)


def main(out: Path, days: int) -> None:
    in_a = pa.array(customers_a().tolist(), pa.int32())
    for day in range(days):
        path = day_file(out / "A", day)
        if not path.exists():
            table = pq.read_table(day_file(PREPARED / "A", day))
            write_day(table.filter(pc.is_in(table["CUSTOMER_ID"], value_set=in_a)), path)
        path = day_file(out / "B", day)
        if not path.exists():
            table = pq.read_table(day_file(PREPARED / "B", day))
            keep = [keep_customer(str(c), SAMPLE) for c in table["customer_id"].to_pylist()]
            write_day(table.filter(pa.array(keep)), path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("data/demo"))
    parser.add_argument("--days", type=int, required=True)
    args = parser.parse_args()
    main(args.out, args.days)
