from datetime import timedelta
from pathlib import Path
from typing import Any, cast

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from numpy.typing import NDArray

from fraud_lambda.config import SIM_START
from fraud_lambda.sources import A_generator, B_preparer, day_file


def col(t: pa.Table, name: str) -> NDArray[Any]:
    """Cột của bảng dưới dạng mảng numpy."""
    return cast(NDArray[Any], t[name].to_numpy())


def read_days(out_dir: Path, n_days: int) -> list[pa.Table]:
    return [pq.read_table(day_file(out_dir, d)) for d in range(n_days)]


def test_terminals_within_radius_matches_brute_force() -> None:
    rng = np.random.default_rng(1)
    cust_xy = rng.uniform(0, 100, (200, 2))
    term_xy = rng.uniform(0, 100, (500, 2))
    cust, term = A_generator.terminals_within_radius(cust_xy, term_xy, 7.0)
    dist = np.sqrt(((cust_xy[:, None, :] - term_xy[None, :, :]) ** 2).sum(axis=2))
    want_cust, want_term = np.nonzero(dist < 7.0)
    assert np.array_equal(cust, want_cust)
    assert np.array_equal(term, want_term)


def generate_a(out_dir: Path) -> None:
    A_generator.generate(out_dir, n_customers=300, n_terminals=600, radius=8.0, n_days=3)


def test_a_days_sorted_with_contiguous_ids(tmp_path: Path) -> None:
    generate_a(tmp_path)
    tables = read_days(tmp_path, 3)
    ids = np.concatenate([col(t, "TRANSACTION_ID") for t in tables])
    assert np.array_equal(ids, np.arange(ids.size))
    for d, t in enumerate(tables):
        ts = col(t, "TX_DATETIME")
        day_start = np.datetime64(SIM_START + timedelta(days=d), "s")
        assert t.num_rows > 0
        assert (np.diff(ts) >= np.timedelta64(0, "s")).all()
        assert (ts > day_start).all() and (ts < day_start + np.timedelta64(1, "D")).all()
        assert (col(t, "TX_AMOUNT") >= 0).all()


def test_a_resume_gives_same_result(tmp_path: Path) -> None:
    full, resumed = tmp_path / "full", tmp_path / "resumed"
    generate_a(full)
    generate_a(resumed)
    day_file(resumed, 1).unlink()
    day_file(resumed, 2).unlink()
    generate_a(resumed)
    for a, b in zip(read_days(full, 3), read_days(resumed, 3), strict=True):
        assert a.equals(b)


def write_raw_b(path: Path, n: int) -> None:
    rng = np.random.default_rng(2)
    slots = list(B_preparer.SLOT_HOURS)
    columns: dict[str, Any] = {
        c: pa.array([f"{c}_{i % 5}" for i in range(n)]) for c in B_preparer.READ_COLUMNS
    }
    columns["transaction_id"] = pa.array([f"TXN_{i:07d}" for i in range(n)])
    columns["transaction_amount"] = pa.array(rng.uniform(1, 500, n).astype(np.float32))
    columns["session_duration_sec"] = pa.array(rng.uniform(1, 300, n).astype(np.float32))
    columns["failed_attempts_before_success"] = pa.array((rng.random(n) * 3).astype(np.int8))
    columns["account_age_days"] = pa.array((rng.random(n) * 3000).astype(np.int16))
    columns[B_preparer.SLOT] = pa.array([slots[i % 4] for i in range(n)])
    columns[B_preparer.LABEL] = pa.array((rng.random(n) < 0.05).astype(np.int8))
    columns["geo_distance_km"] = pa.array(rng.random(n))  # cột dẫn xuất, phải bị bỏ
    pq.write_table(pa.table(columns), path, row_group_size=50)


def prepare_b(raw: Path, out_dir: Path) -> None:
    # 20 row group, mỗi phần 3 row group: 7 phần, phần cuối thiếu
    B_preparer.prepare(raw, out_dir, n_days=3, chunk_row_groups=3)


def test_b_prepare(tmp_path: Path) -> None:
    raw = tmp_path / "raw.parquet"
    write_raw_b(raw, 1000)
    out = tmp_path / "out"
    prepare_b(raw, out)
    tables = read_days(out, 3)
    assert not (out / "_tmp").exists()
    assert sum(t.num_rows for t in tables) == 1000
    original = pq.read_table(raw)
    slot_of = dict(
        zip(
            col(original, "transaction_id").tolist(),
            col(original, B_preparer.SLOT).tolist(),
            strict=True,
        )
    )
    for d, t in enumerate(tables):
        assert t.column_names == [*B_preparer.MESSAGE_COLUMNS, B_preparer.LABEL]
        assert not pa.types.is_dictionary(t["merchant_category"].type)
        ts = col(t, "transaction_datetime")
        assert (np.diff(ts) >= np.timedelta64(0, "s")).all()
        day_start = np.datetime64(SIM_START + timedelta(days=d), "s")
        hours = ((ts - day_start) // np.timedelta64(1, "h")).astype(np.int64)
        for tx_id, hour in zip(col(t, "transaction_id").tolist(), hours, strict=True):
            start, end = B_preparer.SLOT_HOURS[slot_of[tx_id]]
            assert start <= hour < end


def test_b_resume_gives_same_result(tmp_path: Path) -> None:
    raw = tmp_path / "raw.parquet"
    write_raw_b(raw, 1000)
    full, resumed = tmp_path / "full", tmp_path / "resumed"
    prepare_b(raw, full)
    # Ngắt giữa bước 1: phần 0, 1 đã xong, phần 2 ghi dở
    B_preparer.bucket(raw, resumed / "_tmp", 3, 3, B_preparer.SEED)
    for i in range(2, 7):
        (resumed / "_tmp" / f"chunk-{i}.done").unlink()
    prepare_b(raw, resumed)
    # Ngắt sau bước 2: mất file của một ngày
    day_file(resumed, 1).unlink()
    prepare_b(raw, resumed)
    for a, b in zip(read_days(full, 3), read_days(resumed, 3), strict=True):
        assert a.equals(b)
