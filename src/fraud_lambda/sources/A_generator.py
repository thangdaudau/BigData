"""Sinh dữ liệu nguồn A bằng bộ mô phỏng giao dịch của fraud-detection-handbook, quy mô gấp 10.

Bộ mô phỏng gốc:
https://fraud-detection-handbook.github.io/fraud-detection-handbook/Chapter_3_GettingStarted/SimulatedDataset.html
Cùng phân phối và ba kịch bản gian lận, tính bằng numpy theo từng ngày mô phỏng.

Chạy từ thư mục gốc dự án: `python -m fraud_lambda.sources.A_generator`.
Mỗi ngày có bộ sinh số ngẫu nhiên riêng, nên chạy lại thì bỏ qua các ngày đã có file và sinh
tiếp, kết quả giống hệt lần chạy liền một mạch.
"""

import argparse
import math
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from numpy.typing import NDArray

from fraud_lambda.config import SIM_DAYS, SIM_START
from fraud_lambda.sources import day_file, write_day

SEED = 0
GRID = 100.0  # khách và terminal nằm trên lưới GRID x GRID
N_CUSTOMERS = 50_000
N_TERMINALS = 100_000
# Bản gốc: r = 5 với mật độ 1 terminal / đơn vị diện tích. Mật độ gấp 10 nên r chia căn 10,
# giữ ≈ 80 terminal quanh mỗi khách.
RADIUS = 5 / math.sqrt(10)
FRAUD_AMOUNT = 220.0  # Scenario 1
COMPROMISED_TERMINALS_PER_DAY = 20  # Scenario 2
TERMINAL_FRAUD_DAYS = 28
COMPROMISED_CUSTOMERS_PER_DAY = 30  # Scenario 3
CUSTOMER_FRAUD_DAYS = 14

IntArray = NDArray[np.int64]
FloatArray = NDArray[np.float64]


@dataclass(frozen=True)
class Profiles:
    mean_amount: FloatArray  # theo khách; độ lệch chuẩn số tiền bằng một nửa
    mean_nb_tx: FloatArray  # số giao dịch trung bình mỗi ngày, theo khách
    n_terminals: int
    # Terminal trong bán kính của khách c: term_flat[term_start[c] : term_start[c + 1]]
    term_start: IntArray
    term_flat: IntArray


@dataclass(frozen=True)
class DayTx:
    """Giao dịch của một ngày, xếp theo thời điểm."""

    seconds: IntArray  # giây tính từ đầu ngày
    customer: IntArray
    terminal: IntArray
    amount: FloatArray
    fraud: NDArray[np.bool_]


def terminals_within_radius(
    cust_xy: FloatArray, term_xy: FloatArray, radius: float
) -> tuple[IntArray, IntArray]:
    """Mọi cặp (khách, terminal) cách nhau dưới `radius`, xếp theo khách rồi terminal.

    Chia lưới thành ô cạnh `radius`: terminal trong bán kính của khách chỉ có thể nằm ở 9 ô
    quanh ô của khách, nên chỉ đo khoảng cách tới terminal trong 9 ô đó.
    """
    n_cells = math.ceil(GRID / radius)

    def cell(xy: FloatArray) -> IntArray:
        return np.minimum((xy // radius).astype(np.int64), n_cells - 1)

    term_cell = cell(term_xy)
    term_cell_id = term_cell[:, 0] * n_cells + term_cell[:, 1]
    term_by_cell = np.argsort(term_cell_id, kind="stable")
    cell_count = np.bincount(term_cell_id, minlength=n_cells * n_cells)
    cell_start = np.cumsum(cell_count) - cell_count
    cust_cell = cell(cust_xy)

    pairs_c: list[IntArray] = []
    pairs_t: list[IntArray] = []
    for dx in (-1, 0, 1):
        for dy in (-1, 0, 1):
            nx = cust_cell[:, 0] + dx
            ny = cust_cell[:, 1] + dy
            ok = (nx >= 0) & (nx < n_cells) & (ny >= 0) & (ny < n_cells)
            cust = np.flatnonzero(ok)
            nb_cell = nx[ok] * n_cells + ny[ok]
            k = cell_count[nb_cell]
            cust_rep = np.repeat(cust, k)
            # Phần tử thứ j của nhóm g nằm ở vị trí cell_start[nb_cell[g]] + j trong term_by_cell
            group_offset = np.cumsum(k) - k
            pos = np.repeat(cell_start[nb_cell] - group_offset, k) + np.arange(int(k.sum()))
            term = term_by_cell[pos]
            near = ((cust_xy[cust_rep] - term_xy[term]) ** 2).sum(axis=1) < radius**2
            pairs_c.append(cust_rep[near])
            pairs_t.append(term[near])
    cust_all = np.concatenate(pairs_c)
    term_all = np.concatenate(pairs_t)
    order = np.lexsort((term_all, cust_all))
    return cust_all[order], term_all[order]


def make_profiles(n_customers: int, n_terminals: int, radius: float, seed: int) -> Profiles:
    rng = np.random.default_rng([seed, 0])
    cust_xy = rng.uniform(0, GRID, (n_customers, 2))
    mean_amount = rng.uniform(5, 100, n_customers)
    mean_nb_tx = rng.uniform(0, 4, n_customers)
    term_xy = rng.uniform(0, GRID, (n_terminals, 2))
    cust, term = terminals_within_radius(cust_xy, term_xy, radius)
    counts = np.bincount(cust, minlength=n_customers)
    term_start = np.concatenate([[0], np.cumsum(counts)]).astype(np.int64)
    return Profiles(mean_amount, mean_nb_tx, n_terminals, term_start, term)


def compromised(seed: int, scenario: int, day: int, population: int, k: int) -> IntArray:
    """k phần tử (terminal hoặc khách) bị xâm nhập trong ngày `day` của một kịch bản."""
    return np.random.default_rng([seed, scenario, day]).choice(population, k, replace=False)


def generate_day(p: Profiles, day: int, seed: int) -> DayTx:
    rng = np.random.default_rng([seed, 1, day])
    n_customers = p.mean_amount.size

    nb_tx = rng.poisson(p.mean_nb_tx)
    cust = np.repeat(np.arange(n_customers), nb_tx)
    n = cust.size
    # Giờ ~ N(12h, 20.000 s), bỏ giao dịch rơi ra ngoài ngày; astype cắt phần lẻ như int()
    seconds = rng.normal(86400 / 2, 20000, n).astype(np.int64)
    mu = p.mean_amount[cust]
    amount = rng.normal(mu, mu / 2)
    neg = amount < 0
    amount[neg] = rng.uniform(0, 2 * mu[neg])
    amount = np.round(amount, 2)
    pick = rng.random(n)
    nb_term = np.diff(p.term_start)[cust]

    keep = (seconds > 0) & (seconds < 86400) & (nb_term > 0)
    cust, seconds, amount, pick, nb_term = (
        cust[keep],
        seconds[keep],
        amount[keep],
        pick[keep],
        nb_term[keep],
    )
    term = p.term_flat[p.term_start[cust] + (pick * nb_term).astype(np.int64)]
    n = cust.size

    # Scenario 1: số tiền lớn hơn FRAUD_AMOUNT
    fraud = amount > FRAUD_AMOUNT
    # Scenario 2: giao dịch tại terminal bị xâm nhập trong TERMINAL_FRAUD_DAYS ngày gần nhất
    first = max(0, day - TERMINAL_FRAUD_DAYS + 1)
    bad_terminals = np.concatenate(
        [
            compromised(seed, 2, d, p.n_terminals, COMPROMISED_TERMINALS_PER_DAY)
            for d in range(first, day + 1)
        ]
    )
    fraud |= np.isin(term, bad_terminals)
    # Scenario 3: với mỗi đợt lộ thẻ trong CUSTOMER_FRAUD_DAYS ngày gần nhất, 1/3 giao dịch của
    # khách bị lộ có số tiền nhân 5
    for d in range(max(0, day - CUSTOMER_FRAUD_DAYS + 1), day + 1):
        bad_customers = compromised(seed, 3, d, n_customers, COMPROMISED_CUSTOMERS_PER_DAY)
        hit = np.isin(cust, bad_customers) & (rng.random(n) < 1 / 3)
        amount[hit] = np.round(amount[hit] * 5, 2)
        fraud |= hit

    order = np.lexsort((cust, seconds))
    return DayTx(seconds[order], cust[order], term[order], amount[order], fraud[order])


def to_table(tx: DayTx, day: int, first_id: int) -> pa.Table:
    """Bảng của ngày theo khung bản tin `tx_a`, thêm cột nhãn TX_FRAUD."""
    day_start = np.datetime64(SIM_START, "s") + np.timedelta64(day * 86400, "s")
    return pa.table(
        {
            "TRANSACTION_ID": pa.array(
                np.arange(first_id, first_id + tx.seconds.size, dtype=np.int64)
            ),
            "TX_DATETIME": pa.array(day_start + tx.seconds.astype("timedelta64[s]")),
            "CUSTOMER_ID": pa.array(tx.customer.astype(np.int32)),
            "TERMINAL_ID": pa.array(tx.terminal.astype(np.int32)),
            "TX_AMOUNT": pa.array(tx.amount),
            "TX_FRAUD": pa.array(tx.fraud.astype(np.int8)),
        }
    )


def generate(
    out_dir: Path,
    n_customers: int = N_CUSTOMERS,
    n_terminals: int = N_TERMINALS,
    radius: float = RADIUS,
    n_days: int = SIM_DAYS,
    seed: int = SEED,
) -> None:
    profiles = make_profiles(n_customers, n_terminals, radius, seed)
    # Mã giao dịch đánh liên tục theo thời gian qua các ngày
    next_id = 0
    for day in range(n_days):
        path = day_file(out_dir, day)
        if path.exists():
            num_rows: int = pq.read_metadata(path).num_rows
            next_id += num_rows
            continue
        tx = generate_day(profiles, day, seed)
        write_day(to_table(tx, day, next_id), path)
        next_id += tx.seconds.size
        print(f"{path.parent.name}: {tx.seconds.size} giao dịch, {tx.fraud.sum()} gian lận")
    print(f"Xong: {next_id} giao dịch trong {out_dir}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("data/prepared/A"))
    generate(parser.parse_args().out)
