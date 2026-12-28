"""Phần gian lận tối đa mà điều tra viên phủ được khi mỗi ngày kiểm tra k thẻ.

    uv run --group report python tools/card_coverage.py --prepared data/prepared

Với mỗi ngày, gom giao dịch gian lận theo khách rồi lấy k khách có nhiều tiền gian lận nhất (hoặc
nhiều giao dịch gian lận nhất), tức giả định xếp hạng hoàn hảo. In bảng Markdown.
"""

from __future__ import annotations

import argparse
import statistics
from pathlib import Path

import pandas as pd

# nguồn → (cột mã khách, cột số tiền, cột nhãn)
COLUMNS = {
    "A": ("CUSTOMER_ID", "TX_AMOUNT", "TX_FRAUD"),
    "B": ("customer_id", "transaction_amount", "is_fraud"),
}
TOP_K = (100, 500, 1000)


def coverage(prepared: Path, source: str) -> list[str]:
    customer, amount, label = COLUMNS[source]
    cards: list[int] = []
    n_tx, money = 0, 0.0
    top_tx = dict.fromkeys(TOP_K, 0)
    top_money = dict.fromkeys(TOP_K, 0.0)
    for path in sorted((prepared / source).glob("day=*/data.parquet")):
        day = pd.read_parquet(path, columns=[customer, amount, label])
        fraud = day[day[label] == 1]
        size = fraud.groupby(customer).size()
        total = fraud.groupby(customer)[amount].sum()
        cards.append(len(size))
        n_tx += int(size.sum())
        money += float(total.sum())
        for k in TOP_K:
            top_tx[k] += int(size.nlargest(k).sum())
            top_money[k] += float(total.nlargest(k).sum())
    median = statistics.median(cards)
    return [
        f"| {source} | {median:.0f} | {k} | {sum(min(k, n) for n in cards) / sum(cards):.2%} "
        f"| {top_tx[k] / n_tx:.2%} | {top_money[k] / money:.2%} |"
        for k in TOP_K
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepared", type=Path, default=Path("data/prepared"))
    args = parser.parse_args()
    print("| Nguồn | Thẻ gian lận/ngày (trung vị) | k | % thẻ | % giao dịch | % tiền |")
    print("|---|---|---|---|---|---|")
    for source in COLUMNS:
        print("\n".join(coverage(args.prepared, source)))


if __name__ == "__main__":
    main()
