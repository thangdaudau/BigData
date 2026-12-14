"""Phân tích offline dữ liệu giao dịch 183 ngày kèm nhãn (notes/summary.md mục 2.5).

    uv run --group report python tools/analyze_data.py \\
        --prepared data/prepared --out reports/analysis

Đọc từng file ngày của hai nguồn, cộng dồn theo (chiều, giá trị): số giao dịch, số gian lận, tổng
tiền, tiền gian lận. Ghi `report.md` và các biểu đồ PNG vào `--out`.
"""

from __future__ import annotations

import argparse
import statistics
from collections.abc import Sequence
from pathlib import Path
from typing import NamedTuple

import numpy as np
import pandas as pd
from numpy.typing import NDArray

from fraud_lambda.sources.B_preparer import SLOT_HOURS

# (chiều, giá trị) → [số giao dịch, số gian lận, tổng tiền, tiền gian lận]
Acc = dict[tuple[str, str], list[float]]
Counts = NDArray[np.int64]

N_TERMINALS = 100_000
N_CUSTOMERS_A = 50_000

B_CATEGORIES = (
    "card_present_cnp",
    "cvv_match_status",
    "three_ds_auth_result",
    "tokenization_used",
    "ip_address_type",
    "network_carrier_type",
    "merchant_category",
    "merchant_location",
    "order_shipping_speed",
    "account_credential_change_recency",
    "segment",
)
# Chiều chia khoảng: tên → (cột, mốc, nhãn); khoảng nửa mở [a, b)
B_BINS: dict[str, tuple[str, list[float], list[str]]] = {
    "amount": (
        "transaction_amount",
        [0, 25, 50, 100, 250, 500, 1000, 9999, np.inf],
        ["<25", "25–50", "50–100", "100–250", "250–500", "500–1.000", "1.000–9.999", "9.999"],
    ),
    "session_duration_sec": (
        "session_duration_sec",
        [0, 30, 60, 120, 300, 600, np.inf],
        ["<30", "30–60", "60–120", "120–300", "300–600", "≥600"],
    ),
    "slot": (
        "hour",
        [0, 6, 12, 18, 24],
        list(SLOT_HOURS),
    ),
}
# Nguồn A: khoảng (a, b], vì kịch bản 1 là số tiền lớn hơn 220
A_AMOUNT_EDGES = [0, 25, 50, 100, 150, 220, np.inf]
A_AMOUNT_LABELS = ["≤25", "25–50", "50–100", "100–150", "150–220", ">220"]


def add(acc: Acc, dim: str, keys: pd.Series, fraud: pd.Series, amount: pd.Series) -> None:
    df = pd.DataFrame(
        {"k": keys.astype(str), "f": fraud.astype(np.int64), "a": amount.astype(np.float64)}
    )
    df["fa"] = df["a"] * df["f"]
    g = df.groupby("k").agg(n=("f", "size"), nf=("f", "sum"), a=("a", "sum"), fa=("fa", "sum"))
    for k, n, nf, a, fa in g.itertuples():
        cur = acc.setdefault((dim, str(k)), [0.0, 0.0, 0.0, 0.0])
        cur[0] += float(n)
        cur[1] += float(nf)
        cur[2] += float(a)
        cur[3] += float(fa)


def cut(values: pd.Series, edges: list[float], labels: list[str], right: bool) -> pd.Series:
    return pd.Series(pd.cut(values, edges, labels=labels, right=right, include_lowest=True))


def scan_b(files: Sequence[Path]) -> tuple[Acc, int]:
    acc: Acc = {}
    capped = 0
    for f in files:
        df = pd.read_parquet(f)
        df["hour"] = df["transaction_datetime"].dt.hour
        fraud, amount = df["is_fraud"], df["transaction_amount"]
        add(acc, "all", pd.Series(["all"] * len(df)), fraud, amount)
        for c in B_CATEGORIES:
            add(acc, c, df[c], fraud, amount)
        add(acc, "failed_attempts", df["failed_attempts_before_success"], fraud, amount)
        for dim, (col, edges, labels) in B_BINS.items():
            add(acc, dim, cut(df[col], edges, labels, right=False), fraud, amount)
        capped += int((df["transaction_amount"] >= 9999).sum())
    return acc, capped


def scan_a(files: Sequence[Path]) -> tuple[Acc, Counts, Counts]:
    acc: Acc = {}
    term_fraud = np.zeros(N_TERMINALS, dtype=np.int64)
    cust_fraud = np.zeros(N_CUSTOMERS_A, dtype=np.int64)
    for f in files:
        df = pd.read_parquet(f)
        fraud, amount = df["TX_FRAUD"], df["TX_AMOUNT"]
        add(acc, "all", pd.Series(["all"] * len(df)), fraud, amount)
        add(acc, "day", df["TX_DATETIME"].dt.strftime("%Y-%m-%d"), fraud, amount)
        add(acc, "amount", cut(amount, A_AMOUNT_EDGES, A_AMOUNT_LABELS, right=True), fraud, amount)
        hit = df[df["TX_FRAUD"] == 1]
        term_fraud += np.bincount(hit["TERMINAL_ID"].to_numpy(), minlength=N_TERMINALS)
        cust_fraud += np.bincount(hit["CUSTOMER_ID"].to_numpy(), minlength=N_CUSTOMERS_A)
    return acc, term_fraud, cust_fraud


class Row(NamedTuple):
    value: str
    n_tx: float
    n_fraud: float
    amount: float
    fraud_amount: float

    @property
    def rate(self) -> float:
        return self.n_fraud / self.n_tx


def total(acc: Acc) -> Row:
    return Row("all", *acc[("all", "all")])


def rows(acc: Acc, dim: str, order: Sequence[str] | None = None) -> list[Row]:
    """Giá trị theo thứ tự `order` nếu có, không thì theo tỷ lệ gian lận giảm dần."""
    found = {v: Row(v, *x) for (d, v), x in acc.items() if d == dim}
    if order is not None:
        return [found[o] for o in order if o in found]
    return sorted(found.values(), key=lambda r: r.rate, reverse=True)


def dim_order(dim: str) -> list[str] | None:
    if dim in B_BINS:
        return B_BINS[dim][2]
    if dim == "failed_attempts":
        return [str(i) for i in range(11)]
    return None


def num(x: float, digits: int = 0) -> str:
    """Số kiểu Việt Nam: chấm phân nghìn, phẩy thập phân."""
    s = f"{x:,.{digits}f}"
    return s.replace(",", "_").replace(".", ",").replace("_", ".")


def pct(x: float) -> str:
    return num(100 * x, 2) + "%"


def dim_table(rs: Sequence[Row], t: Row) -> list[str]:
    out = [
        "| Giá trị | Giao dịch | % giao dịch | Tỷ lệ gian lận | Lift | % số gian lận "
        "| % tiền gian lận |",
        "|---|---|---|---|---|---|---|",
    ]
    for r in rs:
        out.append(
            f"| {r.value} | {num(r.n_tx)} | {pct(r.n_tx / t.n_tx)} | {pct(r.rate)} "
            f"| {num(r.rate / t.rate, 2)} | {pct(r.n_fraud / t.n_fraud)} "
            f"| {pct(r.fraud_amount / t.fraud_amount)} |"
        )
    return out + [""]


def overview(name: str, t: Row) -> str:
    return (
        f"| {name} | {num(t.n_tx)} | {num(t.n_fraud)} | {pct(t.rate)} "
        f"| {num(t.amount)} | {num(t.fraud_amount)} "
        f"| {pct(t.fraud_amount / t.amount)} |"
    )


def concentration(counts: Counts, shares: Sequence[float]) -> list[tuple[float, float]]:
    """Phần trăm số gian lận rơi vào nhóm `share` đối tượng nhiều gian lận nhất."""
    s = np.sort(counts)[::-1]
    n = float(s.sum())
    return [(sh, float(s[: max(1, int(len(s) * sh))].sum()) / n) for sh in shares]


def charts(b: Acc, a: Acc, term_fraud: Counts, out: Path) -> list[str]:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    names: list[str] = []
    b_total = total(b)
    dims = [*B_CATEGORIES, "failed_attempts", *B_BINS]
    fig, axes = plt.subplots(4, 4, figsize=(16, 15))
    flat = list(axes.flat)
    for ax, dim in zip(flat, dims, strict=False):
        rs = rows(b, dim, dim_order(dim))
        ax.barh([r.value for r in rs], [100 * r.rate for r in rs])
        ax.axvline(100 * b_total.rate, color="red", linewidth=0.8)
        ax.invert_yaxis()
        ax.set_title(dim, fontsize=9)
        ax.tick_params(labelsize=7)
        ax.set_xlabel("tỷ lệ gian lận (%)", fontsize=7)
    for ax in flat[len(dims) :]:
        ax.set_visible(False)
    fig.tight_layout()
    fig.savefig(out / "b_attributes.png", dpi=110)
    plt.close(fig)
    names.append("b_attributes.png")

    fig, (a1, a2) = plt.subplots(1, 2, figsize=(12, 4))
    for ax, acc, labels, src in (
        (a1, a, A_AMOUNT_LABELS, "A"),
        (a2, b, B_BINS["amount"][2], "B"),
    ):
        rs = rows(acc, "amount", labels)
        ax.bar([r.value for r in rs], [100 * r.rate for r in rs])
        ax.set_title(f"Nguồn {src}: tỷ lệ gian lận theo số tiền")
        ax.set_ylabel("tỷ lệ gian lận (%)")
        ax.tick_params(axis="x", labelsize=8, rotation=30)
    fig.tight_layout()
    fig.savefig(out / "amount.png", dpi=110)
    plt.close(fig)
    names.append("amount.png")

    day = sorted(rows(a, "day"))
    fig, ax = plt.subplots(figsize=(12, 4))
    days = np.array([r.value for r in day], dtype="datetime64[D]")
    ax.plot(days, [100 * r.rate for r in day], linewidth=0.8)
    ax.set_ylabel("tỷ lệ gian lận (%)")
    ax.set_title("Nguồn A: tỷ lệ gian lận theo ngày")
    fig.savefig(out / "a_daily.png", dpi=110, bbox_inches="tight")
    plt.close(fig)
    names.append("a_daily.png")

    s = np.sort(term_fraud)[::-1]
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.plot(100 * np.arange(1, len(s) + 1) / len(s), 100 * np.cumsum(s) / s.sum())
    ax.set_xlabel("% terminal, xếp theo số gian lận giảm dần")
    ax.set_ylabel("% số giao dịch gian lận (cộng dồn)")
    ax.set_title("Nguồn A: gian lận dồn vào ít terminal")
    ax.grid(linewidth=0.3)
    fig.savefig(out / "a_terminals.png", dpi=110, bbox_inches="tight")
    plt.close(fig)
    names.append("a_terminals.png")
    return names


def report(
    b: Acc, capped: int, a: Acc, term_fraud: Counts, cust_fraud: Counts, pngs: list[str]
) -> list[str]:
    a_total, b_total = total(a), total(b)
    out = ["# Phân tích dữ liệu giao dịch 183 ngày", "", "## Tổng quan", ""]
    out += [
        "| Nguồn | Giao dịch | Gian lận | Tỷ lệ gian lận | Tổng tiền | Tiền gian lận "
        "| % tiền là gian lận |",
        "|---|---|---|---|---|---|---|",
        overview("A", a_total),
        overview("B", b_total),
        "",
        f"Nguồn B: {num(capped)} giao dịch có số tiền bằng 9.999 (giá trị lớn nhất).",
        "",
    ]
    out += ["## Nguồn B theo từng thuộc tính", ""]
    out += [
        f"Lift = tỷ lệ gian lận của nhóm / tỷ lệ gian lận chung ({pct(b_total.rate)}).",
        "",
    ]
    for dim in [*B_CATEGORIES, "failed_attempts", *B_BINS]:
        out += [f"### {dim}", ""] + dim_table(rows(b, dim, dim_order(dim)), b_total)
    out += ["## Nguồn A", "", "### Số tiền", ""]
    out += dim_table(rows(a, "amount", A_AMOUNT_LABELS), a_total)
    out += ["### Mức tập trung của gian lận", ""]
    out += ["| Nhóm | Số có ≥ 1 gian lận | 1% nhiều nhất | 5% nhiều nhất | 10% nhiều nhất |"]
    out += ["|---|---|---|---|---|"]
    for name, counts in (("terminal", term_fraud), ("khách", cust_fraud)):
        c = concentration(counts, (0.01, 0.05, 0.10))
        out.append(
            f"| {name} | {num(int((counts > 0).sum()))} / {num(len(counts))} | "
            + " | ".join(pct(x) for _, x in c)
            + " |"
        )
    out += [""]
    rate = sorted(r.rate for r in rows(a, "day"))
    out += [
        "### Theo ngày",
        "",
        f"Tỷ lệ gian lận theo ngày: nhỏ nhất {pct(rate[0])}, "
        f"trung vị {pct(statistics.median(rate))}, lớn nhất {pct(rate[-1])}.",
        "",
    ]
    out += ["## Biểu đồ", ""] + [f"![{p}]({p})" for p in pngs] + [""]
    return out


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--prepared", type=Path, default=Path("data/prepared"))
    p.add_argument("--out", type=Path, default=Path("reports/analysis"))
    args = p.parse_args()
    prepared: Path = args.prepared
    out: Path = args.out
    out.mkdir(parents=True, exist_ok=True)
    b, capped = scan_b(sorted(prepared.glob("B/day=*/data.parquet")))
    a, term_fraud, cust_fraud = scan_a(sorted(prepared.glob("A/day=*/data.parquet")))
    pngs = charts(b, a, term_fraud, out)
    lines = report(b, capped, a, term_fraud, cust_fraud, pngs)
    (out / "report.md").write_text("\n".join(lines), encoding="utf-8")


if __name__ == "__main__":
    main()
