"""Hai biểu đồ kết quả cho slide (reports/thuyet-trinh.md), số lấy từ báo cáo lượt chạy cuối.

    uv run --group report python tools/slide_charts.py

Vẽ thang xám, phân biệt bằng nét và ký hiệu, để in đen trắng vẫn đọc được.
"""

import re
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

REPORTS = Path(__file__).parents[1] / "reports"
SIZE = (6.4, 4.4)
INK, GRAY = "#111111", "#777777"


def vn(x: float) -> str:
    return f"{x:.1f}".replace(".", ",")


def card_precision(report: str) -> dict[str, list[tuple[int, float]]]:
    """Nguồn → [(ngày huấn luyện, số thẻ đúng trong 100 thẻ đứng đầu)]."""
    out: dict[str, list[tuple[int, float]]] = {"A": [], "B": []}
    for source, day, cp in re.findall(
        r"^\| ([AB]) \| day(\d+) \| [\d.]+ \| ([\d.]+) \|", report, re.M
    ):
        out[source].append((int(day), 100 * float(cp)))
    return out


def daily_p95(report: str) -> list[tuple[int, float]]:
    """[(ngày trong tháng 9, p95 độ trễ tính bằng giây)]."""
    rows = re.findall(r"^\| 2018-09-(\d+) \| \d+ \| [\d.]+ \| ([\d.]+) \|", report, re.M)
    return [(int(day), float(p95)) for day, p95 in rows]


def main() -> None:
    plt.rcParams.update({"font.size": 13, "axes.spines.top": False, "axes.spines.right": False})

    cards = card_precision((REPORTS / "final-run/report.md").read_text(encoding="utf-8"))
    fig, ax = plt.subplots(figsize=SIZE)
    for source, style, color in (("B", "s--", GRAY), ("A", "o-", INK)):
        ax.plot(*zip(*cards[source], strict=True), style, color=color, linewidth=2, markersize=6)
    low_day, low = min(cards["A"], key=lambda r: r[1])
    ax.annotate(f"{low:.0f} thẻ", (low_day, low), (10, -4), textcoords="offset points")
    ax.text(120, 103, "Hệ thống B", color=INK)
    ax.text(120, 89, "Hệ thống A", color=INK)
    ax.set_ylim(0, 110)
    ax.set_yticks(range(0, 101, 20))
    ax.set_xlabel("Ngày huấn luyện (ngày thứ mấy của dữ liệu)")
    ax.set_title("Số thẻ đúng trong 100 thẻ đứng đầu", loc="left", fontsize=14)
    ax.grid(axis="y", linewidth=0.4)
    fig.savefig(REPORTS / "thuyet-trinh-the-dung.png", dpi=200, bbox_inches="tight")
    plt.close(fig)

    p95 = daily_p95((REPORTS / "final-run/v0.3.9/report.md").read_text(encoding="utf-8"))
    fig, ax = plt.subplots(figsize=SIZE)
    ax.bar(*zip(*p95, strict=True), width=0.7, color=GRAY)
    for day, seconds in p95:
        if seconds > 10:
            left = day == 23
            ax.text(
                day + (-0.6 if left else 0.6),
                seconds - 4,
                vn(seconds),
                ha="right" if left else "left",
            )
    ax.text(22.4, 90, "Tắt một máy", ha="right")
    ax.text(11, 8, "Ngày thường: 2–3 giây", ha="center")
    ax.set_ylim(0, 125)
    ax.set_xticks([1, 5, 10, 15, 20, 25, 30])
    ax.set_xlabel("Ngày dữ liệu trong tháng 9")
    ax.set_title("95% giao dịch có điểm trong bao nhiêu giây", loc="left", fontsize=14)
    ax.grid(axis="y", linewidth=0.4)
    ax.set_axisbelow(True)
    fig.savefig(REPORTS / "thuyet-trinh-do-tre.png", dpi=200, bbox_inches="tight")
    plt.close(fig)


if __name__ == "__main__":
    main()
