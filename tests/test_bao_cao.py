"""Kiểm báo cáo LaTeX: số khớp file nguồn, số không lặp quá nhiều, không lộ MSSV."""

import re
from collections import Counter
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).parents[1]
TEX = (ROOT / "reports/bao-cao/main.tex").read_text(encoding="utf-8")
SLIDES = (ROOT / "reports/thuyet-trinh.md").read_text(encoding="utf-8")
BODY = TEX.split(r"\chapter{", 1)[1].split(r"\begin{thebibliography}")[0]
SOURCES = (
    "notes/summary.md",
    "reports/final-run/report.md",
    "reports/final-run/v0.3.9/report.md",
    "reports/analysis/report.md",
)
# Số không nằm trong SOURCES, kèm nơi sinh ra nó
ELSEWHERE = {
    "0,021": "ECB [ecb], % số giao dịch năm 2021",
    "0,1": "ví dụ tính ở mục 1.1",
    **dict.fromkeys(
        ("14,05", "55,04", "68,08", "95,50", "2,50", "23,06", "12,48", "57,12", "24,95", "77,13"),
        "tools/card_coverage.py",
    ),
    **dict.fromkeys(
        ("52,57", "62,52", "55,56", "0,94"),
        "hồ sơ giao dịch A 17013507, tính từ data/prepared/A theo cửa sổ của features.py",
    ),
}
DECIMAL = re.compile(r"(?<![\d.,])\d+,\d+(?![\d,])")


def source_values() -> list[Decimal]:
    text = "\n".join((ROOT / path).read_text(encoding="utf-8") for path in SOURCES)
    text = text.replace("{,}", ",")
    return [Decimal(n.replace(",", ".")) for n in re.findall(r"(?<![\d.,])\d+[.,]\d+", text)]


def test_decimals_come_from_sources() -> None:
    values = source_values()
    missing: list[str] = []
    for number in sorted(set(DECIMAL.findall(BODY)) - ELSEWHERE.keys()):
        value = Decimal(number.replace(",", "."))
        # Báo cáo được làm tròn số của file nguồn
        if not any(
            abs(v - value) <= Decimal(5).scaleb(-len(number.split(",")[1]) - 1) for v in values
        ):
            missing.append(number)
    assert missing == []


def test_same_number_not_repeated() -> None:
    # Mỗi ý nói một lần: số có ≥ 2 chữ số thập phân xuất hiện tối đa 2 lần (bảng và chỗ dùng nó)
    counts = Counter(n for n in DECIMAL.findall(BODY) if len(n.split(",")[1]) >= 2)
    assert {n: c for n, c in counts.items() if c > 2} == {}


def test_no_student_id() -> None:
    # Repo công khai: MSSV chỉ nằm trong bao-cao-nop.tex (không vào git)
    assert re.findall(r"\b20\d{6}\b", TEX + SLIDES) == []


def test_slide_numbers_come_from_report() -> None:
    number = re.compile(r"(?<![\d.,])\d+(?:[.,]\d+)*")
    # 17,7 triệu là 17.689.571 giao dịch của A, làm tròn; 30,22 ở reports/analysis/report.md;
    # 76,92 = 100 − 23,08 (% số giao dịch gian lận của A có số tiền trên 220);
    # 614 = 398 + 49 + 167 bản tin lặp ở reports/final-run/v0.3.9/report.md
    assert set(number.findall(SLIDES)) - set(number.findall(TEX)) <= {
        "17,7",
        "30,22",
        "76,92",
        "614",
    }
