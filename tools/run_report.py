"""Tính các chỉ số của `notes/final-run-plan.md` mục 5 từ số liệu đã thu của một lượt chạy.

    uv run --group report python tools/run_report.py --dump dump.jsonl --out reports/final-run \\
        [--dump dump-giữa-lượt.jsonl] [--orchestrator-log orchestrator.log] \\
        [--replay-log A=replay-a.log --replay-log B=replay-b.log] [--faults faults.csv] \\
        [--top top.log] [--kafka kafka.txt] [--scale scale.jsonl] [--prepared data/prepared]

`--dump` lặp được, file cuối là số liệu chính, các file trước chỉ góp phần dữ liệu tích lũy.
`--orchestrator-log` lặp được, theo thứ tự thời gian (log trước khi Pod bộ điều phối bị thay,
rồi log của Pod mới). Đầu vào nào không có thì bỏ phần tương ứng. Ghi `report.md` và các biểu đồ
PNG vào `--out`.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import statistics
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from bson import json_util

from fraud_lambda import config, serving

Doc = dict[str, Any]
JSON_OPTIONS = json_util.RELAXED_JSON_OPTIONS.with_options(tz_aware=False)
QS = (0.5, 0.95, 0.99)
DAY_SECONDS = 86400 / config.ALPHA
# Đặc trưng terminal của ngày D + 2 phải có trước khi ngày D + 2 bắt đầu: tính từ lúc ngày D đóng
# (cuối ngày D + ngưỡng trễ) còn 1 ngày mô phỏng trừ ngưỡng trễ (notes/summary.md mục 3.2)
TERMINAL_DEADLINE = DAY_SECONDS - config.LATE_WALL_SECONDS
BASELINE_WINDOW = timedelta(hours=1)
RECOVERY_SEARCH = timedelta(hours=1)
LABELS = {"A": "TX_FRAUD", "B": "is_fraud"}
MPL_EPOCH = datetime(1970, 1, 1)
# Micro-batch từ 5.000 bản tin trở lên (≈ 4 lần tải cao điểm 1.246 giao dịch/giây trong chu kỳ
# 1 giây) là micro-batch đọc phần tồn trên Kafka; tốc độ xử lý của chúng là năng lực tối đa
BACKLOG_ROWS = 5000

# --- đọc đầu vào ---

TS = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:[.,](\d+))?(Z|[+-]\d\d:?\d\d)?\s+(.*)$")


def parse_line(line: str) -> tuple[datetime | None, str]:
    """Tách timestamp ISO 8601 ở đầu dòng (log `kubectl --timestamps`, `journalctl -o
    short-iso-precise`) thành giờ UTC không múi giờ; dòng không có timestamp trả về None."""
    m = TS.match(line.rstrip("\n"))
    if not m:
        return None, line.rstrip("\n")
    base, frac, tz, rest = m.groups()
    t = datetime.fromisoformat(base)
    if frac:
        t += timedelta(microseconds=int(frac[:6].ljust(6, "0")))
    if tz and tz != "Z":
        sign = 1 if tz[0] == "+" else -1
        hh, mm = int(tz[1:3]), int(tz[-2:])
        t -= sign * timedelta(hours=hh, minutes=mm)
    return t, rest


def read_lines(path: Path) -> list[tuple[datetime | None, str]]:
    return [parse_line(s) for s in path.read_text(encoding="utf-8").splitlines()]


def load_dump(path: Path) -> dict[str, list[Doc]]:
    rows: dict[str, list[Doc]] = defaultdict(list)
    for line in path.read_text(encoding="utf-8").splitlines():
        o: Doc = json_util.loads(line, json_options=JSON_OPTIONS)
        rows[o["c"]].append(o["d"])
    return rows


@dataclass(frozen=True)
class Segment:
    """Một lần bộ phát lại bắt đầu phát: giờ thật lúc bắt đầu và thời gian mô phỏng tương ứng."""

    wall: datetime
    sim: datetime


PLAY = re.compile(r"Phát từ (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)")


def replay_segments(lines: Iterable[tuple[datetime | None, str]]) -> list[Segment]:
    out: list[Segment] = []
    for t, text in lines:
        m = PLAY.search(text)
        if t is not None and m:
            out.append(Segment(t, datetime.fromisoformat(m.group(1))))
    return sorted(out, key=lambda s: s.wall)


def to_sim(segments: Sequence[Segment], wall: datetime) -> datetime | None:
    """Thời gian mô phỏng của nguồn tại giờ thật `wall`, theo công thức sim_now của bộ phát lại
    (notes/summary.md mục 2.3) áp cho lần phát gần nhất trước `wall`."""
    seg = None
    for s in segments:
        if s.wall <= wall:
            seg = s
    if seg is None:
        return None
    return seg.sim + timedelta(seconds=config.ALPHA * (wall - seg.wall).total_seconds())


@dataclass(frozen=True)
class DailyRun:
    day: int
    start: datetime | None
    seconds: float
    code: int


START = re.compile(r"^Batch ngày (\d+)$")
END = re.compile(r"^Batch ngày (\d+): mã (-?\d+), (\d+) s$")


def daily_runs(lines: Iterable[tuple[datetime | None, str]]) -> dict[int, DailyRun]:
    """Lần chạy Tác vụ 1 cuối cùng của từng ngày trong log bộ điều phối. Thời gian lấy theo hai
    timestamp nếu log có, không thì theo số giây bộ điều phối in."""
    started: dict[int, datetime | None] = {}
    runs: dict[int, DailyRun] = {}
    for t, text in lines:
        if m := START.match(text):
            started[int(m.group(1))] = t
        elif m := END.match(text):
            day, code, secs = int(m.group(1)), int(m.group(2)), float(m.group(3))
            t0 = started.get(day)
            if t0 is not None and t is not None:
                secs = (t - t0).total_seconds()
            runs[day] = DailyRun(day, t0, secs, code)
    return runs


@dataclass(frozen=True)
class Fault:
    at: datetime
    code: str
    note: str


def read_faults(path: Path) -> list[Fault]:
    """faults.csv: cột `at` (giờ UTC ISO 8601), `code` (L1…L6), `note`."""
    out: list[Fault] = []
    with path.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            at, _ = parse_line(f"{r['at']} -")
            if at is None:
                raise ValueError(f"giờ không hợp lệ trong {path}: {r['at']}")
            out.append(Fault(at, r["code"], r["note"]))
    return out


def prepared_counts(prepared: Path) -> dict[tuple[str, date], tuple[int, int]]:
    """(nguồn, ngày) → (số giao dịch, số giao dịch gian lận) trong `data/prepared/`."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    out: dict[tuple[str, date], tuple[int, int]] = {}
    for source, label in LABELS.items():
        for f in sorted((prepared / source).glob("day=*/data.parquet")):
            col = pq.read_table(f, columns=[label]).column(label)
            fraud = pc.sum(col).as_py() or 0
            out[(source, date.fromisoformat(f.parent.name.removeprefix("day=")))] = (
                len(col),
                int(fraud),
            )
    return out


# --- tính toán ---


def percentile(xs: Sequence[float], q: float) -> float:
    s = sorted(xs)
    return s[int(q * (len(s) - 1))]


def merge_buckets(docs: Iterable[Doc]) -> dict[str, int]:
    c: Counter[str] = Counter()
    for doc in docs:
        c.update({k: int(v) for k, v in doc["buckets"].items()})
    return dict(c)


def latency_summary(docs: Sequence[Doc]) -> tuple[int, list[float], float] | None:
    """(số giao dịch, [p50, p95, p99], lớn nhất), giây, cận trên của ô 0,1 giây."""
    b = merge_buckets(docs)
    if not b:
        return None
    top = (max(int(k) for k in b) + 1) * serving.LATENCY_BUCKET_SECONDS
    return sum(b.values()), serving.latency_quantiles(b, QS), round(top, 1)


def recovery_end(
    series: Sequence[tuple[datetime, float]], at: datetime, next_at: datetime | None = None
) -> datetime | None:
    """Lúc chuỗi giá trị (độ trễ p99 của từng micro-batch) trở về dưới phân vị 95 của nó trong
    1 giờ trước `at`: lần đầu sau đỉnh (tìm trong 1 giờ sau `at`, không quá lỗi kế tiếp). Không
    vượt mức đó thì trả về `at`; chưa trở về thì None."""
    before = [v for t, v in series if at - BASELINE_WINDOW <= t < at]
    baseline = percentile(before, 0.95) if before else 0.0
    stop = min(at + RECOVERY_SEARCH, next_at) if next_at else at + RECOVERY_SEARCH
    after = [(t, v) for t, v in series if at <= t <= stop]
    if not after or max(v for _, v in after) <= baseline:
        return at
    peak = max(range(len(after)), key=lambda i: after[i][1])
    return next((t for t, v in after[peak:] if v <= baseline), None)


def loss_check(
    metrics: Sequence[Doc], prepared: dict[tuple[str, date], tuple[int, int]]
) -> list[tuple[str, date, int, int]]:
    """Với từng (nguồn, ngày) có trong `daily_metrics`: (nguồn, ngày, số giao dịch đã vào hệ thống,
    số giao dịch đã phát). Đã vào hệ thống = bronze − lặp + số đến sau khi ngày đóng (đếm ở
    document của ngày sau)."""
    by = {(m["source"], m["day"].date()): m for m in metrics}
    out: list[tuple[str, date, int, int]] = []
    for (source, day), m in sorted(by.items()):
        if (source, day) not in prepared:
            continue
        nxt = by.get((source, day + timedelta(days=1)))
        late = (nxt or {}).get("n_late") or 0
        got = m["n_bronze"] - (m.get("n_duplicates") or 0) + late
        out.append((source, day, got, prepared[(source, day)][0]))
    return out


POD_GROUPS = [
    (re.compile(r"^stream-driver$"), "stream: driver"),
    (re.compile(r"^stream-.*-exec-\d+$"), "stream: executor"),
    (re.compile(r"^daily-.*-driver$"), "Tác vụ 1: driver"),
    (re.compile(r"^daily-.*-exec-\d+$"), "Tác vụ 1: executor"),
    (re.compile(r"^train-.*-driver$"), "Tác vụ 2: driver"),
    (re.compile(r"^train-.*-exec-\d+$"), "Tác vụ 2: executor"),
    (re.compile(r"^fraud-kafka-dual-role-\d+$"), "Kafka"),
    (re.compile(r"^fraud-mongo-\d+$"), "MongoDB"),
    (re.compile(r"^orchestrator-"), "bộ điều phối"),
    (re.compile(r"^dashboard-"), "dashboard"),
]


def pod_group(name: str) -> str:
    return next((g for p, g in POD_GROUPS if p.match(name)), "khác")


def parse_quantity(s: str) -> float:
    """CPU (`850m` → 0,85 vCPU) hoặc bộ nhớ (`3200Mi` → 3200 MiB)."""
    for suffix, scale in (("m", 0.001), ("Ki", 1 / 1024), ("Mi", 1.0), ("Gi", 1024.0)):
        if s.endswith(suffix):
            return float(s[: -len(suffix)]) * scale
    return float(s)


# --- báo cáo ---


def table(header: Sequence[str], rows: Iterable[Sequence[object]]) -> list[str]:
    def cell(x: object) -> str:
        return f"{x:.4g}" if isinstance(x, float) else str(x)

    out = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    out += ["| " + " | ".join(cell(x) for x in r) + " |" for r in rows]
    return out + [""]


@dataclass
class Inputs:
    rows: dict[str, list[Doc]]
    storage: list[dict[str, list[Doc]]]
    runs: dict[int, DailyRun]
    segments: dict[str, list[Segment]]
    faults: list[Fault]
    top: list[tuple[datetime, str, float, float]]
    prepared: dict[tuple[str, date], tuple[int, int]]
    scale: list[Doc]
    kafka: dict[str, list[int]]


def speed_progress(rows: dict[str, list[Doc]]) -> list[Doc]:
    return sorted(
        (p for p in rows["stream_progress"] if p["name"] == "speed"), key=lambda p: p["at"]
    )


def recoveries(inp: Inputs) -> list[tuple[Fault, datetime | None]]:
    """Thời điểm hồi phục của từng lỗi, theo độ trễ p99 của từng micro-batch (mỗi nguồn một
    document trong `speed_latency`)."""
    series = sorted(
        (d["at"], serving.latency_quantiles(d["buckets"], (0.99,))[0])
        for d in inp.rows["speed_latency"]
    )
    out: list[tuple[Fault, datetime | None]] = []
    for i, f in enumerate(inp.faults):
        nxt = inp.faults[i + 1].at if i + 1 < len(inp.faults) else None
        out.append((f, recovery_end(series, f.at, nxt)))
    return out


def section_throughput(inp: Inputs) -> list[str]:
    sp = [p for p in speed_progress(inp.rows) if p["rows"]]
    if not sp:
        return []
    dur = (sp[-1]["at"] - sp[0]["at"]).total_seconds()
    tot = sum(p["rows"] for p in sp)
    busy = sum(p["rows"] / p["process_rate"] for p in sp if p["process_rate"])
    lag = [p["offsets_behind"] for p in sp if p.get("offsets_behind") is not None]
    out = ["## Thông lượng Speed Layer", ""]
    out += table(
        [
            "Micro-batch có dữ liệu",
            "Giao dịch",
            "Thời gian (giây thật)",
            "Input Rate (gd/giây)",
            "Processing Rate (gd/giây)",
            "Lag lớn nhất (bản tin)",
            "Lag trung vị (bản tin)",
        ],
        [
            [
                len(sp),
                tot,
                round(dur),
                round(tot / dur),
                round(tot / busy),
                max(lag) if lag else "-",
                statistics.median(lag) if lag else "-",
            ]
        ],
    )
    full = [p for p in sp if p["rows"] >= BACKLOG_ROWS and p["process_rate"]]
    if full:
        rate = sum(p["rows"] for p in full) / sum(p["rows"] / p["process_rate"] for p in full)
        out += [
            f"Năng lực tối đa: {round(rate)} giao dịch/giây, tính trên {len(full)} micro-batch đọc "
            f"phần tồn trên Kafka (≥ {BACKLOG_ROWS} bản tin).",
            "",
        ]
    return out


def section_latency(inp: Inputs, rec: list[tuple[Fault, datetime | None]]) -> list[str]:
    docs = inp.rows["speed_latency"]
    whole = latency_summary(docs)
    if whole is None:
        return []
    windows = [(f.at, end or f.at + RECOVERY_SEARCH) for f, end in rec]
    calm = [d for d in docs if not any(a <= d["at"] <= b for a, b in windows)]
    rows: list[list[object]] = [["cả lượt", whole[0], *whole[1], whole[2]]]
    if windows and (s := latency_summary(calm)):
        rows.append(["cả lượt trừ khoảng hồi phục", s[0], *s[1], s[2]])
    for src in config.SOURCES:
        if s := latency_summary([d for d in docs if d["source"] == src]):
            rows.append([f"nguồn {src}", s[0], *s[1], s[2]])
    out = ["## Độ trễ đầu-cuối (giây)", ""]
    out += table(["Phạm vi", "Giao dịch", "p50", "p95", "p99", "Lớn nhất"], rows)
    if not inp.segments:
        return out
    by_day: dict[date, list[Doc]] = defaultdict(list)
    by_hour: dict[int, list[Doc]] = defaultdict(list)
    for d in docs:
        sim = to_sim(inp.segments.get(d["source"], []), d["at"])
        if sim is not None:
            by_day[sim.date()].append(d)
            by_hour[sim.hour].append(d)
    out += ["Theo giờ trong ngày mô phỏng:", ""]
    out += table(
        ["Giờ", "Giao dịch", "p50", "p95", "p99", "Lớn nhất"],
        [[h, s[0], *s[1], s[2]] for h in sorted(by_hour) if (s := latency_summary(by_hour[h]))],
    )
    out += ["Theo ngày mô phỏng:", ""]
    out += table(
        ["Ngày", "Giao dịch", "p50", "p95", "p99", "Lớn nhất"],
        [[d, s[0], *s[1], s[2]] for d in sorted(by_day) if (s := latency_summary(by_day[d]))],
    )
    return out


def section_daily(inp: Inputs) -> list[str]:
    dm = {(m["day"].date(), m["source"]): m for m in inp.rows["daily_metrics"]}
    days = sorted({d for d, _ in dm})
    out = ["## Tác vụ 1, chất lượng tích hợp, nhất quán đặc trưng", ""]
    out += [
        f"Hạn: cả tác vụ {DAY_SECONDS:.0f} giây, đặc trưng terminal {TERMINAL_DEADLINE:.0f} giây "
        "kể từ khi ngày đóng. `tổng` tính từ log bộ điều phối (gồm khởi động pod), `driver` là "
        "`batch_seconds` của nguồn B.",
        "",
    ]
    rows: list[list[object]] = []
    bad = 0
    for day in days:
        a, b = dm.get((day, "A")), dm.get((day, "B"))
        if b is None or a is None:
            continue
        idx = (day - config.SIM_START.date()).days
        run = inp.runs.get(idx)
        steps: dict[str, float] = b.get("steps") or {}
        terminal: float | str = "-"
        if run and b.get("batch_seconds"):
            startup = run.seconds - b["batch_seconds"] - steps.get("cleanup", 0.0)
            terminal = round(startup + steps.get("terminal", 0.0))
        for m in (a, b):
            if m["n_bronze"] != m["n_silver"] + m["n_quarantine"] + (m.get("n_duplicates") or 0):
                bad += 1
        rows.append(
            [
                idx,
                day,
                round(run.seconds) if run else "-",
                round(b.get("batch_seconds") or 0),
                terminal,
                a.get("feature_mismatch_rate"),
                b.get("feature_mismatch_rate"),
                (a.get("n_duplicates") or 0) + (b.get("n_duplicates") or 0),
                (a.get("n_late") or 0) + (b.get("n_late") or 0),
                " ".join(f"{k}={v:.0f}" for k, v in steps.items()),
            ]
        )
    out += table(
        [
            "Ngày",
            "Ngày lịch",
            "Tổng (giây)",
            "Driver (giây)",
            "Terminal sẵn sàng (giây)",
            "Lệch A",
            "Lệch B",
            "Lặp",
            "Đến trễ",
            "Từng bước (giây, nguồn B)",
        ],
        rows,
    )
    out += [f"Số (ngày, nguồn) vi phạm bronze = silver + quarantine + lặp: {bad}.", ""]
    return out


def section_loss(inp: Inputs) -> list[str]:
    if not inp.prepared:
        return []
    checks = loss_check(inp.rows["daily_metrics"], inp.prepared)
    wrong = [c for c in checks if c[2] != c[3]]
    out = ["## Không mất giao dịch", ""]
    out += [f"So {len(checks)} (nguồn, ngày); lệch: {len(wrong)}.", ""]
    if wrong:
        out += table(["Nguồn", "Ngày", "Vào hệ thống", "Đã phát"], wrong)
    labels = {date.fromisoformat(r["day"]): r["n"] for r in inp.rows.get("labels", [])}
    if labels:
        lab_rows: list[list[object]] = []
        for day, n in sorted(labels.items()):
            src_day = day - timedelta(days=config.LABEL_DELAY_DAYS)
            expect = sum(inp.prepared.get((s, src_day), (0, 0))[1] for s in config.SOURCES)
            if n != expect:
                lab_rows.append([day, n, expect])
        out += [f"Nhãn ở bronze: {len(labels)} ngày, lệch {len(lab_rows)} ngày.", ""]
        if lab_rows:
            out += table(["Ngày nhãn", "Ở bronze", "Giao dịch gian lận 7 ngày trước"], lab_rows)
    return out


def section_models(inp: Inputs) -> list[str]:
    ev = sorted(
        (m for m in inp.rows["meta"] if str(m["_id"]).startswith("eval:")),
        key=lambda m: (m["source"], m["day"]),
    )
    if not ev:
        return []
    out = ["## Mô hình", ""]
    return out + table(
        [
            "Nguồn",
            "Phiên bản",
            "PR-AUC",
            "CP@100",
            "Dòng huấn luyện",
            "Gian lận",
            "Dòng kiểm tra",
            "Thời gian (giây)",
        ],
        [
            [
                m["source"],
                m["version"],
                round(m["pr_auc"], 4),
                round(m["cp_at_100"], 4),
                m["n_train"],
                m["n_train_fraud"],
                m["n_test"],
                round(m["train_seconds"]),
            ]
            for m in ev
        ],
    )


def section_faults(inp: Inputs, rec: list[tuple[Fault, datetime | None]]) -> list[str]:
    if not rec:
        return []
    docs = inp.rows["speed_latency"]
    sp = speed_progress(inp.rows)
    rows: list[list[object]] = []
    for f, end in rec:
        stop = end or f.at + RECOVERY_SEARCH
        s = latency_summary([d for d in docs if f.at <= d["at"] <= stop])
        biggest = [p["rows"] for p in sp if f.at <= p["at"] <= stop]
        runs = [
            r
            for r in inp.runs.values()
            if r.start and f.at - timedelta(minutes=5) <= r.start <= stop
        ]
        rows.append(
            [
                f.code,
                f.at.strftime("%H:%M:%S"),
                f.note,
                round((end - f.at).total_seconds()) if end else "chưa hồi phục",
                max(biggest) if biggest else "-",
                s[1][2] if s else "-",
                s[2] if s else "-",
                ", ".join(f"{r.day}: {r.seconds:.0f}" for r in sorted(runs, key=lambda r: r.day))
                or "-",
            ]
        )
    out = ["## Hồi phục sau lỗi", ""]
    return out + table(
        [
            "Lỗi",
            "Giờ UTC",
            "Ghi chú",
            "Hồi phục (giây)",
            "Micro-batch lớn nhất (bản tin)",
            "p99 trong khoảng (giây)",
            "Độ trễ lớn nhất (giây)",
            "Tác vụ 1 trong khoảng (ngày: giây)",
        ],
        rows,
    )


def section_resources(inp: Inputs) -> list[str]:
    if not inp.top:
        return []
    cpu: dict[str, list[float]] = defaultdict(list)
    mem: dict[str, list[float]] = defaultdict(list)
    for _, pod, c, m in inp.top:
        cpu[pod_group(pod)].append(c)
        mem[pod_group(pod)].append(m)
    out = ["## Tài nguyên từng Pod (kubectl top, mỗi 60 giây)", ""]
    return out + table(
        [
            "Nhóm",
            "Mẫu",
            "CPU trung vị (vCPU)",
            "CPU lớn nhất (vCPU)",
            "Bộ nhớ trung vị (MiB)",
            "Bộ nhớ lớn nhất (MiB)",
        ],
        [
            [
                g,
                len(cpu[g]),
                round(statistics.median(cpu[g]), 2),
                round(max(cpu[g]), 2),
                round(statistics.median(mem[g])),
                round(max(mem[g])),
            ]
            for g in sorted(cpu)
        ],
    )


def section_storage(inp: Inputs) -> list[str]:
    out: list[str] = []
    for rows in inp.storage:
        if not rows.get("collstats") and not rows.get("s3"):
            continue
        at = rows["dump"][0]["at"] if rows.get("dump") else "?"
        t_batch = next((m.get("t_batch") for m in rows["meta"] if m["_id"] == "batch"), "?")
        out += [f"## Dữ liệu tích lũy, xuất lúc {at} (T_batch = {t_batch})", ""]
        out += table(
            ["Vùng S3", "File", "MiB"],
            [[r["zone"], r["files"], round(r["bytes"] / 2**20)] for r in rows.get("s3", [])],
        )
        out += table(
            ["Collection", "Document", "Dữ liệu (MiB)", "Trên đĩa (MiB)", "Index (MiB)"],
            [
                [
                    r["name"],
                    r["count"],
                    round(r["size"] / 2**20),
                    round(r["storage_size"] / 2**20),
                    round(r["index_size"] / 2**20),
                ]
                for r in rows.get("collstats", [])
            ],
        )
    return out


def charts(inp: Inputs, out_dir: Path) -> list[str]:
    """Biểu đồ PNG; matplotlib chỉ cài trong nhóm dependency `report`."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    names: list[str] = []
    sp = [p for p in speed_progress(inp.rows) if p.get("offsets_behind") is not None]
    if sp:
        fig, ax = plt.subplots(figsize=(12, 4))
        ax.plot([p["at"] for p in sp], [p["offsets_behind"] for p in sp], linewidth=0.6)
        for f in inp.faults:
            # Trục thời gian của matplotlib tính bằng ngày kể từ 1970-01-01
            x = (f.at - MPL_EPOCH).total_seconds() / 86400
            ax.axvline(x, color="red", linewidth=0.8)
            ax.annotate(f.code, (x, 0.0), color="red")
        ax.set_ylabel("consumer lag (bản tin)")
        ax.set_xlabel("giờ UTC")
        fig.savefig(out_dir / "lag.png", dpi=120, bbox_inches="tight")
        plt.close(fig)
        names.append("lag.png")
    runs = sorted(inp.runs.values(), key=lambda r: r.day)
    if runs:
        fig, ax = plt.subplots(figsize=(12, 4))
        ax.plot([r.day for r in runs], [r.seconds for r in runs], marker=".", linewidth=0.6)
        ax.axhline(DAY_SECONDS, color="red", linewidth=0.8)
        ax.set_xlabel("ngày mô phỏng")
        ax.set_ylabel("Tác vụ 1 (giây thật)")
        fig.savefig(out_dir / "daily.png", dpi=120, bbox_inches="tight")
        plt.close(fig)
        names.append("daily.png")
    ev = [m for m in inp.rows["meta"] if str(m["_id"]).startswith("eval:")]
    if ev:
        fig, (a1, a2) = plt.subplots(1, 2, figsize=(12, 4))
        for src in config.SOURCES:
            e = sorted((m for m in ev if m["source"] == src), key=lambda m: m["day"])
            a1.plot(
                [m["day"] for m in e], [m["pr_auc"] for m in e], marker=".", label=f"PR-AUC {src}"
            )
            a1.plot(
                [m["day"] for m in e],
                [m["cp_at_100"] for m in e],
                marker="x",
                label=f"CP@100 {src}",
            )
            a2.scatter([m["n_train"] for m in e], [m["train_seconds"] for m in e], label=src)
        a1.set_xlabel("ngày huấn luyện")
        a1.legend()
        a2.set_xlabel("số dòng huấn luyện")
        a2.set_ylabel("thời gian huấn luyện (giây)")
        a2.legend()
        fig.savefig(out_dir / "models.png", dpi=120, bbox_inches="tight")
        plt.close(fig)
        names.append("models.png")
    return names


def section_scale(inp: Inputs) -> list[str]:
    if not inp.scale:
        return []
    rows: list[list[object]] = []
    for r in sorted(inp.scale, key=lambda r: (r["job"], r["executors"])):
        if r["job"] == "daily.py":
            steps: dict[str, float] = r.get("steps") or {}
            detail = " ".join(f"{k}={v:.0f}" for k, v in steps.items())
            rows.append(
                [
                    r["job"],
                    r["executors"],
                    r["code"],
                    r["wall_seconds"],
                    round(r.get("batch_seconds") or 0),
                    detail,
                ]
            )
        else:
            rows.append(
                [
                    r["job"],
                    r["executors"],
                    r["code"],
                    r["wall_seconds"],
                    f"A {r.get('train_seconds_A') or 0:.0f}, B {r.get('train_seconds_B') or 0:.0f}",
                    f"dòng huấn luyện A {r.get('n_train_A')}, B {r.get('n_train_B')}",
                ]
            )
    out = ["## Mở rộng ngang (Batch Layer)", ""]
    return out + table(
        [
            "Job",
            "Executor",
            "Mã",
            "Tổng (giây, gồm khởi động pod)",
            "Trong driver (giây)",
            "Chi tiết",
        ],
        rows,
    )


def section_kafka(inp: Inputs) -> list[str]:
    if not inp.kafka:
        return []
    out = ["## Dung lượng Kafka (kafka-log-dirs, mọi bản sao)", ""]
    return out + table(
        ["Topic", "Bản sao partition", "Tổng (MiB)", "Partition lớn nhất (MiB)"],
        [
            [t, len(v), round(sum(v) / 2**20), round(max(v) / 2**20)]
            for t, v in sorted(inp.kafka.items())
        ],
    )


def read_kafka(path: Path) -> dict[str, list[int]]:
    """Dòng JSON của `kafka-log-dirs.sh --describe` → topic → dung lượng từng bản sao partition."""
    line = next(s for s in path.read_text(encoding="utf-8").splitlines() if s.startswith("{"))
    out: dict[str, list[int]] = defaultdict(list)
    for broker in json.loads(line)["brokers"]:
        for log_dir in broker["logDirs"]:
            for part in log_dir["partitions"]:
                out[part["partition"].rsplit("-", 1)[0]].append(int(part["size"]))
    return dict(out)


def read_jsonl(path: Path) -> list[Doc]:
    return [json.loads(s) for s in path.read_text(encoding="utf-8").splitlines() if s.strip()]


def read_top(path: Path) -> list[tuple[datetime, str, float, float]]:
    out: list[tuple[datetime, str, float, float]] = []
    for t, text in read_lines(path):
        parts = text.split()
        if t is not None and len(parts) == 3:
            out.append((t, parts[0], parse_quantity(parts[1]), parse_quantity(parts[2])))
    return out


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--dump", type=Path, action="append", required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--orchestrator-log", type=Path, action="append", default=[])
    p.add_argument("--replay-log", action="append", default=[], metavar="NGUỒN=FILE")
    p.add_argument("--faults", type=Path)
    p.add_argument("--top", type=Path)
    p.add_argument("--prepared", type=Path)
    p.add_argument("--scale", type=Path, help="các dòng JSON do tools/scale_run.py in ra")
    p.add_argument("--kafka", type=Path, help="kết quả kafka-log-dirs.sh --describe")
    args = p.parse_args()

    dumps = [load_dump(d) for d in args.dump]
    inp = Inputs(
        rows=dumps[-1],
        storage=dumps,
        runs=daily_runs([line for f in args.orchestrator_log for line in read_lines(f)]),
        segments={
            src: replay_segments(read_lines(Path(f)))
            for src, f in (s.split("=", 1) for s in args.replay_log)
        },
        faults=sorted(read_faults(args.faults), key=lambda f: f.at) if args.faults else [],
        top=read_top(args.top) if args.top else [],
        prepared=prepared_counts(args.prepared) if args.prepared else {},
        scale=read_jsonl(args.scale) if args.scale else [],
        kafka=read_kafka(args.kafka) if args.kafka else {},
    )
    args.out.mkdir(parents=True, exist_ok=True)
    rec = recoveries(inp)
    lines = [f"# Số liệu lượt chạy (tạo lúc {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC)", ""]
    for section in (
        section_throughput(inp),
        section_latency(inp, rec),
        section_faults(inp, rec),
        section_daily(inp),
        section_loss(inp),
        section_models(inp),
        section_resources(inp),
        section_storage(inp),
        section_kafka(inp),
        section_scale(inp),
    ):
        lines += section
    lines += [f"![{n}]({n})" for n in charts(inp, args.out)]
    (args.out / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
