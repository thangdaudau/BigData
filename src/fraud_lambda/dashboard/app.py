"""Dashboard Streamlit đọc Serving Layer.

Chạy: `uv run --group dashboard streamlit run src/fraud_lambda/dashboard/app.py`.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
import streamlit as st

from fraud_lambda import serving
from fraud_lambda.config import SOURCES, TOP_K

st.set_page_config(page_title="Cảnh báo gian lận thẻ", layout="wide")
st.title("Cảnh báo gian lận thẻ")
db = serving.db()


def frame(docs: list[dict[str, Any]]) -> pd.DataFrame:
    return pd.DataFrame(docs)


# --- Thẻ nghi vấn: mỗi ngày, mỗi thẻ lấy risk_score cao nhất, hiện k thẻ đầu ---
st.header(f"Top {TOP_K} thẻ nghi vấn theo ngày")
for col, source in zip(st.columns(len(SOURCES)), SOURCES, strict=True):
    with col:
        st.subheader(f"Nguồn {source}")
        pipeline: list[dict[str, Any]] = [
            {"$match": {"source": source, "risk_score": {"$ne": None}}},
            {
                "$group": {
                    "_id": {
                        "day": {"$dateTrunc": {"date": "$event_time", "unit": "day"}},
                        "customer_id": "$customer_id",
                    },
                    "score": {"$max": "$risk_score"},
                    "n_tx": {"$sum": 1},
                }
            },
            {"$sort": {"_id.day": -1, "score": -1}},
        ]
        cards = frame(
            [
                {"day": d["_id"]["day"].date(), "customer_id": d["_id"]["customer_id"], **d}
                for d in db[serving.SCORED].aggregate(pipeline)
            ]
        )
        if cards.empty:
            st.info("Chưa có giao dịch được chấm điểm (chưa có mô hình).")
            continue
        days = sorted(cards["day"].unique(), reverse=True)[:3]
        day = st.selectbox("Ngày", days, key=f"day_{source}")
        top = cards[cards["day"] == day].head(TOP_K)
        st.dataframe(top[["customer_id", "score", "n_tx"]], hide_index=True)

# --- Thống kê theo ngày ---
st.header("Thống kê theo ngày")
stats = frame(list(db[serving.DAILY_STATS].find({}, {"_id": 0})))
if not stats.empty:
    totals = stats[stats["dim"] == "all"].copy()
    totals["fraud_rate"] = totals.get("n_fraud", pd.Series(dtype=float)) / totals["n_tx"]
    for metric, label in (
        ("n_tx", "Số giao dịch"),
        ("sum_amount", "Tổng số tiền"),
        ("fraud_rate", "Tỷ lệ gian lận (nhãn về sau 7 ngày)"),
    ):
        st.subheader(label)
        st.line_chart(totals.pivot_table(index="day", columns="source", values=metric))
    b = stats[(stats["source"] == "B") & (stats["dim"] != "all")]
    if not b.empty:
        dim = st.selectbox("Chiều của nguồn B", sorted(b["dim"].unique()))
        st.bar_chart(
            b[b["dim"] == dim].pivot_table(index="day", columns="value", values="n_tx"),
            stack=True,
        )

# --- Vận hành ---
st.header("Vận hành")
# Độ trễ đầu-cuối = lúc ghi điểm vào Mongo − lúc bản tin vào Kafka, gộp mọi micro-batch đã chạy
buckets: dict[str, int] = {}
for doc in db[serving.SPEED_LATENCY].find({}, {"buckets": 1}):
    for k, n in doc["buckets"].items():
        buckets[k] = buckets.get(k, 0) + int(n)
if buckets:
    p50, p95, p99 = serving.latency_quantiles(buckets, (0.5, 0.95, 0.99))
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Số giao dịch đã chấm", f"{sum(buckets.values()):,}")
    c2.metric("Độ trễ đầu-cuối p50 (giây)", f"{p50:.1f}")
    c3.metric("p95 (giây)", f"{p95:.1f}")
    c4.metric("p99 (giây)", f"{p99:.1f}")
progress = frame(
    list(
        db[serving.STREAM_PROGRESS].find(
            {}, {"_id": 0, "name": 1, "at": 1, "process_rate": 1, "offsets_behind": 1}
        )
    )
)
if not progress.empty:
    st.subheader("Thông lượng theo truy vấn (bản ghi/giây)")
    # Mỗi truy vấn một đường nối các điểm của riêng nó (bronze ghi tiến trình thưa hơn speed)
    st.line_chart(progress, x="at", y="process_rate", color="name")
    st.subheader("Số bản ghi còn tồn trên Kafka sau mỗi micro-batch")
    st.line_chart(progress, x="at", y="offsets_behind", color="name")
st.subheader("Chất lượng tích hợp và nhất quán đặc trưng")
st.dataframe(
    frame(list(db[serving.DAILY_METRICS].find({}, {"_id": 0}).sort("day", -1))), hide_index=True
)
st.subheader("Đánh giá mô hình")
st.dataframe(
    frame(list(db[serving.META].find({"_id": {"$regex": "^eval:"}}, {"_id": 0, "split": 0}))),
    hide_index=True,
)
