"""Tính đặc trưng thời gian, khách hàng, terminal (Batch và Speed cùng dùng; đặc trưng khách hàng
có thêm bản Python cho từng partition của Speed Layer).

Định nghĩa ở notes/summary.md, mục 2.4. Cửa sổ khách hàng n ngày của giao dịch tại thời điểm t,
thuộc giờ h, gồm mọi giao dịch của khách từ đầu giờ h - (24n - 1) đến t, kể cả giao dịch hiện tại.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from fraud_lambda.config import (
    FEATURES_AHEAD_DAYS,
    SIM_START,
    TERMINAL_DELAY_DAYS,
    WINDOWS,
    sim_day,
)
from fraud_lambda.schema import TERMINAL_FEATURES, TIME_FORMAT

MAX_WINDOW_HOURS = 24 * max(WINDOWS) - 1
EPOCH = datetime(1970, 1, 1)


def hour_of(ts: Column) -> Column:
    """Đầu giờ chứa thời điểm `ts`."""
    return F.date_trunc("hour", ts)


def _hour_index(ts: Column) -> Column:
    """Số giờ tính từ epoch (so sánh giờ bằng số nguyên)."""
    return F.floor(F.unix_timestamp(ts) / 3600)


def time_features(tx: DataFrame) -> DataFrame:
    # dayofweek: 1 = Chủ nhật, 7 = thứ Bảy
    return tx.withColumns(
        {
            "TX_DURING_WEEKEND": F.dayofweek("event_time").isin(1, 7).cast("int"),
            "TX_DURING_NIGHT": (F.hour("event_time") <= 6).cast("int"),
        }
    )


def hourly_aggregates(tx: DataFrame) -> DataFrame:
    """Số giao dịch và tổng số tiền theo (customer_id, hour)."""
    return tx.groupBy("customer_id", hour_of(F.col("event_time")).alias("hour")).agg(
        F.count("*").alias("nb_tx"), F.sum("amount").alias("sum_amount")
    )


def _window_sums(hi: Column, lo_hour: Column, nb: Column, amount: Column) -> list[Column]:
    """Tổng `nb`, `amount` trong từng cửa sổ, với `hi` là giờ của giao dịch đang xét và
    `lo_hour` là giờ của phần tử được cộng."""
    sums: list[Column] = []
    for n in WINDOWS:
        inside = lo_hour >= hi - (24 * n - 1)
        sums.append(F.sum(F.when(inside, nb).otherwise(0)).alias(f"nb_{n}"))
        sums.append(F.sum(F.when(inside, amount).otherwise(0.0)).alias(f"amt_{n}"))
    return sums


def customer_features(tx: DataFrame, prior_hourly: DataFrame) -> DataFrame:
    """7 đặc trưng khách hàng cho mỗi giao dịch của `tx`.

    `prior_hourly` (customer_id, hour, nb_tx, sum_amount) là tổng hợp theo giờ của các giao dịch
    KHÔNG nằm trong `tx`. Cửa sổ của một giao dịch = các dòng `prior_hourly` có giờ trong cửa sổ
    và không muộn hơn giờ của nó, cộng các giao dịch cùng khách trong `tx` có thời điểm không
    muộn hơn nó và giờ nằm trong cửa sổ.
    """
    t = tx.select("tx_id", "customer_id", "event_time", "amount").withColumn(
        "h", _hour_index(F.col("event_time"))
    )
    p = prior_hourly.select(
        F.col("customer_id").alias("p_customer"),
        _hour_index(F.col("hour")).alias("p_h"),
        F.col("nb_tx").cast("long").alias("p_nb"),
        F.col("sum_amount").cast("double").alias("p_amt"),
    )
    from_prior = (
        t.join(
            p,
            (t["customer_id"] == p["p_customer"])
            & (p["p_h"] <= t["h"])
            & (p["p_h"] >= t["h"] - MAX_WINDOW_HOURS),
        )
        .groupBy("tx_id")
        .agg(*_window_sums(F.col("h"), F.col("p_h"), F.col("p_nb"), F.col("p_amt")))
    )
    o = t.select(
        F.col("customer_id").alias("o_customer"),
        F.col("event_time").alias("o_time"),
        F.col("h").alias("o_h"),
        F.col("amount").alias("o_amt"),
    )
    from_tx = (
        t.join(
            o,
            (t["customer_id"] == o["o_customer"])
            & (o["o_time"] <= t["event_time"])
            & (o["o_h"] >= t["h"] - MAX_WINDOW_HOURS),
        )
        .groupBy("tx_id")
        .agg(*_window_sums(F.col("h"), F.col("o_h"), F.lit(1), F.col("o_amt")))
    )
    totals = (
        from_tx.unionByName(from_prior)
        .groupBy("tx_id")
        .agg(
            *[F.sum(f"nb_{n}").alias(f"nb_{n}") for n in WINDOWS],
            *[F.sum(f"amt_{n}").alias(f"amt_{n}") for n in WINDOWS],
        )
    )
    feats: dict[str, Column] = {}
    for n in WINDOWS:
        feats[f"CUSTOMER_ID_NB_TX_{n}DAY_WINDOW"] = F.col(f"nb_{n}").cast("double")
        # Cửa sổ luôn chứa chính giao dịch nên số giao dịch ≥ 1
        feats[f"CUSTOMER_ID_AVG_AMOUNT_{n}DAY_WINDOW"] = F.col(f"amt_{n}") / F.col(f"nb_{n}")
    out = tx.join(totals, "tx_id").withColumns(feats)
    out = out.withColumn(
        "CUSTOMER_ID_AMOUNT_RATIO_30DAY_WINDOW",
        F.col("amount") / F.col("CUSTOMER_ID_AVG_AMOUNT_30DAY_WINDOW"),
    )
    return out.drop(*[f"nb_{n}" for n in WINDOWS], *[f"amt_{n}" for n in WINDOWS])


def customer_feature_rows(
    tx: list[dict[str, Any]], prior_hourly: list[dict[str, Any]]
) -> list[dict[str, float]]:
    """customer_features tính bằng Python cho các giao dịch `tx` (customer_id, event_time, amount)
    khi đã có đủ giao dịch và tổng hợp giờ (customer_id, hour, nb_tx, sum_amount) của mỗi khách
    trong `tx`; kết quả theo thứ tự của `tx`. Speed Layer dùng trong từng partition."""
    prior: dict[str, list[tuple[int, int, float]]] = defaultdict(list)
    for p in prior_hourly:
        prior[p["customer_id"]].append((_hour_of(p["hour"]), p["nb_tx"], p["sum_amount"]))
    same: dict[str, list[tuple[datetime, int, float]]] = defaultdict(list)
    for o in tx:
        same[o["customer_id"]].append((o["event_time"], _hour_of(o["event_time"]), o["amount"]))
    out: list[dict[str, float]] = []
    for t in tx:
        cust, h = t["customer_id"], _hour_of(t["event_time"])
        feats: dict[str, float] = {}
        for n in WINDOWS:
            lo = h - (24 * n - 1)
            nb, amt = 0, 0.0
            for p_h, p_nb, p_amt in prior[cust]:
                if lo <= p_h <= h:
                    nb += p_nb
                    amt += p_amt
            for o_time, o_h, o_amt in same[cust]:
                if o_time <= t["event_time"] and o_h >= lo:
                    nb += 1
                    amt += o_amt
            feats[f"CUSTOMER_ID_NB_TX_{n}DAY_WINDOW"] = float(nb)
            feats[f"CUSTOMER_ID_AVG_AMOUNT_{n}DAY_WINDOW"] = amt / nb
        feats["CUSTOMER_ID_AMOUNT_RATIO_30DAY_WINDOW"] = (
            t["amount"] / feats["CUSTOMER_ID_AVG_AMOUNT_30DAY_WINDOW"]
        )
        out.append(feats)
    return out


def _hour_of(ts: datetime) -> int:
    """Số giờ tính từ epoch của thời điểm UTC không kèm múi giờ, như _hour_index."""
    return int((ts - EPOCH).total_seconds() // 3600)


def label_table(bronze_labels: DataFrame) -> DataFrame:
    """Bản ghi nhãn ở bronze → (tx_id, feedback_day), một dòng mỗi giao dịch gian lận."""
    return (
        bronze_labels.where(F.col("TRANSACTION_ID").isNotNull() & (F.col("TX_FRAUD") == 1))
        .select(
            F.concat_ws(":", "SOURCE", "TRANSACTION_ID").alias("tx_id"),
            F.to_date(F.try_to_timestamp(F.col("FEEDBACK_DATETIME"), F.lit(TIME_FORMAT))).alias(
                "feedback_day"
            ),
        )
        .groupBy("tx_id")
        .agg(F.min("feedback_day").alias("feedback_day"))
    )


def terminal_features(silver_a: DataFrame, labels: DataFrame, target_day: int) -> DataFrame:
    """6 đặc trưng terminal dùng cho giao dịch của ngày `target_day` (chỉ số ngày).

    Cửa sổ n ngày kết thúc ở ngày `target_day - TERMINAL_DELAY_DAYS`; chỉ dùng nhãn có ngày phản
    hồi không muộn hơn ngày batch tính (`target_day - 2`). Kết quả: terminal_id, day, 6 đặc trưng.
    """
    end = target_day - TERMINAL_DELAY_DAYS
    start = end - max(WINDOWS) + 1
    known = labels.where(
        F.col("feedback_day") <= F.lit(sim_day(target_day - FEATURES_AHEAD_DAYS))
    ).select("tx_id", F.lit(1).alias("fraud"))
    tx = (
        silver_a.select("tx_id", "terminal_id", F.to_date("event_time").alias("d"))
        .where(F.col("d").between(F.lit(sim_day(start)), F.lit(sim_day(end))))
        .join(known, "tx_id", "left")
        .fillna(0, ["fraud"])
    )
    aggs: list[Column] = []
    for n in WINDOWS:
        inside = F.col("d") >= F.lit(sim_day(end - n + 1))
        aggs.append(F.sum(F.when(inside, 1).otherwise(0)).alias(f"nb_{n}"))
        aggs.append(F.sum(F.when(inside, F.col("fraud")).otherwise(0)).alias(f"fr_{n}"))
    out = tx.groupBy("terminal_id").agg(*aggs)
    cols: dict[str, Column] = {}
    for n in WINDOWS:
        nb = F.col(f"nb_{n}")
        cols[f"TERMINAL_ID_NB_TX_{n}DAY_WINDOW"] = nb.cast("double")
        cols[f"TERMINAL_ID_RISK_{n}DAY_WINDOW"] = F.when(nb > 0, F.col(f"fr_{n}") / nb).otherwise(
            0.0
        )
    day = F.lit(sim_day(target_day)).alias("day")
    return out.select("terminal_id", day, *[c.alias(k) for k, c in cols.items()])


def build_features(tx: DataFrame, prior_hourly: DataFrame, terminal: DataFrame | None) -> DataFrame:
    """Mọi cột của `tx` (khung silver) cùng toàn bộ đặc trưng đã tính.

    `terminal` (terminal_id, day, 6 đặc trưng) chỉ dùng cho nguồn A; terminal không có dòng nào
    cho ngày của giao dịch thì 6 biến bằng 0.
    """
    out = customer_features(time_features(tx), prior_hourly)
    if terminal is None:
        return out
    out = out.withColumn("_day", F.to_date("event_time"))
    t = terminal.withColumnRenamed("terminal_id", "_terminal").withColumnRenamed("day", "_tday")
    out = out.join(
        t, (out["terminal_id"] == t["_terminal"]) & (out["_day"] == t["_tday"]), "left"
    ).drop("_terminal", "_tday", "_day")
    return out.fillna(0.0, TERMINAL_FEATURES)


def silver_days(start: int, end: int) -> Column:
    """Điều kiện lọc phân vùng `day` của bảng theo khoảng chỉ số ngày [start, end]."""
    first = (SIM_START + timedelta(days=start)).date()
    last = (SIM_START + timedelta(days=end)).date()
    return F.col("day").between(F.lit(first), F.lit(last))
