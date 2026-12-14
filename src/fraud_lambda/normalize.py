"""Chuẩn hóa bản tin của nguồn A và B về khung chung (Batch và Speed cùng gọi)."""

from __future__ import annotations

from typing import NamedTuple

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from fraud_lambda.config import SIM_END, SIM_START
from fraud_lambda.schema import B_EXTRA, SILVER_COLUMNS, TIME_FORMAT

REASON = "reason"


class Normalized(NamedTuple):
    valid: DataFrame  # khung silver, đã bỏ lặp theo tx_id
    quarantine: DataFrame  # bản tin gốc kèm cột `reason`


def _prefixed(source: str, c: Column) -> Column:
    return F.concat(F.lit(f"{source}:"), c.cast("string"))


def to_common(df: DataFrame, source: str) -> DataFrame:
    """Mọi bản tin của `df` ở khung chung, kèm cột `reason` (null nếu hợp lệ) và các cột gốc
    (tiền tố `raw_`, để ghi quarantine)."""
    if source == "A":
        mapped = {
            "tx_id": _prefixed("A", F.col("TRANSACTION_ID")),
            "event_time": F.try_to_timestamp(F.col("TX_DATETIME"), F.lit(TIME_FORMAT)),
            "customer_id": _prefixed("A", F.col("CUSTOMER_ID")),
            "amount": F.col("TX_AMOUNT").cast("double"),
            "terminal_id": F.col("TERMINAL_ID").cast("long"),
        }
        ids_present = (
            F.col("TRANSACTION_ID").isNotNull()
            & F.col("CUSTOMER_ID").isNotNull()
            & F.col("TERMINAL_ID").isNotNull()
        )
    else:
        mapped = {
            "tx_id": _prefixed("B", F.col("transaction_id")),
            "event_time": F.try_to_timestamp(F.col("transaction_datetime"), F.lit(TIME_FORMAT)),
            "customer_id": _prefixed("B", F.col("customer_id")),
            "amount": F.col("transaction_amount").cast("double"),
            **{c: F.col(c) for c in B_EXTRA},
        }
        ids_present = F.col("transaction_id").isNotNull() & F.col("customer_id").isNotNull()
    raw = [F.col(c).alias(f"raw_{c}") for c in df.columns if c not in ("kafka_ts", "day")]
    extra = [F.col("kafka_ts")] if "kafka_ts" in df.columns else []
    out = df.select(
        *[e.alias(name) for name, e in mapped.items()],
        F.lit(source).alias("source"),
        ids_present.alias("_ids"),
        *extra,
        *raw,
    )
    reason = (
        F.when(~F.col("_ids"), "missing_id")
        .when(F.col("event_time").isNull(), "missing_time")
        .when(F.col("amount").isNull() | (F.col("amount") <= 0), "bad_amount")
        .when(
            (F.col("event_time") < F.lit(SIM_START)) | (F.col("event_time") >= F.lit(SIM_END)),
            "out_of_range",
        )
    )
    return out.withColumn(REASON, reason).drop("_ids")


def split(common: DataFrame, source: str) -> Normalized:
    """Tách bản tin hợp lệ (khung silver, bỏ lặp) và bản tin lỗi."""
    raw_cols = [c for c in common.columns if c.startswith("raw_")]
    extra = ["kafka_ts"] if "kafka_ts" in common.columns else []
    valid = (
        common.where(F.col(REASON).isNull())
        .select(*SILVER_COLUMNS[source], *extra)
        # Mã giao dịch thuộc đúng một khách; kèm customer_id để dữ liệu đã chia theo khách
        # (Speed Layer) không phải chia lại
        .dropDuplicates(["customer_id", "tx_id"])
    )
    quarantine = common.where(F.col(REASON).isNotNull()).select(
        *[F.col(c).alias(c.removeprefix("raw_")) for c in raw_cols], REASON
    )
    return Normalized(valid, quarantine)


def normalize(df: DataFrame, source: str) -> Normalized:
    return split(to_common(df, source), source)
