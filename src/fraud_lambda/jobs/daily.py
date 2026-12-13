"""Tác vụ 1: batch của một ngày mô phỏng đã đóng (mục 3.2).

spark-submit daily.py --day D (chỉ số ngày tính từ 0).
"""

from __future__ import annotations

import argparse
import time
from datetime import datetime, timedelta
from typing import Any

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from fraud_lambda import serving
from fraud_lambda.config import (
    FEATURES_AHEAD_DAYS,
    LABEL_DELAY_DAYS,
    SIM_START,
    SOURCES,
    TERMINAL_DELAY_DAYS,
    TOPIC_LABELS,
    TX_TOPIC,
    WINDOWS,
    day_end,
    features_path,
    quarantine_path,
    silver_path,
    sim_day,
    spark_session,
)
from fraud_lambda.features import (
    build_features,
    hourly_aggregates,
    label_table,
    silver_days,
    terminal_features,
)
from fraud_lambda.jobs.bronze import read_bronze
from fraud_lambda.normalize import REASON, split, to_common
from fraud_lambda.schema import (
    B_CATEGORICAL,
    COMPUTED_FEATURES,
    FEATURE_COLUMNS,
    TERMINAL_FEATURES,
    TIME_FEATURES,
)

# Chiều thống kê thêm cho nguồn B (mục 3.2, bước 6)
STAT_DIMENSIONS = {"A": [], "B": ["merchant_category", "card_present_cnp", "three_ds_auth_result"]}
TOLERANCE = 1e-6
assert all(d in B_CATEGORICAL for d in STAT_DIMENSIONS["B"])


def day_start(index: int) -> datetime:
    return SIM_START + timedelta(days=index)


def read_silver(spark: SparkSession, source: str, first: int, last: int) -> DataFrame:
    return spark.read.parquet(silver_path(source)).where(silver_days(first, last))


def write_day(df: DataFrame, path: str, day: int) -> None:
    """Ghi đè đúng phân vùng `day` (partitionOverwriteMode = dynamic)."""
    df.withColumn("day", F.lit(sim_day(day))).write.mode("overwrite").partitionBy("day").parquet(
        path
    )


def normalize_day(spark: SparkSession, source: str, day: int) -> dict[str, int]:
    """Bước 2: bronze ngày `day` → silver và quarantine; trả về số bản ghi từng loại."""
    bronze = read_bronze(spark, TX_TOPIC[source]).where(F.col("day") == F.lit(sim_day(day)))
    common = to_common(bronze, source).cache()
    n_bronze = common.count()
    n_valid = common.where(F.col(REASON).isNull()).count()
    norm = split(common, source)
    write_day(norm.valid.drop("kafka_ts"), silver_path(source), day)
    write_day(norm.quarantine, quarantine_path(source), day)
    common.unpersist()
    n_silver = read_silver(spark, source, day, day).count()
    return {
        "n_bronze": n_bronze,
        "n_silver": n_silver,
        "n_quarantine": n_bronze - n_valid,
        "n_duplicates": n_valid - n_silver,
    }


def hourly_doc(r: Row) -> dict[str, Any]:
    return {
        "_id": serving.hourly_id(r["customer_id"], r["hour"]),
        "customer_id": r["customer_id"],
        "hour": r["hour"],
        "nb_tx": int(r["nb_tx"]),
        "sum_amount": float(r["sum_amount"]),
    }


def terminal_doc(r: Row) -> dict[str, Any]:
    day = datetime(r["day"].year, r["day"].month, r["day"].day)
    return {
        "_id": serving.terminal_id_key(r["terminal_id"], day),
        "terminal_id": r["terminal_id"],
        "day": day,
        **{c: float(r[c]) for c in TERMINAL_FEATURES},
    }


def labels(spark: SparkSession) -> DataFrame:
    return label_table(read_bronze(spark, TOPIC_LABELS))


def terminal_for(spark: SparkSession, target: int, lab: DataFrame) -> DataFrame:
    end = target - TERMINAL_DELAY_DAYS
    silver_a = read_silver(spark, "A", end - max(WINDOWS) + 1, end)
    return terminal_features(silver_a, lab, target)


def day_features(spark: SparkSession, source: str, day: int, lab: DataFrame) -> DataFrame:
    """Bước 4: đặc trưng của các giao dịch ngày `day`, tính từ silver."""
    history = read_silver(spark, source, day - max(WINDOWS), day)
    tx = history.where(F.col("day") == F.lit(sim_day(day))).drop("day")
    prior = hourly_aggregates(history.where(F.col("day") < F.lit(sim_day(day))))
    terminal = terminal_for(spark, day, lab) if source == "A" else None
    return build_features(tx, prior, terminal).select(*FEATURE_COLUMNS[source])


def speed_features(spark: SparkSession, source: str, day: int) -> DataFrame:
    """Đặc trưng Speed Layer đã lưu trong `scored_transactions` cho ngày `day`."""
    names = COMPUTED_FEATURES[source]
    schema = StructType(
        [
            StructField("tx_id", StringType()),
            *[StructField(c, IntegerType() if c in TIME_FEATURES else DoubleType()) for c in names],
        ]
    )
    hours = [day_start(day) + timedelta(hours=h) for h in range(25)]
    slices = [
        {"source": source, "event_time": {"$gte": lo, "$lt": hi}}
        for lo, hi in zip(hours[:-1], hours[1:], strict=True)
    ]
    return serving.read_dataframe(spark, serving.SCORED, slices, schema)


def mismatch_rate(batch: DataFrame, speed: DataFrame, source: str) -> tuple[float | None, int]:
    """Bước 5: tỷ lệ giao dịch có ít nhất một đặc trưng Speed khác Batch."""
    names = COMPUTED_FEATURES[source]
    s = speed.select("tx_id", *[F.col(c).alias(f"s_{c}") for c in names])
    joined = batch.join(s, "tx_id")
    differs = F.lit(False)
    for c in names:
        b, v = F.col(c).cast("double"), F.col(f"s_{c}").cast("double")
        differs = differs | (F.abs(b - v) > F.lit(TOLERANCE) * F.greatest(F.lit(1.0), F.abs(b)))
    row = joined.agg(F.count("*"), F.sum(differs.cast("int"))).first()
    n = 0 if row is None else int(row[0])
    if row is None or n == 0:
        return None, 0
    return float(row[1]) / n, n


def stat_rows(silver: DataFrame, source: str) -> DataFrame:
    """(chiều, giá trị) → số giao dịch, tổng tiền, số gian lận (cột `fraud` của `silver`)."""
    groups = [("all", F.lit("all"))] + [(d, F.col(d)) for d in STAT_DIMENSIONS[source]]
    parts = [
        silver.groupBy(F.lit(name).alias("dim"), col.alias("value")).agg(
            F.count("*").alias("n_tx"),
            F.sum("amount").alias("sum_amount"),
            F.sum("fraud").alias("n_fraud"),
        )
        for name, col in groups
    ]
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


def write_stats(spark: SparkSession, source: str, day: int, lab: DataFrame) -> None:
    """Bước 6: thống kê ngày `day`; bổ sung số gian lận của ngày `day - 7` (nhãn đã đủ)."""
    stats = serving.db()[serving.DAILY_STATS]
    today = read_silver(spark, source, day, day).withColumn("fraud", F.lit(0))
    for r in stat_rows(today, source).collect():
        stats.update_one(
            {"_id": f"{sim_day(day)}|{source}|{r['dim']}|{r['value']}"},
            {
                "$set": {
                    "day": day_start(day),
                    "source": source,
                    "dim": r["dim"],
                    "value": r["value"],
                    "n_tx": int(r["n_tx"]),
                    "sum_amount": float(r["sum_amount"]),
                }
            },
            upsert=True,
        )
    past = day - LABEL_DELAY_DAYS
    if past < 0:
        return
    known = lab.where(F.col("feedback_day") <= F.lit(sim_day(day))).select(
        "tx_id", F.lit(1).alias("fraud")
    )
    old = read_silver(spark, source, past, past).join(known, "tx_id", "left").fillna(0, ["fraud"])
    for r in stat_rows(old, source).collect():
        stats.update_one(
            {"_id": f"{sim_day(past)}|{source}|{r['dim']}|{r['value']}"},
            {"$set": {"n_fraud": int(r["n_fraud"])}},
            upsert=True,
        )


def count_late(spark: SparkSession, source: str, day: int) -> None:
    """Số bản ghi của ngày `day` vào bronze sau khi Tác vụ 1 của ngày đó đã đếm (`n_late`)."""
    metrics = serving.db()[serving.DAILY_METRICS]
    doc = metrics.find_one({"_id": f"{sim_day(day)}|{source}"})
    if doc is None:
        return
    bronze = read_bronze(spark, TX_TOPIC[source]).where(F.col("day") == F.lit(sim_day(day)))
    metrics.update_one({"_id": doc["_id"]}, {"$set": {"n_late": bronze.count() - doc["n_bronze"]}})


def cleanup(day: int) -> None:
    """Bước 7: cập nhật T_batch rồi dọn dữ liệu cũ theo thứ tự ở mục 3.4."""
    d = serving.db()
    serving.set_t_batch(day)
    serving.drop_hourly_before(serving.HOURLY_SPEED, day_start(day))
    serving.drop_hourly_before(serving.HOURLY_BATCH, day_start(day - max(WINDOWS) + 1))
    d[serving.TERMINAL].delete_many({"day": {"$lt": day_end(day)}})


def run_day(spark: SparkSession, day: int) -> None:
    started = time.time()
    laps = serving.Laps()
    serving.ensure_indexes()
    lab = labels(spark).cache()
    # Bước 1: đặc trưng terminal cho ngày D + 2 (cửa sổ trước ngày 0 thì không có giao dịch nào)
    target = day + FEATURES_AHEAD_DAYS
    if target >= TERMINAL_DELAY_DAYS:
        serving.write_dataframe(terminal_for(spark, target, lab), serving.TERMINAL, terminal_doc)
    laps("terminal")

    counts = {s: normalize_day(spark, s, day) for s in SOURCES}
    laps("normalize")

    # Bước 3: tổng hợp khách hàng theo giờ của ngày D vào collection của ngày D
    hourly_coll = serving.ensure_hourly(serving.HOURLY_BATCH, day_start(day))
    for s in SOURCES:
        hourly = hourly_aggregates(read_silver(spark, s, day, day))
        serving.write_dataframe(hourly, hourly_coll, hourly_doc)
    laps("hourly")

    for s in SOURCES:
        # Bước 4: đặc trưng của ngày D
        write_day(day_features(spark, s, day, lab), features_path(s), day)
        gold = spark.read.parquet(features_path(s)).where(silver_days(day, day))
        laps("features")
        # Bước 5: so với Speed Layer
        rate, n_compared = mismatch_rate(gold, speed_features(spark, s, day), s)
        laps("mismatch")
        # Bước 6: thống kê
        write_stats(spark, s, day, lab)
        laps("stats")
        serving.upsert_many(
            serving.db()[serving.DAILY_METRICS],
            [
                {
                    "_id": f"{sim_day(day)}|{s}",
                    "day": day_start(day),
                    "source": s,
                    **counts[s],
                    "feature_mismatch_rate": rate,
                    "n_compared": n_compared,
                    "batch_seconds": time.time() - started,
                }
            ],
        )
        if day > 0:
            count_late(spark, s, day - 1)
        laps("late")
    lab.unpersist()
    cleanup(day)
    laps("cleanup")
    ids = [f"{sim_day(day)}|{s}" for s in SOURCES]
    serving.db()[serving.DAILY_METRICS].update_many(
        {"_id": {"$in": ids}}, {"$set": {"steps": laps.steps}}
    )
    print(f"Ngày {sim_day(day)} xong sau {time.time() - started:.1f} s: {counts}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--day", type=int, required=True)
    args = parser.parse_args()
    run_day(spark_session(f"daily-{args.day}"), args.day)
