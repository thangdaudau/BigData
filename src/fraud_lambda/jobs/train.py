"""Tác vụ 2: huấn luyện lại mô hình của từng nguồn khi ngày D đóng (mục 3.2).

spark-submit train.py --day D (chỉ số ngày tính từ 0).
"""

from __future__ import annotations

import argparse
import time
from typing import Any, NamedTuple

from pyspark.ml import Pipeline
from pyspark.ml.base import Estimator, Transformer
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from fraud_lambda import serving
from fraud_lambda.config import (
    LABEL_DELAY_DAYS,
    SOURCES,
    TEST_DAYS,
    TOP_K,
    TRAIN_GAP_DAYS,
    TRAIN_WINDOW_DAYS,
    features_path,
    models_path,
    sim_day,
    spark_session,
)
from fraud_lambda.features import silver_days
from fraud_lambda.jobs.daily import labels
from fraud_lambda.schema import B_CATEGORICAL, LABEL, MODEL_INPUTS

NUM_TREES = 50
MAX_DEPTH = 10
SEED = 0


class Split(NamedTuple):
    """Khoảng chỉ số ngày (gồm cả hai đầu) của tập huấn luyện và tập kiểm tra."""

    train_first: int
    train_last: int
    test_first: int
    test_last: int


def split_days(day: int) -> Split:
    """Kiểm tra: TEST_DAYS ngày gần nhất có đủ nhãn; bỏ trống TRAIN_GAP_DAYS ngày trước đó;
    huấn luyện: tối đa TRAIN_WINDOW_DAYS ngày ngay trước khoảng trống."""
    test_last = day - LABEL_DELAY_DAYS
    test_first = test_last - TEST_DAYS + 1
    train_last = test_first - TRAIN_GAP_DAYS - 1
    train_first = max(0, train_last - TRAIN_WINDOW_DAYS + 1)
    return Split(train_first, train_last, test_first, test_last)


def labelled(spark: SparkSession, source: str, day: int, first: int, last: int) -> DataFrame:
    """Đặc trưng các ngày [first, last] ghép nhãn đã có tính đến ngày `day`."""
    known = (
        labels(spark)
        .where(F.col("feedback_day") <= F.lit(sim_day(day)))
        .select("tx_id", F.lit(1).alias(LABEL))
    )
    feats = spark.read.parquet(features_path(source)).where(silver_days(first, last))
    return feats.join(known, "tx_id", "left").fillna(0, [LABEL])


def pipeline(source: str) -> Pipeline:
    inputs = MODEL_INPUTS[source]
    stages: list[Estimator[Any] | Transformer] = []
    if source == "B":
        stages.append(
            StringIndexer(
                inputCols=B_CATEGORICAL,
                outputCols=[f"{c}_idx" for c in B_CATEGORICAL],
                handleInvalid="keep",
            )
        )
        inputs = [f"{c}_idx" if c in B_CATEGORICAL else c for c in inputs]
    stages.append(VectorAssembler(inputCols=inputs, outputCol="features"))
    stages.append(
        RandomForestClassifier(
            labelCol=LABEL, numTrees=NUM_TREES, maxDepth=MAX_DEPTH, maxBins=64, seed=SEED
        )
    )
    return Pipeline(stages=stages)


def card_precision_at_k(scored: DataFrame, k: int) -> float:
    """CP@k trung bình qua các ngày: mỗi thẻ lấy điểm cao nhất trong ngày, lấy k thẻ đầu,
    đếm số thẻ có ít nhất một giao dịch gian lận rồi chia cho k.

    `scored` cần các cột day, customer_id, risk_score, TX_FRAUD."""
    cards = scored.groupBy("day", "customer_id").agg(
        F.max("risk_score").alias("score"), F.max(LABEL).alias("fraud")
    )
    rank = F.row_number().over(
        Window.partitionBy("day").orderBy(F.desc("score"), F.asc("customer_id"))
    )
    per_day = (
        cards.withColumn("rank", rank)
        .where(F.col("rank") <= k)
        .groupBy("day")
        .agg((F.sum("fraud") / k).alias("cp"))
    )
    row = per_day.agg(F.avg("cp")).first()
    return 0.0 if row is None or row[0] is None else float(row[0])


def train_source(spark: SparkSession, source: str, day: int) -> None:
    started = time.time()
    s = split_days(day)
    train = labelled(spark, source, day, s.train_first, s.train_last).cache()
    n_train = train.count()
    if n_train == 0:
        print(f"Nguồn {source}: chưa có dữ liệu huấn luyện")
        return
    model = pipeline(source).fit(train)
    test = labelled(spark, source, day, s.test_first, s.test_last)
    scored = model.transform(test).withColumn(
        "risk_score", vector_to_array(F.col("probability"))[1]
    )
    scored = scored.select("day", "customer_id", "risk_score", "probability", LABEL).cache()
    n_test = scored.count()
    evaluator = BinaryClassificationEvaluator(
        labelCol=LABEL, rawPredictionCol="probability", metricName="areaUnderPR"
    )
    pr_auc = evaluator.evaluate(scored) if n_test else None
    cp_k = card_precision_at_k(scored, TOP_K) if n_test else None

    version = f"day{day:03d}"
    path = f"{models_path(source)}/{version}"
    model.write().overwrite().save(path)
    n_train_fraud = train.where(F.col(LABEL) == 1).count()
    serving.set_meta(
        f"eval:{source}:{version}",
        {
            "source": source,
            "version": version,
            "day": day,
            "split": s._asdict(),
            "n_train": n_train,
            "n_train_fraud": n_train_fraud,
            "n_test": n_test,
            "pr_auc": pr_auc,
            f"cp_at_{TOP_K}": cp_k,
            "train_seconds": time.time() - started,
        },
    )
    serving.set_meta(f"model:{source}", {"version": version, "path": path, "day": day})
    train.unpersist()
    scored.unpersist()
    print(f"Nguồn {source}, {version}: PR-AUC {pr_auc}, CP@{TOP_K} {cp_k}, {n_train} dòng")


def run_train(spark: SparkSession, day: int) -> None:
    for source in SOURCES:
        train_source(spark, source, day)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--day", type=int, required=True)
    args = parser.parse_args()
    run_train(spark_session(f"train-{args.day}"), args.day)
