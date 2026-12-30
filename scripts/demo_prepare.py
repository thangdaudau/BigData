"""Chạy trước Batch Layer cho các ngày 0..D-1 của demo, trong một phiên Spark: nạp sẵn bronze,
xử lý từng ngày, huấn luyện ở ngày D - 1. Bị ngắt thì chạy lại, làm tiếp từ `T_batch`.

spark-submit demo_prepare.py --day D
"""

import argparse
import time

from fraud_lambda import serving
from fraud_lambda.config import SOURCES, spark_session
from fraud_lambda.jobs.daily import run_day
from fraud_lambda.jobs.preload import preload
from fraud_lambda.jobs.train import run_train

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--day", type=int, required=True)
    args = parser.parse_args()
    days: int = args.day
    spark = spark_session("demo-prepare")
    started = time.time()
    # preload đặt mốc của hai topic ở bước cuối cùng
    if not serving.read_watermarks():
        preload(spark, days, "file:///data/demo")
        print(f"Nạp sẵn xong sau {time.time() - started:.0f} s")
    for day in range(serving.get_t_batch() + 1, days):
        run_day(spark, day)
    if any(serving.get_meta(f"model:{s}") is None for s in SOURCES):
        run_train(spark, days - 1)
    print(f"Chuẩn bị xong sau {time.time() - started:.0f} s")
