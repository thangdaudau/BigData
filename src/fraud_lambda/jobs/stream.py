"""Ứng dụng streaming: 3 truy vấn ghi bronze và truy vấn Speed Layer trong cùng một driver.

spark-submit stream.py
"""

import os
import sys
import traceback

from fraud_lambda import serving
from fraud_lambda.config import spark_session
from fraud_lambda.jobs.bronze import start_bronze
from fraud_lambda.jobs.speed import start_speed

if __name__ == "__main__":
    spark = spark_session("stream")
    serving.ensure_indexes()
    start_bronze(spark)
    start_speed(spark)
    try:
        spark.streams.awaitAnyTermination()
    except BaseException:
        traceback.print_exc()
    # Một truy vấn dừng thì driver thoát ngay để Spark Operator dựng lại, không chờ các luồng còn
    # lại: luồng xử lý micro-batch của truy vấn speed có thể đang chờ một job không bao giờ xong
    sys.stderr.flush()
    os._exit(1)
