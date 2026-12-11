"""Ứng dụng streaming: 3 truy vấn ghi bronze và truy vấn Speed Layer trong cùng một driver.

spark-submit stream.py
"""

from fraud_lambda import serving
from fraud_lambda.config import spark_session
from fraud_lambda.jobs.bronze import start_bronze
from fraud_lambda.jobs.speed import start_speed

if __name__ == "__main__":
    spark = spark_session("stream")
    serving.ensure_indexes()
    start_bronze(spark)
    start_speed(spark)
    spark.streams.awaitAnyTermination()
