from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from fraud_lambda.config import use_utc


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    use_utc()
    session = (
        SparkSession.builder.master("local[2]")
        .appName("tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    yield session
    session.stop()
