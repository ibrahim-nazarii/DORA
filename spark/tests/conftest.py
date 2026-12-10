"""Fixtures pytest : SparkSession locale partagée (local[2], UTC, 2 partitions de shuffle)."""
import os
import sys
import time
from pathlib import Path

import pytest

SPARK_DIR = Path(__file__).resolve().parents[1]
for folder in (SPARK_DIR / "src", SPARK_DIR / "jobs"):
    if str(folder) not in sys.path:
        sys.path.insert(0, str(folder))

# Python et la JVM en UTC : les timestamps collectés sont comparables à des datetime naïfs UTC.
os.environ["TZ"] = "UTC"
time.tzset()

from pyspark.sql import SparkSession  # noqa: E402

from dora_pipeline.config import spark_conf  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("dora-pipeline-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
    )
    for key, value in spark_conf(shuffle_partitions=2).items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
