"""Shared Spark helpers: deterministic local session + single-file CSV writer."""
from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession


def get_spark(app_name: str = "legacy-migration") -> SparkSession:
    """Local, reproducible session. On a cluster, spark-submit config takes precedence."""
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def write_single_csv(df: DataFrame, path: str | Path) -> Path:
    """Write a (small) result DataFrame as ONE CSV file with a header row."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(prefix="spark_csv_"))
    try:
        (df.coalesce(1).write.mode("overwrite")
           .option("header", True).option("emptyValue", "").option("nullValue", "")
           .csv(str(tmp / "out")))
        part = next((tmp / "out").glob("part-*.csv"))
        shutil.move(str(part), str(path))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return path
