"""One SparkSession per test process, with Iceberg and a local ``file://`` warehouse (D-02).

Spark resolves ``spark.jars.packages`` only when the JVM starts, so every Spark test
module must share this session (a module that builds its own session first would start
the JVM without the Iceberg jar). The session is stopped at interpreter exit, not per
test class.
"""

from __future__ import annotations

import atexit
import importlib.util
import shutil
import tempfile
from pathlib import Path

HAS_SPARK = importlib.util.find_spec("pyspark") is not None
_STATE: dict = {}


def lake_spark():
    """Return the shared test SparkSession (catalog ``lake`` on a temporary warehouse)."""
    if "spark" in _STATE:
        return _STATE["spark"]
    from adaptive_recommender.batch.lake import build_lake_spark
    from adaptive_recommender.common.config import Settings

    tmp = Path(tempfile.mkdtemp(prefix="lake-test-"))
    settings = Settings(spark_master="local[2]", spark_driver_memory="1g", spark_shuffle_partitions=2,
                        lake_warehouse=(tmp / "warehouse").as_uri())
    spark = build_lake_spark("unit-tests", settings)
    spark.sparkContext.setLogLevel("ERROR")
    _STATE.update(spark=spark, tmp=tmp)

    def _cleanup() -> None:
        spark.stop()
        shutil.rmtree(tmp, ignore_errors=True)

    atexit.register(_cleanup)
    return spark


def warehouse_tmp() -> Path:
    lake_spark()
    return _STATE["tmp"]
