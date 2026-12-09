"""Read the raw REES46 CSVs exactly as landed (P3-T1): explicit all-string schema, no inference."""

from __future__ import annotations

from adaptive_recommender.common.lake_rules import COLUMNS, MONTH_FILES


def raw_schema():
    from pyspark.sql.types import StringType, StructField, StructType

    return StructType([StructField(c, StringType(), True) for c in COLUMNS])


def read_raw_csv(spark, path: str):
    """``inferSchema`` is off: every column is a string exactly as in the file."""
    return spark.read.csv(path, header=True, schema=raw_schema(), mode="PERMISSIVE", inferSchema=False)


def raw_path(input_root: str, month: str) -> str:
    return f"{input_root.rstrip('/')}/{MONTH_FILES[month]}"
