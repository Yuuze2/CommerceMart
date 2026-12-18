"""Deterministic source preparation shared by bronze ingestion jobs."""

from functools import reduce
from operator import or_

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.transformations.example import normalize_column_names

_TECHNICAL_COLUMNS = {"_ingested_at", "_run_id", "_record_hash"}


def _validate_columns(df: DataFrame, columns: list[str], label: str) -> None:
    """Validate an ordered, nonempty set of existing column names."""
    if not columns or len(columns) != len(set(columns)):
        raise ValueError(f"{label} must contain nonempty, unique column names")
    missing = set(columns) - set(df.columns)
    if missing:
        raise ValueError(f"{label} columns are missing: {', '.join(sorted(missing))}")


def prepare_bronze(df: DataFrame, *, keys: list[str], sequence_by: list[str]) -> DataFrame:
    """Normalize source records and choose one deterministic latest row per key.

    Parameters
    ----------
    df : DataFrame
        Raw source records, including any ingestion lineage columns.
    keys : list[str]
        Nonempty, unique business key columns after name normalization.
    sequence_by : list[str]
        Nonempty, unique ordering columns after name normalization, in descending
        precedence. Pipelines typically supply source and ingestion timestamps.

    Returns
    -------
    DataFrame
        Latest records with lineage retained and a SHA256 ``_record_hash`` over
        alphabetically ordered business columns. The hash breaks ordering ties.

    Raises
    ------
    ValueError
        If headers conflict, required columns are absent, or a key/order value is
        null. Null validation evaluates at most one invalid row.
    """
    normalized = normalize_column_names(df)
    _validate_columns(normalized, keys, "keys")
    _validate_columns(normalized, sequence_by, "sequence_by")
    required_columns = dict.fromkeys([*keys, *sequence_by])
    null_predicate = reduce(or_, (F.col(column).isNull() for column in required_columns))
    if normalized.filter(null_predicate).limit(1).count():
        raise ValueError("Business keys and sequence_by columns must not contain null values")

    business_columns = sorted(set(normalized.columns) - _TECHNICAL_COLUMNS)
    record_json = F.to_json(
        F.struct(*[F.col(column) for column in business_columns]),
        {
            "ignoreNullFields": "false",
            "timeZone": "UTC",
            "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
            "timestampNTZFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
        },
    )
    hashed = normalized.withColumn("_record_hash", F.sha2(record_json, 256))
    ordering = [F.col(column).desc() for column in [*sequence_by, "_record_hash"]]
    latest = Window.partitionBy(*keys).orderBy(*ordering)
    return (
        hashed.withColumn("_bronze_row_number", F.row_number().over(latest))
        .filter(F.col("_bronze_row_number") == 1)
        .drop("_bronze_row_number")
    )
