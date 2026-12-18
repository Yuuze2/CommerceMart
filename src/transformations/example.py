"""Example DataFrame transformations demonstrating PySpark patterns.

Rules enforced here:
- Use DataFrame / Column API only — no RDDs, no UDFs.
- Accept and return ``DataFrame``; keep functions pure and side-effect-free.
- Name functions after the business intent, not the Spark operation.
"""

import logging
import re
from collections import Counter

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


def filter_active_records(df: DataFrame, status_col: str = "status") -> DataFrame:
    """Return only rows where *status_col* equals ``'active'``.

    Parameters
    ----------
    df : DataFrame
        Input DataFrame containing a status column.
    status_col : str
        Name of the column holding the record status.

    Returns
    -------
    DataFrame
        Filtered DataFrame with only active records.
    """
    logger.debug("Filtering active records on column '%s'", status_col)
    return df.filter(F.col(status_col) == "active")


def add_ingestion_timestamp(df: DataFrame, col_name: str = "ingested_at") -> DataFrame:
    """Append a UTC ingestion timestamp column for lineage tracking.

    Parameters
    ----------
    df : DataFrame
        Input DataFrame.
    col_name : str
        Name of the new timestamp column.

    Returns
    -------
    DataFrame
        DataFrame with *col_name* added as a ``TimestampType`` column.
    """
    return df.withColumn(col_name, F.current_timestamp())


def normalize_column_name(name: str) -> str:
    """Convert one source header to snake_case, retaining lineage column names.

    Parameters
    ----------
    name : str
        Original source header.

    Returns
    -------
    str
        Lowercase header with punctuation and word boundaries normalized.

    Raises
    ------
    ValueError
        If the header has no letters or digits after normalization.
    """
    stripped = name.strip()
    if stripped.lower() in {"_ingested_at", "_run_id", "_record_hash"}:
        return stripped.lower()
    words = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", stripped)
    words = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", words)
    normalized = re.sub(r"[^a-z0-9]+", "_", words.lower()).strip("_")
    if not normalized:
        raise ValueError("Column normalization produced an empty name")
    return normalized


def normalize_column_names(df: DataFrame) -> DataFrame:
    """Rename columns to lowercase snake_case and reject conflicting headers.

    Avoids column-name issues across Parquet, Delta, and SQL.

    Parameters
    ----------
    df : DataFrame
        Input DataFrame with arbitrary column names.

    Returns
    -------
    DataFrame
        DataFrame with normalised column names.

    Raises
    ------
    ValueError
        If a header normalizes to an empty name or multiple headers normalize to
        the same name.
    """
    normalized = [normalize_column_name(column) for column in df.columns]
    duplicates = sorted(name for name, count in Counter(normalized).items() if count > 1)
    if duplicates:
        raise ValueError(f"Column normalization collision: {', '.join(duplicates)}")
    logger.debug("Normalising column names: %s", list(zip(df.columns, normalized, strict=True)))
    return df.toDF(*normalized) if normalized != df.columns else df
