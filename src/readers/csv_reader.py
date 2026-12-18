"""CSV file reader with explicit schema enforcement.

Uses safe defaults that prevent silent data loss:
- ``inferSchema=false``: always require an explicit schema.
- ``enforceSchema=false``: let Spark validate columns against the schema.
- ``mode=FAILFAST``: abort on malformed records rather than silently dropping them.
"""

import logging
from pathlib import Path
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

logger = logging.getLogger(__name__)

_DEFAULT_OPTIONS: dict[str, str] = {
    "header": "true",
    "sep": ",",
    "encoding": "utf-8",
    "quote": '"',
    "escape": '"',
    "multiline": "true",
    "pathGlobFilter": "*.[Cc][Ss][Vv]*",
    "recursiveFileLookup": "true",
    "mode": "FAILFAST",
    "inferSchema": "false",
    "enforceSchema": "false",
}


def read_csv(
    spark: SparkSession,
    path: str | Path,
    schema: StructType,
    options: Optional[dict[str, str]] = None,
) -> DataFrame:
    """Read CSV files into a DataFrame with an explicit schema.

    Parameters
    ----------
    spark : SparkSession
        Active Spark session.
    path : str | Path
        Path to a CSV file or directory. Directories are read recursively.
    schema : StructType
        Schema to enforce on the CSV data. Always required — never rely on
        schema inference in production.
    options : dict[str, str], optional
        CSV reader options that override the project defaults.

    Returns
    -------
    DataFrame
        DataFrame loaded from the CSV source with the provided schema.

    Raises
    ------
    AnalysisException
        If the path does not exist or the data does not match the schema
        (when ``mode=FAILFAST``).

    Examples
    --------
    >>> from pyspark.sql.types import IntegerType, StringType, StructField, StructType
    >>> schema = StructType([StructField("id", IntegerType()), StructField("name", StringType())])
    >>> df = read_csv(spark, "/mnt/raw/employees", schema)
    """
    merged_options = {**_DEFAULT_OPTIONS, **(options or {})}
    logger.info("Reading CSV from %s", path)
    return spark.read.schema(schema).options(**merged_options).csv(str(path))
