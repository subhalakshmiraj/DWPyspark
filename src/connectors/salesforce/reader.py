"""Salesforce → Spark DataFrame via Bulk API 2.0 query."""

from __future__ import annotations

import csv
import io
from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from src.common.logging_utils import get_logger
from src.connectors.salesforce.auth import authenticate
from src.connectors.salesforce.bulk2 import BulkApi2Client

logger = get_logger(__name__)


def read_salesforce(
    spark: SparkSession,
    conn: Dict[str, Any],
    *,
    soql: Optional[str] = None,
    sobject: Optional[str] = None,
    fields: Optional[List[str]] = None,
    where: Optional[str] = None,
    operation: str = "query",
    poll_interval_seconds: float = 5.0,
    poll_timeout_seconds: float = 3600.0,
) -> DataFrame:
    """
    Read Salesforce data into a Spark DataFrame using Bulk API 2.0 query.

    Provide either:
      - soql: full SOQL string, or
      - sobject + fields (+ optional where)
    """
    if soql:
        query = soql.strip().rstrip(";")
    else:
        if not sobject or not fields:
            raise ValueError("Provide soql, or sobject + fields")
        field_list = ", ".join(fields)
        query = f"SELECT {field_list} FROM {sobject}"
        if where:
            query = f"{query} WHERE {where}"

    session = authenticate(conn)
    client = BulkApi2Client(
        session,
        poll_interval_seconds=poll_interval_seconds,
        poll_timeout_seconds=poll_timeout_seconds,
    )
    logger.info("Salesforce Bulk 2.0 query: %s", query[:200])
    csv_text = client.query_all_csv(query, operation=operation)
    return _csv_to_dataframe(spark, csv_text)


def _csv_to_dataframe(spark: SparkSession, csv_text: str) -> DataFrame:
    if not csv_text.strip():
        return spark.createDataFrame([], T.StructType([]))

    reader = csv.DictReader(io.StringIO(csv_text))
    fieldnames = reader.fieldnames or []
    rows = [dict(row) for row in reader]
    # All strings initially — cast in job transforms as needed (Informatica often does the same)
    schema = T.StructType([T.StructField(name, T.StringType(), True) for name in fieldnames])
    if not rows:
        return spark.createDataFrame([], schema)
    return spark.createDataFrame(rows, schema=schema)
