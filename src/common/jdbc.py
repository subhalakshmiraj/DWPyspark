"""JDBC read/write helpers for SQL Server and Azure SQL MI."""

from __future__ import annotations

from typing import Any, Dict, Optional
from urllib.parse import quote_plus

from pyspark.sql import DataFrame, SparkSession

from src.common.logging_utils import get_logger

logger = get_logger(__name__)

DEFAULT_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"


def build_jdbc_url(conn: Dict[str, Any]) -> str:
    """
    Build a SQL Server / Azure SQL MI JDBC URL.

    Expected conn keys:
      host, port, database
      optional: encrypt, trust_server_certificate, login_timeout, extra_params (dict)
    """
    host = conn["host"]
    port = int(conn.get("port", 1433))
    database = conn["database"]
    encrypt = str(conn.get("encrypt", "true")).lower()
    trust = str(conn.get("trust_server_certificate", "false")).lower()
    login_timeout = int(conn.get("login_timeout", 30))

    url = (
        f"jdbc:sqlserver://{host}:{port};"
        f"databaseName={database};"
        f"encrypt={encrypt};"
        f"trustServerCertificate={trust};"
        f"loginTimeout={login_timeout}"
    )

    extra = conn.get("extra_params") or {}
    for key, value in extra.items():
        url += f";{key}={value}"
    return url


def jdbc_properties(conn: Dict[str, Any]) -> Dict[str, str]:
    user = conn.get("user") or conn.get("username")
    password = conn.get("password")
    if not user or password is None:
        raise ValueError("JDBC connection requires 'user' and 'password'")

    props: Dict[str, str] = {
        "user": str(user),
        "password": str(password),
        "driver": conn.get("driver", DEFAULT_DRIVER),
    }
    # Optional fetch/batch hints
    if conn.get("fetchsize"):
        props["fetchsize"] = str(conn["fetchsize"])
    if conn.get("batchsize"):
        props["batchsize"] = str(conn["batchsize"])
    return props


def read_jdbc(
    spark: SparkSession,
    conn: Dict[str, Any],
    *,
    table: Optional[str] = None,
    query: Optional[str] = None,
    partition_column: Optional[str] = None,
    lower_bound: Optional[Any] = None,
    upper_bound: Optional[Any] = None,
    num_partitions: Optional[int] = None,
) -> DataFrame:
    """
    Read from SQL Server / Azure SQL MI via JDBC.

    Provide either `table` (schema.table) or `query` (without wrapping parentheses).
    Optional parallel read via partition_column + bounds + num_partitions.
    """
    if bool(table) == bool(query):
        raise ValueError("Provide exactly one of 'table' or 'query'")

    url = build_jdbc_url(conn)
    props = jdbc_properties(conn)
    dbtable = f"({query}) AS src" if query else table

    reader = spark.read.format("jdbc").option("url", url).option("dbtable", dbtable)
    for k, v in props.items():
        reader = reader.option(k, v)

    if partition_column and num_partitions:
        reader = (
            reader.option("partitionColumn", partition_column)
            .option("lowerBound", str(lower_bound))
            .option("upperBound", str(upper_bound))
            .option("numPartitions", str(num_partitions))
        )

    logger.info("JDBC read from %s / %s", conn.get("host"), dbtable[:120])
    return reader.load()


def write_jdbc(
    df: DataFrame,
    conn: Dict[str, Any],
    table: str,
    *,
    mode: str = "append",
    truncate: bool = False,
    batchsize: Optional[int] = None,
    isolation_level: Optional[str] = None,
    create_table_column_types: Optional[str] = None,
) -> None:
    """
    Write a DataFrame to SQL Server / Azure SQL MI via JDBC.

    mode: overwrite | append | ignore | error
    truncate: when overwrite, truncate instead of drop+create (safer for MI)
    """
    url = build_jdbc_url(conn)
    props = jdbc_properties(conn)
    if batchsize:
        props["batchsize"] = str(batchsize)
    elif "batchsize" not in props:
        props["batchsize"] = "10000"

    writer = (
        df.write.format("jdbc")
        .option("url", url)
        .option("dbtable", table)
        .mode(mode)
    )
    for k, v in props.items():
        writer = writer.option(k, v)

    if mode == "overwrite" and truncate:
        writer = writer.option("truncate", "true")
    if isolation_level:
        writer = writer.option("isolationLevel", isolation_level)
    if create_table_column_types:
        writer = writer.option("createTableColumnTypes", create_table_column_types)

    logger.info(
        "JDBC write mode=%s truncate=%s -> %s / %s (rows≈%s)",
        mode,
        truncate,
        conn.get("host"),
        table,
        df.count(),
    )
    writer.save()


def sanitize_jdbc_url_for_log(url: str) -> str:
    """Redact password-like query fragments if present."""
    return quote_plus(url.split("password=", 1)[0]) if "password=" in url.lower() else url
