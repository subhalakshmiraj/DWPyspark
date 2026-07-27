"""Spark DataFrame → Salesforce via Bulk API 2.0 (Informatica-style writer)."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional

from pyspark import Broadcast
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.logging_utils import get_logger
from src.connectors.salesforce.auth import SalesforceSession, authenticate
from src.connectors.salesforce.bulk2 import BulkApi2Client
from src.connectors.salesforce.csv_util import rows_to_csv

logger = get_logger(__name__)

# Stay under Salesforce ~150MB/job soft limit with margin
DEFAULT_MAX_BYTES_PER_JOB = 100 * 1024 * 1024
DEFAULT_MAX_ROWS_PER_JOB = 100_000


def _apply_field_map_df(df: DataFrame, field_map: Optional[Dict[str, str]]) -> DataFrame:
    if not field_map:
        return df
    missing = [src for src in field_map if src not in df.columns]
    if missing:
        raise ValueError(f"field_map source columns not in DataFrame: {missing}")
    return df.select([F.col(src).alias(tgt) for src, tgt in field_map.items()])


def _session_to_dict(session: SalesforceSession) -> Dict[str, str]:
    return {
        "access_token": session.access_token,
        "instance_url": session.instance_url,
        "api_version": session.api_version,
    }


def _session_from_dict(data: Dict[str, str]) -> SalesforceSession:
    return SalesforceSession(
        access_token=data["access_token"],
        instance_url=data["instance_url"],
        api_version=data.get("api_version", "59.0"),
    )


def _iter_row_dicts(df: DataFrame) -> Iterator[Dict[str, Any]]:
    """Stream rows to the driver without a full collect()."""
    for row in df.toLocalIterator():
        yield row.asDict(recursive=True)


def _chunk_rows(
    rows: Iterator[Dict[str, Any]],
    columns: List[str],
    *,
    max_rows: int,
    max_bytes: int,
) -> Iterator[str]:
    """Yield CSV payloads (with header) sized for Bulk API 2.0 jobs."""
    batch: List[Dict[str, Any]] = []
    approx_bytes = 0
    header = rows_to_csv([], columns, include_header=True)
    header_size = len(header.encode("utf-8"))

    def flush() -> Optional[str]:
        nonlocal batch, approx_bytes
        if not batch:
            return None
        payload = rows_to_csv(batch, columns, include_header=True)
        batch = []
        approx_bytes = 0
        return payload

    for row in rows:
        line = rows_to_csv([row], columns, include_header=False)
        line_size = len(line.encode("utf-8"))
        if batch and (
            len(batch) >= max_rows or (header_size + approx_bytes + line_size) > max_bytes
        ):
            payload = flush()
            if payload:
                yield payload
        batch.append(row)
        approx_bytes += line_size

    payload = flush()
    if payload:
        yield payload


def _save_reject_file(path: Optional[str], content: str, job_id: str) -> Optional[str]:
    if not path or not content:
        return None
    out = Path(path)
    if out.is_dir() or str(path).endswith(("/", "\\")):
        out.mkdir(parents=True, exist_ok=True)
        out = out / f"sf_failed_{job_id}.csv"
    else:
        out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(content, encoding="utf-8")
    logger.info("Wrote Salesforce reject file: %s", out)
    return str(out)


def write_salesforce(
    df: DataFrame,
    conn: Dict[str, Any],
    *,
    sobject: str,
    operation: str = "upsert",
    external_id_field: Optional[str] = None,
    field_map: Optional[Dict[str, str]] = None,
    strategy: str = "driver_chunked",
    max_records_per_job: int = DEFAULT_MAX_ROWS_PER_JOB,
    max_bytes_per_job: int = DEFAULT_MAX_BYTES_PER_JOB,
    concurrency: int = 1,
    poll_interval_seconds: float = 5.0,
    poll_timeout_seconds: float = 3600.0,
    include_success_results: bool = False,
    reject_path: Optional[str] = None,
    fail_on_errors: bool = True,
) -> Dict[str, Any]:
    """
    Write a Spark DataFrame to Salesforce using Bulk API 2.0.

    This mirrors typical Informatica Salesforce connector behavior:
      - Bulk load (insert / update / upsert / delete / hardDelete)
      - External ID upsert
      - Job-level success / failure counts
      - Optional reject (failedResults) file

    Strategies:
      - driver_chunked (default): stream rows to driver, upload one or more Bulk 2.0 jobs.
        Best for Dev and controlled production loads; easiest to operate.
      - distributed: coalesce to `concurrency` partitions; each partition runs a Bulk 2.0 job
        on executors (broadcast auth). Use for larger volumes with care for SF concurrency limits.
    """
    if df.rdd.isEmpty():
        logger.warning("No rows to write to Salesforce object %s", sobject)
        return {
            "success": 0,
            "errors": 0,
            "total": 0,
            "jobs": [],
            "sobject": sobject,
            "operation": operation,
        }

    mapped_df = _apply_field_map_df(df, field_map)
    columns = list(mapped_df.columns)
    if not columns:
        raise ValueError("DataFrame has no columns to write to Salesforce")

    operation = operation.lower()
    strategy = (strategy or "driver_chunked").lower()

    session = authenticate(conn)
    client_kwargs = {
        "poll_interval_seconds": poll_interval_seconds,
        "poll_timeout_seconds": poll_timeout_seconds,
    }

    if strategy == "distributed":
        summary = _write_distributed(
            mapped_df,
            session=session,
            sobject=sobject,
            operation=operation,
            external_id_field=external_id_field,
            columns=columns,
            concurrency=max(1, int(concurrency)),
            max_records_per_job=max_records_per_job,
            max_bytes_per_job=max_bytes_per_job,
            include_success_results=include_success_results,
            client_kwargs=client_kwargs,
        )
    else:
        summary = _write_driver_chunked(
            mapped_df,
            session=session,
            sobject=sobject,
            operation=operation,
            external_id_field=external_id_field,
            columns=columns,
            max_records_per_job=max_records_per_job,
            max_bytes_per_job=max_bytes_per_job,
            include_success_results=include_success_results,
            reject_path=reject_path,
            client_kwargs=client_kwargs,
        )

    if fail_on_errors and summary.get("errors", 0) > 0:
        raise RuntimeError(f"Salesforce write had record errors: {summary}")

    logger.info("Salesforce Bulk 2.0 write summary: %s", summary)
    return summary


def _write_driver_chunked(
    df: DataFrame,
    *,
    session: SalesforceSession,
    sobject: str,
    operation: str,
    external_id_field: Optional[str],
    columns: List[str],
    max_records_per_job: int,
    max_bytes_per_job: int,
    include_success_results: bool,
    reject_path: Optional[str],
    client_kwargs: Dict[str, Any],
) -> Dict[str, Any]:
    client = BulkApi2Client(session, **client_kwargs)
    jobs: List[Dict[str, Any]] = []
    success = 0
    errors = 0
    reject_files: List[str] = []

    for csv_payload in _chunk_rows(
        _iter_row_dicts(df),
        columns,
        max_rows=max_records_per_job,
        max_bytes=max_bytes_per_job,
    ):
        result = client.ingest_csv(
            sobject=sobject,
            operation=operation,
            csv_payload=csv_payload,
            external_id_field=external_id_field,
            include_success_results=include_success_results,
            include_failed_results=True,
        )
        success += result.records_success
        errors += result.records_failed
        job_info = {
            "job_id": result.job_id,
            "state": result.state,
            "processed": result.records_processed,
            "failed": result.records_failed,
        }
        saved = _save_reject_file(reject_path, result.failed_results_csv, result.job_id or "unknown")
        if saved:
            job_info["reject_file"] = saved
            reject_files.append(saved)
        jobs.append(job_info)

    return {
        "success": success,
        "errors": errors,
        "total": success + errors,
        "jobs": jobs,
        "reject_files": reject_files,
        "sobject": sobject,
        "operation": operation,
        "strategy": "driver_chunked",
    }


def _write_distributed(
    df: DataFrame,
    *,
    session: SalesforceSession,
    sobject: str,
    operation: str,
    external_id_field: Optional[str],
    columns: List[str],
    concurrency: int,
    max_records_per_job: int,
    max_bytes_per_job: int,
    include_success_results: bool,
    client_kwargs: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Each Spark partition runs one or more Bulk 2.0 jobs.
    Auth token is broadcast from the driver (refresh not handled mid-job).
    """
    spark = df.sparkSession
    sc = spark.sparkContext
    session_bc: Broadcast = sc.broadcast(_session_to_dict(session))
    opts_bc: Broadcast = sc.broadcast(
        {
            "sobject": sobject,
            "operation": operation,
            "external_id_field": external_id_field,
            "columns": columns,
            "max_records_per_job": max_records_per_job,
            "max_bytes_per_job": max_bytes_per_job,
            "include_success_results": include_success_results,
            "client_kwargs": client_kwargs,
        }
    )

    work_df = df.coalesce(concurrency)

    def _partition_write(rows_iter: Iterator[Any]) -> Iterator[Dict[str, Any]]:
        # Lazy imports for executor process
        from src.connectors.salesforce.bulk2 import BulkApi2Client as _Client
        from src.connectors.salesforce.csv_util import rows_to_csv as _rows_to_csv

        opts = opts_bc.value
        cols = opts["columns"]
        client = _Client(_session_from_dict(session_bc.value), **opts["client_kwargs"])

        batch: List[Dict[str, Any]] = []
        approx_bytes = 0
        header_size = len(_rows_to_csv([], cols, include_header=True).encode("utf-8"))
        part_success = 0
        part_errors = 0
        part_jobs: List[str] = []

        def flush() -> None:
            nonlocal batch, approx_bytes, part_success, part_errors
            if not batch:
                return
            payload = _rows_to_csv(batch, cols, include_header=True)
            result = client.ingest_csv(
                sobject=opts["sobject"],
                operation=opts["operation"],
                csv_payload=payload,
                external_id_field=opts["external_id_field"],
                include_success_results=opts["include_success_results"],
                include_failed_results=True,
            )
            part_success += result.records_success
            part_errors += result.records_failed
            if result.job_id:
                part_jobs.append(result.job_id)
            batch = []
            approx_bytes = 0

        for row in rows_iter:
            data = row.asDict(recursive=True)
            line_size = len(_rows_to_csv([data], cols, include_header=False).encode("utf-8"))
            if batch and (
                len(batch) >= opts["max_records_per_job"]
                or (header_size + approx_bytes + line_size) > opts["max_bytes_per_job"]
            ):
                flush()
            batch.append(data)
            approx_bytes += line_size
        flush()

        yield {
            "success": part_success,
            "errors": part_errors,
            "jobs": part_jobs,
        }

    results = work_df.rdd.mapPartitions(_partition_write).collect()
    success = sum(r["success"] for r in results)
    errors = sum(r["errors"] for r in results)
    job_ids = [jid for r in results for jid in r["jobs"]]

    return {
        "success": success,
        "errors": errors,
        "total": success + errors,
        "jobs": [{"job_id": j} for j in job_ids],
        "sobject": sobject,
        "operation": operation,
        "strategy": "distributed",
        "concurrency": concurrency,
    }
