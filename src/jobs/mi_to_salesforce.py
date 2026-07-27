"""Job 3: Azure SQL MI → Salesforce (Bulk API 2.0 Spark connector)."""

from __future__ import annotations

from typing import Any, Dict

from src.common.config_loader import get_connection, load_config
from src.common.jdbc import read_jdbc
from src.common.logging_utils import get_logger
from src.common.spark_session import build_spark_session
from src.common.transforms import apply_transforms
from src.connectors.salesforce import write_salesforce

logger = get_logger(__name__)


def run(config: Dict[str, Any]) -> None:
    job = config.get("job") or {}
    spark_cfg = config.get("spark") or {}
    source_name = job.get("source_connection", "azure_sql_mi")
    sf_name = job.get("salesforce_connection", "salesforce")

    spark = build_spark_session(
        app_name=job.get("app_name", "mi_to_salesforce"),
        spark_conf=spark_cfg.get("conf"),
        jars=spark_cfg.get("jars"),
        master=spark_cfg.get("master"),
    )

    try:
        source_conn = get_connection(config, source_name)
        sf_conn = get_connection(config, sf_name)
        read_opts = job.get("read") or {}
        sf_opts = job.get("salesforce") or {}

        df = read_jdbc(
            spark,
            source_conn,
            table=read_opts.get("table"),
            query=read_opts.get("query"),
            partition_column=read_opts.get("partition_column"),
            lower_bound=read_opts.get("lower_bound"),
            upper_bound=read_opts.get("upper_bound"),
            num_partitions=read_opts.get("num_partitions"),
        )

        df = apply_transforms(df, job.get("transforms"))

        sobject = sf_opts.get("sobject")
        if not sobject:
            raise ValueError("job.salesforce.sobject is required")

        limit = sf_opts.get("limit")
        if limit:
            df = df.limit(int(limit))

        summary = write_salesforce(
            df,
            sf_conn,
            sobject=sobject,
            operation=sf_opts.get("operation", "upsert"),
            external_id_field=sf_opts.get("external_id_field"),
            field_map=sf_opts.get("field_map"),
            strategy=sf_opts.get("strategy", "driver_chunked"),
            concurrency=int(sf_opts.get("concurrency", 1)),
            max_records_per_job=int(sf_opts.get("max_records_per_job", 100_000)),
            max_bytes_per_job=int(sf_opts.get("max_bytes_per_job", 100 * 1024 * 1024)),
            poll_interval_seconds=float(sf_opts.get("poll_interval_seconds", 5)),
            poll_timeout_seconds=float(sf_opts.get("poll_timeout_seconds", 3600)),
            include_success_results=bool(sf_opts.get("include_success_results", False)),
            reject_path=sf_opts.get("reject_path"),
            fail_on_errors=bool(sf_opts.get("fail_on_errors", True)),
        )

        logger.info("Job mi_to_salesforce completed: %s", summary)
    finally:
        spark.stop()


def main(env_name: str | None = None) -> None:
    config = load_config("mi_to_salesforce", env_name=env_name)
    run(config)


if __name__ == "__main__":
    main()
