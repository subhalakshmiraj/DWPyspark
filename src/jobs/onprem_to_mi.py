"""Job 1: SQL Server On-prem → Azure SQL Managed Instance."""

from __future__ import annotations

from typing import Any, Dict

from src.common.config_loader import get_connection, load_config
from src.common.jdbc import read_jdbc, write_jdbc
from src.common.logging_utils import get_logger
from src.common.spark_session import build_spark_session
from src.common.transforms import apply_transforms

logger = get_logger(__name__)


def run(config: Dict[str, Any]) -> None:
    job = config.get("job") or {}
    spark_cfg = config.get("spark") or {}
    source_name = job.get("source_connection", "onprem_sql")
    target_name = job.get("target_connection", "azure_sql_mi")

    spark = build_spark_session(
        app_name=job.get("app_name", "onprem_to_mi"),
        spark_conf=spark_cfg.get("conf"),
        jars=spark_cfg.get("jars"),
        master=spark_cfg.get("master"),
    )

    try:
        source_conn = get_connection(config, source_name)
        target_conn = get_connection(config, target_name)
        read_opts = job.get("read") or {}
        write_opts = job.get("write") or {}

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

        target_table = write_opts.get("table")
        if not target_table:
            raise ValueError("job.write.table is required")

        write_jdbc(
            df,
            target_conn,
            target_table,
            mode=write_opts.get("mode", "append"),
            truncate=bool(write_opts.get("truncate", False)),
            batchsize=write_opts.get("batchsize"),
            isolation_level=write_opts.get("isolation_level"),
            create_table_column_types=write_opts.get("create_table_column_types"),
        )
        logger.info("Job onprem_to_mi completed successfully")
    finally:
        spark.stop()


def main(env_name: str | None = None) -> None:
    config = load_config("onprem_to_mi", env_name=env_name)
    run(config)


if __name__ == "__main__":
    main()
