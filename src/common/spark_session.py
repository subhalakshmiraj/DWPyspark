"""SparkSession factory driven by config."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from pyspark.sql import SparkSession

from src.common.logging_utils import get_logger

logger = get_logger(__name__)


def build_spark_session(
    app_name: str,
    spark_conf: Optional[Dict[str, Any]] = None,
    jars: Optional[List[str]] = None,
    master: Optional[str] = None,
) -> SparkSession:
    """
    Create a SparkSession.

    jars: list of JDBC (or other) jar paths. Also honors spark.jars in spark_conf.
    master: e.g. local[*] for local runs; leave unset on Databricks/Synapse.
    """
    builder = SparkSession.builder.appName(app_name)

    # YAML `null` → None; also ignore literal "null" / empty strings from env overlays
    if master and str(master).strip().lower() not in {"null", "none", ""}:
        builder = builder.master(str(master))

    conf = dict(spark_conf or {})
    if jars:
        existing = conf.get("spark.jars", "")
        jar_list = [j for j in jars if j]
        if existing:
            jar_list = [existing] + jar_list
        conf["spark.jars"] = ",".join(jar_list)

    for key, value in conf.items():
        if value is None:
            continue
        builder = builder.config(str(key), str(value))
        logger.debug("Spark config %s=%s", key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(conf.get("spark.log.level", "WARN"))
    logger.info("SparkSession ready: %s (Spark %s)", app_name, spark.version)
    return spark
