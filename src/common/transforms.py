"""Declarative DataFrame transforms driven by job YAML."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.common.logging_utils import get_logger

logger = get_logger(__name__)


def apply_transforms(df: DataFrame, transforms: Optional[List[Dict[str, Any]]]) -> DataFrame:
    """
    Apply an ordered list of transform steps from config.

    Supported types:
      - select: columns: [col, ...] or [{name, alias}, ...]
      - rename: mapping: {old: new}
      - drop: columns: [col, ...]
      - filter: expression: "amount > 0 AND status = 'A'"
      - with_column: name, expression (Spark SQL expr)
      - with_columns: columns: [{name, expression}, ...]
      - cast: columns: [{name, type}, ...]
      - drop_duplicates: columns: [col, ...]  (optional; all cols if omitted)
      - fill_na: value or mapping: {col: value}
      - add_audit_columns: source_system, job_name (adds _ingested_at, optional tags)
      - sql: view_name, query  (register temp view then run Spark SQL)
    """
    if not transforms:
        return df

    result = df
    for i, step in enumerate(transforms):
        step_type = (step.get("type") or "").strip().lower()
        logger.info("Transform[%s]: %s", i, step_type)
        if step_type == "select":
            result = _select(result, step)
        elif step_type == "rename":
            result = _rename(result, step)
        elif step_type == "drop":
            result = result.drop(*step.get("columns", []))
        elif step_type == "filter":
            result = result.filter(step["expression"])
        elif step_type == "with_column":
            result = result.withColumn(step["name"], F.expr(step["expression"]))
        elif step_type == "with_columns":
            for col_def in step.get("columns", []):
                result = result.withColumn(col_def["name"], F.expr(col_def["expression"]))
        elif step_type == "cast":
            result = _cast(result, step)
        elif step_type == "drop_duplicates":
            cols = step.get("columns")
            result = result.dropDuplicates(cols) if cols else result.dropDuplicates()
        elif step_type == "fill_na":
            if "mapping" in step:
                result = result.fillna(step["mapping"])
            else:
                result = result.fillna(step.get("value"))
        elif step_type == "add_audit_columns":
            result = _add_audit(result, step)
        elif step_type == "sql":
            view = step.get("view_name", "src")
            result.createOrReplaceTempView(view)
            result = result.sparkSession.sql(step["query"])
        else:
            raise ValueError(f"Unknown transform type: {step_type}")
    return result


def _select(df: DataFrame, step: Dict[str, Any]) -> DataFrame:
    columns = step.get("columns") or []
    exprs = []
    for col in columns:
        if isinstance(col, str):
            exprs.append(F.col(col))
        elif isinstance(col, dict):
            name = col["name"]
            alias = col.get("alias", name)
            exprs.append(F.col(name).alias(alias))
        else:
            raise ValueError(f"Invalid select column spec: {col}")
    return df.select(*exprs)


def _rename(df: DataFrame, step: Dict[str, Any]) -> DataFrame:
    mapping = step.get("mapping") or {}
    result = df
    for old, new in mapping.items():
        result = result.withColumnRenamed(old, new)
    return result


def _cast(df: DataFrame, step: Dict[str, Any]) -> DataFrame:
    type_map = {
        "string": T.StringType(),
        "int": T.IntegerType(),
        "integer": T.IntegerType(),
        "long": T.LongType(),
        "bigint": T.LongType(),
        "double": T.DoubleType(),
        "float": T.FloatType(),
        "boolean": T.BooleanType(),
        "bool": T.BooleanType(),
        "date": T.DateType(),
        "timestamp": T.TimestampType(),
        "decimal": T.DecimalType(18, 2),
    }
    result = df
    for col_def in step.get("columns", []):
        name = col_def["name"]
        type_name = str(col_def["type"]).lower()
        if type_name.startswith("decimal"):
            # decimal(p,s)
            precision, scale = 18, 2
            if "(" in type_name:
                inner = type_name[type_name.index("(") + 1 : type_name.index(")")]
                parts = [p.strip() for p in inner.split(",")]
                precision = int(parts[0])
                scale = int(parts[1]) if len(parts) > 1 else 2
            spark_type = T.DecimalType(precision, scale)
        else:
            if type_name not in type_map:
                raise ValueError(f"Unsupported cast type: {type_name}")
            spark_type = type_map[type_name]
        result = result.withColumn(name, F.col(name).cast(spark_type))
    return result


def _add_audit(df: DataFrame, step: Dict[str, Any]) -> DataFrame:
    result = df.withColumn("_ingested_at", F.current_timestamp())
    if step.get("source_system"):
        result = result.withColumn("_source_system", F.lit(step["source_system"]))
    if step.get("job_name"):
        result = result.withColumn("_job_name", F.lit(step["job_name"]))
    return result
