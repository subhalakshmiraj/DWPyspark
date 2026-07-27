#!/usr/bin/env bash
# Example spark-submit wrapper for cluster / Synapse / standalone Spark.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

JOB="${1:-}"
ENV_NAME="${2:-${ENV_NAME:-dev}}"
JDBC_JAR="${MSSQL_JDBC_JAR:-$ROOT/jars/mssql-jdbc-12.6.1.jre11.jar}"

if [[ -z "$JOB" ]]; then
  echo "Usage: $0 <onprem_to_mi|mi_to_mi|mi_to_salesforce> [env]"
  exit 1
fi

if [[ ! -f "$JDBC_JAR" ]]; then
  echo "JDBC jar not found: $JDBC_JAR"
  echo "Download Microsoft JDBC Driver and set MSSQL_JDBC_JAR, or place jar under jars/"
  exit 1
fi

export PYTHONPATH="${ROOT}${PYTHONPATH:+:$PYTHONPATH}"
export ENV_NAME="$ENV_NAME"

spark-submit \
  --master "${SPARK_MASTER:-local[*]}" \
  --jars "$JDBC_JAR" \
  --conf spark.sql.session.timeZone=UTC \
  "$ROOT/src/cli.py" --job "$JOB" --env "$ENV_NAME"
