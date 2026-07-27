#!/usr/bin/env bash
# Run a job locally (or on any host with Python + Spark + JDBC jar).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

JOB="${1:-}"
ENV_NAME="${2:-${ENV_NAME:-dev}}"

if [[ -z "$JOB" ]]; then
  echo "Usage: $0 <onprem_to_mi|mi_to_mi|mi_to_salesforce> [env]"
  exit 1
fi

if [[ -f "$ROOT/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "$ROOT/.env"
  set +a
fi

export PYTHONPATH="${ROOT}${PYTHONPATH:+:$PYTHONPATH}"
export ENV_NAME="$ENV_NAME"

python -m src.cli --job "$JOB" --env "$ENV_NAME"
