"""CLI entrypoint: python -m src.cli --job onprem_to_mi --env dev"""

from __future__ import annotations

import argparse
import importlib
import sys

from src.common.logging_utils import get_logger

logger = get_logger(__name__)

JOB_MODULES = {
    "onprem_to_mi": "src.jobs.onprem_to_mi",
    "mi_to_mi": "src.jobs.mi_to_mi",
    "mi_to_salesforce": "src.jobs.mi_to_salesforce",
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run configurable PySpark ETL jobs (On-prem → MI → Salesforce)",
    )
    parser.add_argument(
        "--job",
        required=True,
        choices=sorted(JOB_MODULES.keys()),
        help="Job to run",
    )
    parser.add_argument(
        "--env",
        default=None,
        help="Environment name (dev|staging|prod). Defaults to ENV_NAME or dev.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    module = importlib.import_module(JOB_MODULES[args.job])
    logger.info("Starting job=%s env=%s", args.job, args.env or "(default)")
    module.main(env_name=args.env)
    return 0


if __name__ == "__main__":
    sys.exit(main())
