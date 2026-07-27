"""Spark Salesforce connector (Bulk API 2.0) — Informatica-style ETL loads."""

from __future__ import annotations

from typing import Any


def write_salesforce(*args: Any, **kwargs: Any):
    from src.connectors.salesforce.writer import write_salesforce as _write

    return _write(*args, **kwargs)


def read_salesforce(*args: Any, **kwargs: Any):
    from src.connectors.salesforce.reader import read_salesforce as _read

    return _read(*args, **kwargs)


__all__ = ["write_salesforce", "read_salesforce"]
