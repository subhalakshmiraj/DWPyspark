"""Salesforce-compatible CSV helpers for Bulk API 2.0."""

from __future__ import annotations

import csv
import io
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Optional, Sequence


def format_cell(value: Any) -> str:
    """Format a Python value for Salesforce Bulk CSV."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        # Salesforce accepts ISO-8601
        return value.strftime("%Y-%m-%dT%H:%M:%S.000Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", errors="replace")
    return str(value)


def rows_to_csv(
    rows: Iterable[Dict[str, Any]],
    columns: Sequence[str],
    *,
    include_header: bool = True,
    lineterminator: str = "\n",
) -> str:
    """Build CSV text with Salesforce-friendly formatting."""
    buf = io.StringIO(newline="")
    writer = csv.writer(
        buf,
        delimiter=",",
        quotechar='"',
        quoting=csv.QUOTE_MINIMAL,
        lineterminator=lineterminator,
    )
    if include_header:
        writer.writerow(list(columns))
    for row in rows:
        writer.writerow([format_cell(row.get(col)) for col in columns])
    return buf.getvalue()


def apply_field_map(
    row: Dict[str, Any],
    field_map: Optional[Dict[str, str]],
) -> Dict[str, Any]:
    """Map DataFrame column names to Salesforce API field names."""
    if not field_map:
        return row
    return {sf_field: row.get(src) for src, sf_field in field_map.items()}


def mapped_columns(columns: List[str], field_map: Optional[Dict[str, str]]) -> List[str]:
    if not field_map:
        return list(columns)
    # Preserve field_map order (Informatica-style explicit mapping)
    return list(field_map.values())
