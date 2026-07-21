"""Generic Decimal-safe serialization helpers for metric rows.

No metric formulas live here -- those are business logic the caller
supplies (see ``beam_pipeline_toolkit.ecommerce.metrics`` for a
ready-made e-commerce example, or write your own ``compute_metrics``
function entirely).
"""
from __future__ import annotations

from decimal import Decimal
from typing import Any


def decimal_to_json_string(value: Decimal) -> str:
    """Deterministic string serialization for Decimal values in JSON output."""
    return format(value, "f")


def serialize_metric_row(row: "dict[str, Any]") -> "dict[str, Any]":
    """Return a JSON-safe copy of a metric row, with Decimals as strings."""
    serialized = {}
    for key, value in row.items():
        if isinstance(value, Decimal):
            serialized[key] = decimal_to_json_string(value)
        else:
            serialized[key] = value
    return serialized
