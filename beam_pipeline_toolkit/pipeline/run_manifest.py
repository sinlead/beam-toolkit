"""Builds a sanitized run manifest describing one local or cloud pipeline run."""
from __future__ import annotations

from typing import Any, Optional

from beam_pipeline_toolkit.safety.leak_guard import assert_safe


def build_run_manifest(
    *,
    run_id: str,
    mode: str,
    runner: str,
    started_at: str,
    completed_at: Optional[str],
    status: str,
    metric_row_count: int,
    invalid_record_count: int,
    **extra: Any,
) -> "dict[str, Any]":
    """Return a sanitized run-manifest dict.

    ``**extra`` lets a caller attach their own domain-specific fields
    (e.g. a scenario name, a shop id) without this module needing to know
    about them -- everything still passes through ``assert_safe``.
    """
    manifest = {
        "run_id": run_id,
        "mode": mode,
        "runner": runner,
        "started_at": started_at,
        "completed_at": completed_at,
        "status": status,
        "metric_row_count": metric_row_count,
        "invalid_record_count": invalid_record_count,
        **extra,
    }
    assert_safe(manifest)
    return manifest
