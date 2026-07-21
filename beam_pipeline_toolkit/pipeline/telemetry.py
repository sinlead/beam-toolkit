"""Sanitized stage-telemetry construction, shared by local and cloud sinks.

A telemetry event never carries a raw source record or any transport
metadata -- only the sanitized shape below. Stage/status values are
validated against the caller-supplied schema's closed sets.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from beam_pipeline_toolkit.pipeline.schema import PipelineSchema
from beam_pipeline_toolkit.safety.leak_guard import assert_safe

#: Sanitized telemetry event's baseline fields. A caller may add more via
#: ``**extra`` (e.g. a scenario name, a shop id) -- ``build_telemetry_event``
#: still runs the result through ``assert_safe``.
TELEMETRY_FIELDS = (
    "run_id",
    "stage",
    "record_kind",
    "count_delta",
    "status",
    "reason_code",
    "event_time",
    "sequence",
)


def build_telemetry_event(
    *,
    schema: PipelineSchema,
    run_id: str,
    stage: str,
    record_kind: Optional[str],
    count_delta: int,
    status: str,
    reason_code: Optional[str] = None,
    sequence: int,
    event_time: Optional[str] = None,
    **extra: Any,
) -> "dict[str, Any]":
    """Build and leak-check one sanitized telemetry event, validating stage/status against ``schema``."""
    if stage not in schema.allowed_stages:
        raise ValueError(f"Unknown telemetry stage: {stage}")
    if status not in schema.allowed_statuses:
        raise ValueError(f"Unknown telemetry status: {status}")

    event = {
        "run_id": run_id,
        "stage": stage,
        "record_kind": record_kind,
        "count_delta": count_delta,
        "status": status,
        "reason_code": reason_code,
        "event_time": event_time or datetime.now(timezone.utc).isoformat(),
        "sequence": sequence,
        **extra,
    }
    assert_safe(event)
    return event
