"""Generic, reusable per-stage execution timing: how long each pipeline
stage/module spent processing, measured from real wall-clock timestamps.

Where ``execution_log`` answers "did something unexpected happen inside a
stage," this module answers "how much time did each stage spend" -- pair
the two. Nothing here is specific to any one pipeline's business logic;
a caller supplies its own ``PipelineSchema`` (stage vocabulary) the same
way it does for ``execution_log``.
"""
from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any, Optional

from beam_pipeline_toolkit.pipeline.schema import PipelineSchema
from beam_pipeline_toolkit.safety.leak_guard import assert_safe

#: TaggedOutput tag for this event stream. Register it on every DoFn's
#: ``with_outputs(...)`` call that measures timing, alongside its other tags.
TAG_STAGE_TIMING = "stage_timing"

STATUS_OK = "OK"
STATUS_ERROR = "ERROR"
ALLOWED_STATUSES = frozenset({STATUS_OK, STATUS_ERROR})


def build_stage_timing_event(
    *,
    schema: PipelineSchema,
    run_id: str,
    stage: str,
    duration_ms: float,
    element_count: int = 1,
    status: str = STATUS_OK,
    event_time: Optional[str] = None,
    **extra: Any,
) -> "dict[str, Any]":
    """Build and leak-check one sanitized stage-timing event."""
    if stage not in schema.allowed_stages:
        raise ValueError(f"Unknown stage-timing stage: {stage}")
    if status not in ALLOWED_STATUSES:
        raise ValueError(f"Unknown stage-timing status: {status}")

    event = {
        "run_id": run_id,
        "stage": stage,
        "duration_ms": round(duration_ms, 3),
        "element_count": element_count,
        "status": status,
        "event_time": event_time or datetime.now(timezone.utc).isoformat(),
        **extra,
    }
    assert_safe(event)
    return event


class StageTimer:
    """Context manager measuring one stage invocation's wall-clock duration.

    Usage inside a ``DoFn.process()``::

        with StageTimer() as timer:
            ...do the stage's work...
        yield TaggedOutput(TAG_STAGE_TIMING, timer.build_event(
            schema=SCHEMA, run_id=run_id, stage=STAGE_X))

    Uses ``time.perf_counter()`` for the duration (monotonic, immune to
    wall-clock adjustments) and ``datetime.now()`` only for the reported
    ``event_time``.
    """

    def __init__(self) -> None:
        self._start_perf: Optional[float] = None
        self._start_time: Optional[datetime] = None
        self.duration_ms: float = 0.0

    def __enter__(self) -> "StageTimer":
        """Record the start time and start the monotonic clock."""
        self._start_time = datetime.now(timezone.utc)
        self._start_perf = time.perf_counter()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Compute elapsed duration in milliseconds, regardless of whether the block raised."""
        self.duration_ms = (time.perf_counter() - self._start_perf) * 1000.0

    def build_event(
        self,
        *,
        schema: PipelineSchema,
        run_id: str,
        stage: str,
        status: str = STATUS_OK,
        **extra: Any,
    ) -> "dict[str, Any]":
        """Build a sanitized stage-timing event from this timer's measured duration."""
        return build_stage_timing_event(
            schema=schema,
            run_id=run_id,
            stage=stage,
            duration_ms=self.duration_ms,
            status=status,
            event_time=self._start_time.isoformat() if self._start_time else None,
            **extra,
        )


def summarize_stage_durations(events: "list[dict[str, Any]]") -> "list[dict[str, Any]]":
    """Aggregates stage-timing events into per-stage duration stats.

    Returns one row per distinct ``stage`` -- count, total/avg/min/max
    ``duration_ms`` -- sorted by ``total_duration_ms`` descending (the
    stage that spent the most cumulative time first). This is the "time
    needed and spent per module" view; a caller with per-run needs can
    pre-filter ``events`` to one ``run_id`` before calling this.
    """
    durations_by_stage: "dict[str, list[float]]" = {}
    for event in events:
        durations_by_stage.setdefault(event["stage"], []).append(event["duration_ms"])

    summary = [
        {
            "stage": stage,
            "count": len(durations),
            "total_duration_ms": round(sum(durations), 3),
            "avg_duration_ms": round(sum(durations) / len(durations), 3),
            "min_duration_ms": round(min(durations), 3),
            "max_duration_ms": round(max(durations), 3),
        }
        for stage, durations in durations_by_stage.items()
    ]
    summary.sort(key=lambda row: row["total_duration_ms"], reverse=True)
    return summary
