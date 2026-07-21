"""Generic, sanitized execution-log event: a structured record of an
unexpected exception (or other lifecycle signal) from inside a running
DoFn, distinct from the per-run aggregate telemetry stream.

Where telemetry answers "what happened to this run, in aggregate," an
execution-log event answers "did something unexpected happen inside a
specific stage, and what kind." It exists because a runner's own crash
logging can embed raw element data in an exception's string representation
-- catching the exception yourself and building one of these instead keeps
that data out of anything this framework writes or displays, while the
caller still re-raises so the runner's own retry/failure semantics are
unaffected.

Not a replacement for the runner's own operational logs (worker crashes,
autoscaling, network retries) -- pair this with your runner's native log
console for that, or with ``beam_pipeline_toolkit.log.dataflow_logs`` for
a read-only reader of Dataflow's own logs.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from beam_pipeline_toolkit.pipeline.schema import PipelineSchema
from beam_pipeline_toolkit.safety.leak_guard import assert_safe

#: TaggedOutput tag for this event stream. Register it on every DoFn's
#: ``with_outputs(...)`` call that may emit one, alongside its normal tags.
TAG_EXECUTION_LOG = "execution_log"

SEVERITY_INFO = "INFO"
SEVERITY_WARNING = "WARNING"
SEVERITY_ERROR = "ERROR"
ALLOWED_SEVERITIES = frozenset({SEVERITY_INFO, SEVERITY_WARNING, SEVERITY_ERROR})

#: Event type built automatically by ``exception_event``. Callers may use
#: any other string for their own lifecycle events (e.g. "RETRY").
EVENT_TYPE_STAGE_EXCEPTION = "STAGE_EXCEPTION"


def build_execution_log_event(
    *,
    schema: PipelineSchema,
    run_id: str,
    stage: str,
    severity: str,
    event_type: str,
    message: str,
    exception_type: Optional[str] = None,
    event_time: Optional[str] = None,
    **extra: Any,
) -> "dict[str, Any]":
    """Build and leak-check one sanitized execution-log event.

    ``message`` must be a short, caller-controlled string -- never
    ``str(exception)``, which can embed the record that caused it. Use
    ``exception_event`` below to build this safely from a real exception.
    """
    if stage not in schema.allowed_stages:
        raise ValueError(f"Unknown execution-log stage: {stage}")
    if severity not in ALLOWED_SEVERITIES:
        raise ValueError(f"Unknown execution-log severity: {severity}")

    event = {
        "run_id": run_id,
        "stage": stage,
        "severity": severity,
        "event_type": event_type,
        "message": message,
        "exception_type": exception_type,
        "event_time": event_time or datetime.now(timezone.utc).isoformat(),
        **extra,
    }
    assert_safe(event)
    return event


def exception_event(
    *, schema: PipelineSchema, run_id: str, stage: str, exc: BaseException, **extra: Any
) -> "dict[str, Any]":
    """Build a sanitized execution-log event for a caught exception.

    Exposes only the exception's type name -- never ``str(exc)`` or any
    argument it carries, both of which can embed the element that caused
    it. Callers should still ``raise`` after yielding this event so the
    runner's own retry/failure handling is unaffected.
    """
    exc_type_name = type(exc).__name__
    return build_execution_log_event(
        schema=schema,
        run_id=run_id,
        stage=stage,
        severity=SEVERITY_ERROR,
        event_type=EVENT_TYPE_STAGE_EXCEPTION,
        message=f"{stage} raised {exc_type_name}",
        exception_type=exc_type_name,
        **extra,
    )
