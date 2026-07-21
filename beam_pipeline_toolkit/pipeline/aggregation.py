"""AGGREGATE stage: generic keyed grouping + pluggable outcome-building.

Keys every tagged record via a caller-supplied ``key_fn``, groups them,
and hands each ``(key, records)`` pair to a caller-supplied
``build_outcome_fn``, which returns a dict describing what to emit::

    {
        "metrics": {...} | None,         # one metric row, or None to skip
        "telemetry": [{...}, ...],        # zero or more sanitized telemetry events
        "invalid_summary": {...} | None,  # one invalid-record summary, or None
    }

This module owns only the Beam mechanics (keying, grouping, tagged
multi-output emission, and a mandatory ``assert_safe`` check before
anything is yielded) -- it has no opinion about sessions, orders,
customers, or any other business concept. See
``beam_pipeline_toolkit.ecommerce`` for a ready-made e-commerce
``build_outcome_fn``.

Execution-log/stage-timing are opt-in: pass ``schema`` to get a
``TAG_STAGE_TIMING`` event per group and a ``TAG_EXECUTION_LOG`` event on
any unexpected exception from ``build_outcome_fn`` (re-raised
afterward) -- see ``beam_pipeline_toolkit.log``. Omit ``schema`` (the
default) for the exact same behavior as before this feature existed.
"""
from __future__ import annotations

from typing import Any, Callable, Iterable, Optional

import apache_beam as beam
from apache_beam.pvalue import TaggedOutput

from beam_pipeline_toolkit.log.execution_log import TAG_EXECUTION_LOG, exception_event
from beam_pipeline_toolkit.log.stage_timing import TAG_STAGE_TIMING, StageTimer
from beam_pipeline_toolkit.pipeline.schema import PipelineSchema
from beam_pipeline_toolkit.safety.leak_guard import assert_safe

TAG_METRICS = "metrics"
TAG_TELEMETRY = "telemetry"
TAG_INVALID_SUMMARY = "invalid_summary"

KeyFn = Callable[[dict], tuple]
BuildOutcomeFn = Callable[[tuple, "list[dict]"], "dict[str, Any]"]
RunIdFromRecordsFn = Callable[["list[dict]"], str]

STAGE_AGGREGATE = "AGGREGATE"


def _default_run_id_fn(records: "list[dict]") -> str:
    """Default ``run_id_fn``: read ``run_id`` off the first record that has one, or "UNKNOWN"."""
    for record in records:
        run_id = record.get("run_id")
        if run_id:
            return str(run_id)
    return "UNKNOWN"


def tag_origin(event: dict, origin: str) -> dict:
    """Return a shallow copy of ``event`` with an ``_origin`` marker attached.

    A convenience helper for callers who want to route different record
    kinds (session/order/valid/excluded/invalid/...) through the same
    grouped-records list and tell them apart inside ``build_outcome_fn``.
    Entirely optional -- ``key_fn``/``build_outcome_fn`` can ignore it.
    """
    tagged = dict(event)
    tagged["_origin"] = origin
    return tagged


class KeyByDoFn(beam.DoFn):
    """Beam DoFn that tags each record with its group-by key via the caller's ``key_fn``."""

    def __init__(self, key_fn: KeyFn) -> None:
        """Store the caller-supplied key function."""
        self._key_fn = key_fn

    def process(self, event: dict) -> Iterable[tuple]:
        """Yield ``(key, event)`` for downstream ``GroupByKey``."""
        yield self._key_fn(event), event


class BuildOutcomeDoFn(beam.DoFn):
    """Consumes one ``(key, grouped-records)`` pair, calls the caller's
    ``build_outcome_fn``, and emits metrics/telemetry/invalid_summary on
    separate tags -- each checked with ``assert_safe`` before being
    yielded.
    """

    def __init__(
        self,
        *,
        metrics_namespace: str,
        build_outcome_fn: BuildOutcomeFn,
        schema: Optional[PipelineSchema] = None,
        stage: str = STAGE_AGGREGATE,
        run_id_fn: RunIdFromRecordsFn = _default_run_id_fn,
    ) -> None:
        """Store the caller's outcome builder and set up per-namespace counters."""
        self._build_outcome_fn = build_outcome_fn
        self._schema = schema
        self._stage = stage
        self._run_id_fn = run_id_fn
        self._outcomes_built = beam.metrics.Metrics.counter(metrics_namespace, "outcomes_built")
        self._telemetry_events_emitted = beam.metrics.Metrics.counter(
            metrics_namespace, "telemetry_events_emitted"
        )

    def process(self, keyed_group: tuple) -> Iterable[TaggedOutput]:
        """Build and emit one group's metrics/telemetry/invalid_summary outputs, each leak-checked."""
        key, records = keyed_group
        records = list(records)

        if self._schema is None:
            outcome = self._build_outcome_fn(key, records)
            yield from self._emit(outcome)
            return

        run_id = self._run_id_fn(records)
        try:
            with StageTimer() as timer:
                outcome = self._build_outcome_fn(key, records)
            yield TaggedOutput(
                TAG_STAGE_TIMING,
                timer.build_event(
                    schema=self._schema, run_id=run_id, stage=self._stage, element_count=len(records)
                ),
            )
            yield from self._emit(outcome)
        except Exception as exc:  # noqa: BLE001 - unexpected, not a deliberate outcome-shape choice
            yield TaggedOutput(
                TAG_EXECUTION_LOG,
                exception_event(schema=self._schema, run_id=run_id, stage=self._stage, exc=exc),
            )
            raise

    def _emit(self, outcome: "dict[str, Any]") -> Iterable[TaggedOutput]:
        """Leak-check and yield one outcome dict's metrics/telemetry/invalid_summary."""
        metric_row = outcome.get("metrics")
        if metric_row is not None:
            assert_safe(metric_row)
            self._outcomes_built.inc()
            yield TaggedOutput(TAG_METRICS, metric_row)

        for telemetry_event in outcome.get("telemetry") or ():
            assert_safe(telemetry_event)
            self._telemetry_events_emitted.inc()
            yield TaggedOutput(TAG_TELEMETRY, telemetry_event)

        invalid_summary = outcome.get("invalid_summary")
        if invalid_summary is not None:
            assert_safe(invalid_summary)
            yield TaggedOutput(TAG_INVALID_SUMMARY, invalid_summary)


class AggregateAndEmit(beam.PTransform):
    """Composite AGGREGATE transform: key -> group -> pluggable outcome."""

    def __init__(
        self,
        *,
        metrics_namespace: str,
        key_fn: KeyFn,
        build_outcome_fn: BuildOutcomeFn,
        schema: Optional[PipelineSchema] = None,
        stage: str = STAGE_AGGREGATE,
        run_id_fn: RunIdFromRecordsFn = _default_run_id_fn,
    ) -> None:
        """Store the metrics namespace and caller-supplied key/outcome functions."""
        super().__init__()
        self._metrics_namespace = metrics_namespace
        self._key_fn = key_fn
        self._build_outcome_fn = build_outcome_fn
        self._schema = schema
        self._stage = stage
        self._run_id_fn = run_id_fn

    def expand(self, pcoll):
        """Wire KeyBy -> GroupByKey -> BuildOutcome into the pipeline graph."""
        dofn = BuildOutcomeDoFn(
            metrics_namespace=self._metrics_namespace,
            build_outcome_fn=self._build_outcome_fn,
            schema=self._schema,
            stage=self._stage,
            run_id_fn=self._run_id_fn,
        )
        tags = (
            (TAG_METRICS, TAG_TELEMETRY, TAG_INVALID_SUMMARY)
            if self._schema is None
            else (TAG_METRICS, TAG_TELEMETRY, TAG_INVALID_SUMMARY, TAG_EXECUTION_LOG, TAG_STAGE_TIMING)
        )
        return (
            pcoll
            | "KeyBy" >> beam.ParDo(KeyByDoFn(self._key_fn))
            | "GroupByKey" >> beam.GroupByKey()
            | "BuildOutcome" >> beam.ParDo(dofn).with_outputs(*tags)
        )
