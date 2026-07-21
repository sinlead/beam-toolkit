"""VALIDATE stage: structural checks on normalized events, fully pluggable.

Only structural / range checks belong in ``validate_fn`` -- anything
needing a grouped view of records sharing a key (e.g. duplicate-record
detection) belongs in your own ``build_outcome_fn`` instead (see
``beam_pipeline_toolkit.pipeline.aggregation``).

Invalid records are tagged and forwarded on the ``invalid`` output so a
caller's ``build_outcome_fn`` can still count/summarize them -- this
module makes no promise about which fields are safe to persist from an
invalid record, so keep any downstream summary aggregate-only (counts,
reason codes), never a re-serialization of the raw record.

Execution-log/stage-timing are opt-in: pass ``schema`` to get a
``TAG_STAGE_TIMING`` event per record and a ``TAG_EXECUTION_LOG`` event on
any unexpected exception from ``validate_fn`` itself (re-raised
afterward; a record failing validation is not an exception) -- see
``beam_pipeline_toolkit.log``. Omit ``schema`` (the default) for the
exact same behavior as before this feature existed.
"""
from __future__ import annotations

from typing import Any, Callable, Iterable, Optional

import apache_beam as beam
from apache_beam.pvalue import TaggedOutput

from beam_pipeline_toolkit.log.execution_log import TAG_EXECUTION_LOG, exception_event
from beam_pipeline_toolkit.log.stage_timing import TAG_STAGE_TIMING, StageTimer
from beam_pipeline_toolkit.pipeline.schema import PipelineSchema

TAG_VALID = "valid"
TAG_INVALID = "invalid"

ValidateFn = Callable[[dict], "tuple[bool, Optional[str]]"]
RunIdFn = Callable[[dict], str]

STAGE_VALIDATE = "VALIDATE"


def _default_run_id_fn(event: dict) -> str:
    """Default ``run_id_fn``: read the event's own ``run_id`` field, or "UNKNOWN"."""
    return str(event.get("run_id", "UNKNOWN"))


class ValidateDoFn(beam.DoFn):
    """Beam DoFn that applies the caller's ``validate_fn`` and tags each record valid/invalid."""

    def __init__(
        self,
        *,
        metrics_namespace: str,
        validate_fn: ValidateFn,
        record_kind_field: str = "event_type",
        schema: Optional[PipelineSchema] = None,
        stage: str = STAGE_VALIDATE,
        run_id_fn: RunIdFn = _default_run_id_fn,
    ) -> None:
        """Store the caller's validate function and lazily-populated per-kind counter caches."""
        self._validate_fn = validate_fn
        self._record_kind_field = record_kind_field
        self._metrics_namespace = metrics_namespace
        self._schema = schema
        self._stage = stage
        self._run_id_fn = run_id_fn
        self._valid_counters: "dict[str, Any]" = {}
        self._invalid_counters: "dict[str, Any]" = {}

    def _counter(self, cache: dict, kind: str, suffix: str):
        """Return the counter for ``kind``, creating and caching it on first use."""
        if kind not in cache:
            cache[kind] = beam.metrics.Metrics.counter(self._metrics_namespace, f"{kind}_events_{suffix}")
        return cache[kind]

    def process(self, event: dict) -> Iterable[TaggedOutput]:
        """Validate one event, incrementing the matching valid/invalid counter."""
        if self._schema is None:
            is_valid, reason_code = self._validate_fn(event)
            yield from self._emit(event, is_valid, reason_code)
            return

        try:
            with StageTimer() as timer:
                is_valid, reason_code = self._validate_fn(event)
            yield TaggedOutput(
                TAG_STAGE_TIMING,
                timer.build_event(schema=self._schema, run_id=self._run_id_fn(event), stage=self._stage),
            )
            yield from self._emit(event, is_valid, reason_code)
        except Exception as exc:  # noqa: BLE001 - unexpected, not a deliberate validation-failure path
            yield TaggedOutput(
                TAG_EXECUTION_LOG,
                exception_event(
                    schema=self._schema, run_id=self._run_id_fn(event), stage=self._stage, exc=exc
                ),
            )
            raise

    def _emit(self, event: dict, is_valid: bool, reason_code: Optional[str]) -> Iterable[TaggedOutput]:
        """Increment the matching counter and yield the event on its valid/invalid tag."""
        kind = str(event.get(self._record_kind_field, "unknown"))
        if is_valid:
            self._counter(self._valid_counters, kind, "valid").inc()
            # Bare yield: TAG_VALID is only an alias for the untagged main
            # output (see the `main=` kwarg on with_outputs below).
            yield event
        else:
            self._counter(self._invalid_counters, kind, "invalid").inc()
            yield TaggedOutput(TAG_INVALID, {**event, "reason_code": reason_code})


class Validate(beam.PTransform):
    """Composite VALIDATE transform with tagged valid/invalid output."""

    def __init__(
        self,
        *,
        metrics_namespace: str,
        validate_fn: ValidateFn,
        record_kind_field: str = "event_type",
        schema: Optional[PipelineSchema] = None,
        stage: str = STAGE_VALIDATE,
        run_id_fn: RunIdFn = _default_run_id_fn,
    ) -> None:
        """Store the metrics namespace and caller-supplied validate function."""
        super().__init__()
        self._metrics_namespace = metrics_namespace
        self._validate_fn = validate_fn
        self._record_kind_field = record_kind_field
        self._schema = schema
        self._stage = stage
        self._run_id_fn = run_id_fn

    def expand(self, pcoll):
        """Wire the ValidateDoFn with tagged valid/invalid (+ log, if enabled) outputs."""
        dofn = ValidateDoFn(
            metrics_namespace=self._metrics_namespace,
            validate_fn=self._validate_fn,
            record_kind_field=self._record_kind_field,
            schema=self._schema,
            stage=self._stage,
            run_id_fn=self._run_id_fn,
        )
        tags = (TAG_INVALID,) if self._schema is None else (TAG_INVALID, TAG_EXECUTION_LOG, TAG_STAGE_TIMING)
        return pcoll | "ValidateDoFn" >> beam.ParDo(dofn).with_outputs(*tags, main=TAG_VALID)
