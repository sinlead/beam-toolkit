"""PARSE_NORMALIZE stage: turn raw JSON bytes/text into a normalized dict.

This module owns only the JSON-decode + tagged parsed/unparseable-output
mechanics, so a malformed wire message never propagates raw bytes
downstream. Caller-specific field coercion is injected via
``normalize_fn``.

Execution-log/stage-timing are opt-in: pass ``schema`` to get a
``TAG_STAGE_TIMING`` event per message and a ``TAG_EXECUTION_LOG`` event
on any unexpected exception (re-raised afterward) -- see
``beam_pipeline_toolkit.log``. Omit ``schema`` (the default) for the
exact same behavior as before this feature existed.
"""
from __future__ import annotations

import json
from typing import Any, Callable, Iterable, Optional

import apache_beam as beam
from apache_beam.pvalue import TaggedOutput

from beam_pipeline_toolkit.log.execution_log import TAG_EXECUTION_LOG, exception_event
from beam_pipeline_toolkit.log.stage_timing import TAG_STAGE_TIMING, StageTimer
from beam_pipeline_toolkit.pipeline.schema import PipelineSchema

TAG_PARSED = "parsed"
TAG_UNPARSEABLE = "unparseable"

NormalizeFn = Callable[[dict], dict]
RunIdFn = Callable[[dict], str]

STAGE_PARSE_NORMALIZE = "PARSE_NORMALIZE"


def _identity(record: dict) -> dict:
    """Default no-op ``normalize_fn``: return the record unchanged."""
    return record


def _default_run_id_fn(record: dict) -> str:
    """Default ``run_id_fn``: read the record's own ``run_id`` field, or "UNKNOWN"."""
    return str(record.get("run_id", "UNKNOWN"))


class ParseNormalizeDoFn(beam.DoFn):
    """Parses one raw JSON message into a normalized event dict.

    Emits to the ``parsed`` tag on success, or ``unparseable`` (a count
    only, never the raw bytes) on failure.
    """

    def __init__(
        self,
        *,
        metrics_namespace: str,
        normalize_fn: NormalizeFn = _identity,
        schema: Optional[PipelineSchema] = None,
        stage: str = STAGE_PARSE_NORMALIZE,
        run_id_fn: RunIdFn = _default_run_id_fn,
    ) -> None:
        """Store the caller's normalize function and set up per-namespace counters."""
        self._normalize_fn = normalize_fn
        self._schema = schema
        self._stage = stage
        self._run_id_fn = run_id_fn
        self._parsed_counter = beam.metrics.Metrics.counter(metrics_namespace, "messages_parsed")
        self._failed_counter = beam.metrics.Metrics.counter(metrics_namespace, "messages_unparseable")

    def process(self, element: Any) -> Iterable[Any]:
        """Decode and JSON-parse one raw message, routing failures to the unparseable tag."""
        raw = element
        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode("utf-8", errors="strict")
        try:
            record = json.loads(raw)
            if not isinstance(record, dict):
                raise ValueError("parsed JSON is not an object")
        except Exception:  # noqa: BLE001 - deliberately broad, sanitized outcome
            self._failed_counter.inc()
            yield TaggedOutput(TAG_UNPARSEABLE, {"reason": "UNPARSEABLE_MESSAGE"})
            return

        if self._schema is None:
            self._parsed_counter.inc()
            yield self._normalize_fn(record)
            return

        try:
            with StageTimer() as timer:
                normalized = self._normalize_fn(record)
            self._parsed_counter.inc()
            yield TaggedOutput(
                TAG_STAGE_TIMING,
                timer.build_event(schema=self._schema, run_id=self._run_id_fn(record), stage=self._stage),
            )
            # Main output must be yielded bare (untagged) -- wrapping it in
            # TaggedOutput(TAG_PARSED, ...) would silently route it nowhere,
            # since TAG_PARSED is only an *alias* for the untagged output
            # (see the `main=` kwarg below), not a real registered side tag.
            yield normalized
        except Exception as exc:  # noqa: BLE001 - unexpected, not the deliberate unparseable path
            yield TaggedOutput(
                TAG_EXECUTION_LOG,
                exception_event(
                    schema=self._schema, run_id=self._run_id_fn(record), stage=self._stage, exc=exc
                ),
            )
            raise


class ParseNormalize(beam.PTransform):
    """Composite PARSE_NORMALIZE transform with tagged parsed/unparseable output."""

    def __init__(
        self,
        *,
        metrics_namespace: str,
        normalize_fn: NormalizeFn = _identity,
        schema: Optional[PipelineSchema] = None,
        stage: str = STAGE_PARSE_NORMALIZE,
        run_id_fn: RunIdFn = _default_run_id_fn,
    ) -> None:
        """Store the metrics namespace and caller-supplied normalize function."""
        super().__init__()
        self._metrics_namespace = metrics_namespace
        self._normalize_fn = normalize_fn
        self._schema = schema
        self._stage = stage
        self._run_id_fn = run_id_fn

    def expand(self, pcoll):
        """Wire the ParseNormalizeDoFn with tagged parsed/unparseable (+ log, if enabled) outputs."""
        dofn = ParseNormalizeDoFn(
            metrics_namespace=self._metrics_namespace,
            normalize_fn=self._normalize_fn,
            schema=self._schema,
            stage=self._stage,
            run_id_fn=self._run_id_fn,
        )
        tags = (TAG_UNPARSEABLE,) if self._schema is None else (TAG_UNPARSEABLE, TAG_EXECUTION_LOG, TAG_STAGE_TIMING)
        return pcoll | "ParseNormalizeDoFn" >> beam.ParDo(dofn).with_outputs(*tags, main=TAG_PARSED)
