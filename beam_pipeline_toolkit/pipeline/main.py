"""Assembles a generic Beam pipeline: parse -> validate -> aggregate -> sinks.

The same transform graph runs under DirectRunner (local, bounded) and
DataflowRunner (cloud, streaming) -- callers supply their own schema and
business-logic callables; this module owns only the Beam wiring.

``build_pipeline`` is a convenience wrapper for the common case: parse ->
validate -> tag valid/invalid -> key -> group -> ``build_outcome_fn``, with
no extra filter stage in between. A pipeline that needs a business-rule
filter stage between validation and aggregation (e.g. an order-validity
policy) should compose ``ParseNormalize``/``Validate``/``AggregateAndEmit``
directly instead -- see ``beam_pipeline_toolkit.ecommerce.pipeline`` for a
worked example.

``run_local``/``run_cloud`` are generic runner-wiring helpers: they take
any ``pipeline_builder`` function with the same signature as
``build_pipeline`` and handle only the DirectRunner/DataflowRunner
mechanics (options, windowing, local JSONL sinks vs. caller-attached cloud
sinks) -- neither one knows what PCollections a particular pipeline
produces beyond the named outputs the caller asks for.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable, Optional

import apache_beam as beam
from apache_beam.io.textio import ReadFromText, WriteToText
from apache_beam.options.pipeline_options import StandardOptions

from beam_pipeline_toolkit.pipeline.aggregation import AggregateAndEmit, tag_origin
from beam_pipeline_toolkit.pipeline.parsing import ParseNormalize
from beam_pipeline_toolkit.pipeline.schema import PipelineSchema
from beam_pipeline_toolkit.pipeline.validation import Validate

NormalizeFn = Callable[[dict], dict]
ValidateFn = Callable[[dict], "tuple[bool, Optional[str]]"]
KeyFn = Callable[[dict], tuple]
BuildOutcomeFn = Callable[[tuple, "list[dict]"], "dict[str, Any]"]
PipelineBuilder = Callable[[beam.PCollection], "dict[str, beam.PCollection]"]


def build_pipeline(
    raw_messages: beam.PCollection,
    *,
    schema: PipelineSchema,
    validate_fn: ValidateFn,
    key_fn: KeyFn,
    build_outcome_fn: BuildOutcomeFn,
    normalize_fn: NormalizeFn = lambda record: record,
    record_kind_field: str = "event_type",
    enable_logging: bool = False,
) -> "dict[str, beam.PCollection]":
    """Wires the common transform graph onto a PCollection of raw JSON strings.

    Returns a dict with PCollections for ``metrics``, ``telemetry``,
    ``invalid_summary``, and ``unparseable`` (exposed for tests/debugging
    only). Callers are responsible for attaching sinks.

    ``enable_logging=True`` opts every stage into ``beam_pipeline_toolkit.log``
    (a ``TAG_STAGE_TIMING`` event per element/group, a ``TAG_EXECUTION_LOG``
    event on any unexpected exception) and adds ``"execution_log"`` and
    ``"stage_timing"`` PPCollections to the returned dict, using ``schema``
    itself as the log event schema (its ``allowed_stages`` must include
    ``"PARSE_NORMALIZE"``, ``"VALIDATE"``, and ``"AGGREGATE"`` -- see
    ``beam_pipeline_toolkit.pipeline.parsing.STAGE_PARSE_NORMALIZE`` etc.).
    Defaults to False: omitting it is the exact same behavior as before
    this feature existed.
    """
    log_schema = schema if enable_logging else None

    parsed = raw_messages | "ParseNormalize" >> ParseNormalize(
        metrics_namespace=schema.metrics_namespace, normalize_fn=normalize_fn, schema=log_schema
    )
    validated = parsed.parsed | "Validate" >> Validate(
        metrics_namespace=schema.metrics_namespace,
        validate_fn=validate_fn,
        record_kind_field=record_kind_field,
        schema=log_schema,
    )

    valid_tagged = validated.valid | "TagValid" >> beam.Map(tag_origin, "valid")
    invalid_tagged = validated.invalid | "TagInvalid" >> beam.Map(tag_origin, "invalid")
    flattened = (valid_tagged, invalid_tagged) | "FlattenForAggregation" >> beam.Flatten()

    outcomes = flattened | "AggregateAndEmit" >> AggregateAndEmit(
        metrics_namespace=schema.metrics_namespace,
        key_fn=key_fn,
        build_outcome_fn=build_outcome_fn,
        schema=log_schema,
    )

    result = {
        "metrics": outcomes.metrics,
        "telemetry": outcomes.telemetry,
        "invalid_summary": outcomes.invalid_summary,
        # Exposed for tests/debugging only, never written to a sink directly.
        "unparseable": parsed.unparseable,
    }
    if enable_logging:
        result["execution_log"] = (
            parsed.execution_log,
            validated.execution_log,
            outcomes.execution_log,
        ) | "FlattenExecutionLog" >> beam.Flatten()
        result["stage_timing"] = (
            parsed.stage_timing,
            validated.stage_timing,
            outcomes.stage_timing,
        ) | "FlattenStageTiming" >> beam.Flatten()
    return result


def _write_jsonl_sink(pcoll: beam.PCollection, path: Path, label: str) -> None:
    """Writes a PCollection of dicts to exactly one local file at ``path``.

    Uses num_shards=1 and an empty shard template so DirectRunner produces
    the exact filename the caller expects, with no shard suffix.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    stem = str(path.with_suffix(""))
    suffix = path.suffix
    (
        pcoll
        | f"{label}ToJson" >> beam.Map(lambda record: json.dumps(record, sort_keys=True))
        | f"{label}Write"
        >> WriteToText(
            file_path_prefix=stem,
            file_name_suffix=suffix,
            shard_name_template="",
            num_shards=1,
        )
    )


def run_local(
    *,
    input_jsonl: Path,
    output_dir: Path,
    pipeline_builder: PipelineBuilder,
    output_sinks: "dict[str, tuple[str, str]]",
) -> None:
    """Runs ``pipeline_builder`` locally with DirectRunner.

    Reads raw JSON lines from ``input_jsonl`` and writes each named
    output PCollection to ``output_dir/<filename>`` as JSONL, per
    ``output_sinks`` (``{output_key: (filename, label)}``). Never touches
    any cloud API, credential, or network resource.
    """
    # flags=[] is required: without it, PipelineOptions parses sys.argv,
    # which under pytest/uvicorn/etc. contains unrelated host-process args.
    pipeline_options = beam.options.pipeline_options.PipelineOptions(flags=[], runner="DirectRunner")
    pipeline_options.view_as(StandardOptions).streaming = False

    with beam.Pipeline(options=pipeline_options) as pipeline:
        raw_messages = pipeline | "ReadLocalEvents" >> ReadFromText(str(input_jsonl))
        outcomes = pipeline_builder(raw_messages)
        for output_key, (filename, label) in output_sinks.items():
            _write_jsonl_sink(outcomes[output_key], output_dir / filename, label)


def apply_streaming_window(pcoll: beam.PCollection, *, firing_delay_seconds: int = 20) -> beam.PCollection:
    """Windows a real streaming source so GroupByKey can actually fire.

    Uses the GlobalWindow with a one-shot processing-time trigger (fires
    once, ``firing_delay_seconds`` after the first element for a given
    key arrives) in ACCUMULATING mode -- appropriate for a source that
    publishes one bounded batch per run rather than a continuous stream
    needing safe late-data handling. For a true continuous stream, apply
    your own windowing instead of calling this helper.
    """
    from apache_beam.transforms import trigger
    from apache_beam.transforms.window import GlobalWindows

    return pcoll | "StreamingWindow" >> beam.WindowInto(
        GlobalWindows(),
        trigger=trigger.AfterProcessingTime(firing_delay_seconds),
        accumulation_mode=trigger.AccumulationMode.ACCUMULATING,
    )


def run_cloud(
    *,
    project: str,
    region: str,
    temp_location: str,
    staging_location: str,
    job_name: str,
    input_subscription: str,
    setup_file: str,
    pipeline_builder: PipelineBuilder,
    attach_sinks: "Callable[[dict[str, beam.PCollection]], None]",
    max_num_workers: int = 1,
    service_account_email: Optional[str] = None,
    allow_unsafe_triggers: bool = False,
) -> "dict[str, str]":
    """Submits a real, gated DataflowRunner streaming job.

    Only ever call this after your own cloud-gate check
    (``beam_pipeline_toolkit.safety.cloud_gate.assert_gates_open``) has
    already passed. Returns ``{"job_id": ..., "job_name": ...}``.

    ``job_name`` has no default -- every caller must supply one
    explicitly (see
    ``beam_pipeline_toolkit.controlplane.dataflow_submit.generate_job_name``
    for an optional helper). ``attach_sinks`` receives the dict returned
    by ``pipeline_builder`` and is responsible for wiring every output
    PCollection to its own sink (BigQuery/Pub/Sub/etc.) via
    ``beam_pipeline_toolkit.pipeline.sinks``.

    ``allow_unsafe_triggers`` defaults to False; set it to True only if
    you understand the implications of ``apply_streaming_window``'s
    one-shot trigger (Beam flags that pattern as "unsafe" by default
    because it does not handle late data the way a continuous streaming
    trigger would).
    """
    from apache_beam.io.gcp.pubsub import ReadFromPubSub

    options_kwargs = dict(
        flags=[],
        runner="DataflowRunner",
        project=project,
        region=region,
        temp_location=temp_location,
        staging_location=staging_location,
        setup_file=setup_file,
        max_num_workers=max_num_workers,
        job_name=job_name,
        allow_unsafe_triggers=allow_unsafe_triggers,
    )
    if service_account_email:
        options_kwargs["service_account_email"] = service_account_email
    pipeline_options = beam.options.pipeline_options.PipelineOptions(**options_kwargs)
    pipeline_options.view_as(StandardOptions).streaming = True

    pipeline = beam.Pipeline(options=pipeline_options)
    raw_messages = pipeline | "ReadFromPubSub" >> ReadFromPubSub(subscription=input_subscription)
    windowed = apply_streaming_window(raw_messages)
    outcomes = pipeline_builder(windowed)
    attach_sinks(outcomes)

    result = pipeline.run()
    return {"job_id": result.job_id(), "job_name": job_name}
