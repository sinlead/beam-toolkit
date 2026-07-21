"""Proves the toolkit's opt-in execution-log/stage-timing wiring (see
beam_pipeline_toolkit.pipeline.parsing/validation/aggregation +
beam_pipeline_toolkit.pipeline.main.build_pipeline's enable_logging flag)
using the same deliberately non-e-commerce "widget count" business logic
as test_generic_pipeline_integration.py, to prove this is a generic
pipeline capability, not something tied to any one domain.
"""
from __future__ import annotations

import json
from unittest import mock

import pytest
from apache_beam.pvalue import TaggedOutput

from beam_pipeline_toolkit.log.execution_log import TAG_EXECUTION_LOG
from beam_pipeline_toolkit.log.stage_timing import TAG_STAGE_TIMING
from beam_pipeline_toolkit.pipeline.aggregation import STAGE_AGGREGATE, AggregateAndEmit, BuildOutcomeDoFn
from beam_pipeline_toolkit.pipeline.main import build_pipeline, run_local
from beam_pipeline_toolkit.pipeline.parsing import STAGE_PARSE_NORMALIZE, ParseNormalize, ParseNormalizeDoFn
from beam_pipeline_toolkit.pipeline.schema import PipelineSchema
from beam_pipeline_toolkit.pipeline.sinks import read_jsonl
from beam_pipeline_toolkit.pipeline.validation import STAGE_VALIDATE, Validate, ValidateDoFn

SCHEMA = PipelineSchema(
    metrics_namespace="widget_counter_logging_test",
    allowed_stages=frozenset({STAGE_PARSE_NORMALIZE, STAGE_VALIDATE, STAGE_AGGREGATE}),
    allowed_statuses=frozenset({"PASS"}),
)


def _validate_widget_count(event: dict) -> "tuple[bool, str | None]":
    if event.get("widget_count", -1) < 0:
        return False, "NEGATIVE_WIDGET_COUNT"
    return True, None


def _key_by_warehouse(event: dict) -> tuple:
    return (event.get("run_id"), event.get("warehouse_id"))


def _build_outcome(key, records):
    run_id, warehouse_id = key
    valid = [r for r in records if r.get("_origin") == "valid"]
    total_widgets = sum(r.get("widget_count", 0) for r in valid)
    return {
        "metrics": {"run_id": run_id, "warehouse_id": warehouse_id, "total_widgets": total_widgets},
        "telemetry": [],
        "invalid_summary": None,
    }


def _drain_expecting_reraise(gen, expected_exception_type):
    outputs = []
    with pytest.raises(expected_exception_type):
        for output in gen:
            outputs.append(output)
    return outputs


# --- ParseNormalizeDoFn -------------------------------------------------


def test_parse_normalize_omits_log_tags_when_schema_is_none():
    dofn = ParseNormalizeDoFn(metrics_namespace="ns")
    outputs = list(dofn.process(json.dumps({"run_id": "r1", "widget_count": 3})))
    assert outputs == [{"run_id": "r1", "widget_count": 3}]


def test_parse_normalize_emits_stage_timing_when_schema_given():
    dofn = ParseNormalizeDoFn(metrics_namespace="ns", schema=SCHEMA)
    outputs = list(dofn.process(json.dumps({"run_id": "r1", "widget_count": 3})))
    timing = [o for o in outputs if isinstance(o, TaggedOutput) and o.tag == TAG_STAGE_TIMING]
    assert len(timing) == 1
    assert timing[0].value["stage"] == STAGE_PARSE_NORMALIZE
    assert timing[0].value["run_id"] == "r1"
    assert timing[0].value["duration_ms"] >= 0


def test_parse_normalize_execution_log_on_unexpected_exception():
    dofn = ParseNormalizeDoFn(
        metrics_namespace="ns", schema=SCHEMA, normalize_fn=mock.Mock(side_effect=RuntimeError("boom"))
    )
    outputs = _drain_expecting_reraise(
        dofn.process(json.dumps({"run_id": "r1", "widget_count": 3})), RuntimeError
    )
    assert len(outputs) == 1
    assert outputs[0].tag == TAG_EXECUTION_LOG
    assert outputs[0].value["stage"] == STAGE_PARSE_NORMALIZE
    assert outputs[0].value["exception_type"] == "RuntimeError"


def test_parse_normalize_transform_registers_log_tags_only_when_enabled():
    assert ParseNormalize(metrics_namespace="ns")._schema is None
    enabled = ParseNormalize(metrics_namespace="ns", schema=SCHEMA)
    assert enabled._schema is SCHEMA


# --- ValidateDoFn --------------------------------------------------------


def test_validate_omits_log_tags_when_schema_is_none():
    dofn = ValidateDoFn(metrics_namespace="ns", validate_fn=_validate_widget_count)
    outputs = list(dofn.process({"run_id": "r1", "widget_count": 3}))
    assert outputs == [{"run_id": "r1", "widget_count": 3}]


def test_validate_emits_stage_timing_when_schema_given():
    dofn = ValidateDoFn(metrics_namespace="ns", validate_fn=_validate_widget_count, schema=SCHEMA)
    outputs = list(dofn.process({"run_id": "r1", "widget_count": 3}))
    timing = [o for o in outputs if isinstance(o, TaggedOutput) and o.tag == TAG_STAGE_TIMING]
    assert len(timing) == 1
    assert timing[0].value["stage"] == STAGE_VALIDATE


def test_validate_execution_log_on_unexpected_exception():
    dofn = ValidateDoFn(
        metrics_namespace="ns",
        validate_fn=mock.Mock(side_effect=TypeError("boom")),
        schema=SCHEMA,
    )
    outputs = _drain_expecting_reraise(dofn.process({"run_id": "r1"}), TypeError)
    assert len(outputs) == 1
    assert outputs[0].tag == TAG_EXECUTION_LOG
    assert outputs[0].value["stage"] == STAGE_VALIDATE
    assert outputs[0].value["exception_type"] == "TypeError"


def test_validate_transform_registers_log_tags_only_when_enabled():
    assert Validate(metrics_namespace="ns", validate_fn=_validate_widget_count)._schema is None
    enabled = Validate(metrics_namespace="ns", validate_fn=_validate_widget_count, schema=SCHEMA)
    assert enabled._schema is SCHEMA


# --- BuildOutcomeDoFn -----------------------------------------------------


def test_build_outcome_omits_log_tags_when_schema_is_none():
    dofn = BuildOutcomeDoFn(metrics_namespace="ns", build_outcome_fn=_build_outcome)
    keyed_group = (("r1", "w1"), [{"_origin": "valid", "widget_count": 5}])
    outputs = list(dofn.process(keyed_group))
    assert len(outputs) == 1
    assert outputs[0].tag == "metrics"


def test_build_outcome_emits_stage_timing_when_schema_given():
    dofn = BuildOutcomeDoFn(metrics_namespace="ns", build_outcome_fn=_build_outcome, schema=SCHEMA)
    keyed_group = (("r1", "w1"), [{"_origin": "valid", "widget_count": 5, "run_id": "r1"}])
    outputs = list(dofn.process(keyed_group))
    timing = [o for o in outputs if o.tag == TAG_STAGE_TIMING]
    assert len(timing) == 1
    assert timing[0].value["stage"] == STAGE_AGGREGATE
    assert timing[0].value["run_id"] == "r1"
    assert timing[0].value["element_count"] == 1


def test_build_outcome_execution_log_on_unexpected_exception():
    dofn = BuildOutcomeDoFn(
        metrics_namespace="ns", build_outcome_fn=mock.Mock(side_effect=ValueError("boom")), schema=SCHEMA
    )
    keyed_group = (("r1", "w1"), [{"_origin": "valid", "widget_count": 5, "run_id": "r1"}])
    outputs = _drain_expecting_reraise(dofn.process(keyed_group), ValueError)
    assert len(outputs) == 1
    assert outputs[0].tag == TAG_EXECUTION_LOG
    assert outputs[0].value["stage"] == STAGE_AGGREGATE
    assert outputs[0].value["run_id"] == "r1"


def test_aggregate_and_emit_transform_registers_log_tags_only_when_enabled():
    assert AggregateAndEmit(
        metrics_namespace="ns", key_fn=_key_by_warehouse, build_outcome_fn=_build_outcome
    )._schema is None
    enabled = AggregateAndEmit(
        metrics_namespace="ns", key_fn=_key_by_warehouse, build_outcome_fn=_build_outcome, schema=SCHEMA
    )
    assert enabled._schema is SCHEMA


# --- build_pipeline(enable_logging=...) end-to-end -----------------------


def _pipeline_builder(enable_logging: bool):
    def build(raw_messages):
        return build_pipeline(
            raw_messages,
            schema=SCHEMA,
            validate_fn=_validate_widget_count,
            key_fn=_key_by_warehouse,
            build_outcome_fn=_build_outcome,
            enable_logging=enable_logging,
        )

    return build


def _write_events(path, events):
    with path.open("w", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event) + "\n")


def test_build_pipeline_disabled_by_default_has_no_log_outputs(tmp_path):
    input_file = tmp_path / "input.jsonl"
    _write_events(input_file, [{"run_id": "r1", "warehouse_id": "w1", "widget_count": 10}])
    output_dir = tmp_path / "out"

    run_local(
        input_jsonl=input_file,
        output_dir=output_dir,
        pipeline_builder=_pipeline_builder(enable_logging=False),
        output_sinks={"metrics": ("metrics.jsonl", "Metrics")},
    )

    assert read_jsonl(output_dir / "metrics.jsonl")[0]["total_widgets"] == 10
    assert not (output_dir / "execution_log.jsonl").exists()
    assert not (output_dir / "stage_timing.jsonl").exists()


def test_build_pipeline_enable_logging_produces_stage_timing_for_every_stage(tmp_path):
    input_file = tmp_path / "input.jsonl"
    _write_events(input_file, [{"run_id": "r1", "warehouse_id": "w1", "widget_count": 10}])
    output_dir = tmp_path / "out"

    run_local(
        input_jsonl=input_file,
        output_dir=output_dir,
        pipeline_builder=_pipeline_builder(enable_logging=True),
        output_sinks={
            "metrics": ("metrics.jsonl", "Metrics"),
            "execution_log": ("execution_log.jsonl", "ExecutionLog"),
            "stage_timing": ("stage_timing.jsonl", "StageTiming"),
        },
    )

    stage_timing = read_jsonl(output_dir / "stage_timing.jsonl")
    stages_seen = {event["stage"] for event in stage_timing}
    assert stages_seen == {STAGE_PARSE_NORMALIZE, STAGE_VALIDATE, STAGE_AGGREGATE}
    assert all(event["run_id"] == "r1" for event in stage_timing)

    execution_log = read_jsonl(output_dir / "execution_log.jsonl")
    assert execution_log == []  # nothing raised
