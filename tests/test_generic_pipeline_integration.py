"""Proves beam_pipeline_toolkit.pipeline is genuinely generic by wiring a
pipeline whose business logic has nothing to do with e-commerce: it
"validates" that a widget count is non-negative and aggregates a total
per (run_id, warehouse_id) -- deliberately not sessions/orders/customers,
to demonstrate this is not secretly still x1-x6-shaped.
"""
import json

from beam_pipeline_toolkit.pipeline.main import build_pipeline, run_local
from beam_pipeline_toolkit.pipeline.schema import PipelineSchema
from beam_pipeline_toolkit.pipeline.sinks import read_jsonl

SCHEMA = PipelineSchema(
    metrics_namespace="widget_counter_test",
    allowed_stages=frozenset({"AGGREGATE"}),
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
    invalid = [r for r in records if r.get("_origin") == "invalid"]
    total_widgets = sum(r.get("widget_count", 0) for r in valid)

    from beam_pipeline_toolkit.pipeline.telemetry import build_telemetry_event

    telemetry = [
        build_telemetry_event(
            schema=SCHEMA, run_id=run_id, stage="AGGREGATE", record_kind=None,
            count_delta=len(valid), status="PASS", sequence=1,
        )
    ]
    return {
        "metrics": {"run_id": run_id, "warehouse_id": warehouse_id, "total_widgets": total_widgets},
        "telemetry": telemetry,
        "invalid_summary": {"run_id": run_id, "invalid_record_count": len(invalid)},
    }


def test_generic_pipeline_end_to_end(tmp_path):
    events = [
        {"run_id": "r1", "warehouse_id": "w1", "widget_count": 10},
        {"run_id": "r1", "warehouse_id": "w1", "widget_count": 5},
        {"run_id": "r1", "warehouse_id": "w1", "widget_count": -3},  # invalid
    ]
    input_file = tmp_path / "input.jsonl"
    with input_file.open("w", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event) + "\n")

    output_dir = tmp_path / "out"

    def pipeline_builder(raw_messages):
        return build_pipeline(
            raw_messages,
            schema=SCHEMA,
            validate_fn=_validate_widget_count,
            key_fn=_key_by_warehouse,
            build_outcome_fn=_build_outcome,
        )

    run_local(
        input_jsonl=input_file,
        output_dir=output_dir,
        pipeline_builder=pipeline_builder,
        output_sinks={
            "metrics": ("metrics.jsonl", "Metrics"),
            "telemetry": ("telemetry.jsonl", "Telemetry"),
            "invalid_summary": ("invalid_summary.json", "InvalidSummary"),
        },
    )

    metrics = read_jsonl(output_dir / "metrics.jsonl")
    invalid_summary = read_jsonl(output_dir / "invalid_summary.json")

    assert len(metrics) == 1
    assert metrics[0]["total_widgets"] == 15
    assert invalid_summary[0]["invalid_record_count"] == 1
