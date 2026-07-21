import time

import pytest

from beam_pipeline_toolkit.pipeline.schema import PipelineSchema
from beam_pipeline_toolkit.log.stage_timing import (
    STATUS_ERROR,
    STATUS_OK,
    StageTimer,
    build_stage_timing_event,
    summarize_stage_durations,
)
from beam_pipeline_toolkit.safety.leak_guard import SafetyViolation

SCHEMA = PipelineSchema(
    metrics_namespace="test_ns",
    allowed_stages=frozenset({"AGGREGATE", "PARSE_NORMALIZE"}),
    allowed_statuses=frozenset({"PASS"}),
)


def test_build_stage_timing_event_shape():
    event = build_stage_timing_event(
        schema=SCHEMA, run_id="run-1", stage="AGGREGATE", duration_ms=12.5
    )
    assert event["run_id"] == "run-1"
    assert event["stage"] == "AGGREGATE"
    assert event["duration_ms"] == 12.5
    assert event["element_count"] == 1
    assert event["status"] == STATUS_OK
    assert "event_time" in event


def test_build_stage_timing_event_rejects_unknown_stage():
    with pytest.raises(ValueError):
        build_stage_timing_event(
            schema=SCHEMA, run_id="run-1", stage="NOT_A_REAL_STAGE", duration_ms=1.0
        )


def test_build_stage_timing_event_rejects_unknown_status():
    with pytest.raises(ValueError):
        build_stage_timing_event(
            schema=SCHEMA, run_id="run-1", stage="AGGREGATE", duration_ms=1.0, status="NOT_A_STATUS"
        )


def test_build_stage_timing_event_runs_leak_guard():
    with pytest.raises(SafetyViolation):
        build_stage_timing_event(
            schema=SCHEMA,
            run_id="run-1",
            stage="AGGREGATE",
            duration_ms=1.0,
            customer_email="leak@example.com",
        )


def test_stage_timer_measures_positive_duration():
    with StageTimer() as timer:
        time.sleep(0.01)
    assert timer.duration_ms > 0


def test_stage_timer_build_event_uses_measured_duration():
    with StageTimer() as timer:
        time.sleep(0.01)
    event = timer.build_event(schema=SCHEMA, run_id="run-2", stage="PARSE_NORMALIZE")
    assert event["duration_ms"] == round(timer.duration_ms, 3)
    assert event["stage"] == "PARSE_NORMALIZE"
    assert event["status"] == STATUS_OK


def test_stage_timer_build_event_accepts_error_status_and_extra():
    with StageTimer() as timer:
        pass
    event = timer.build_event(
        schema=SCHEMA, run_id="run-3", stage="AGGREGATE", status=STATUS_ERROR, synthetic_shop_id=90001
    )
    assert event["status"] == STATUS_ERROR
    assert event["synthetic_shop_id"] == 90001


def test_summarize_stage_durations_aggregates_per_stage():
    events = [
        {"stage": "PARSE_NORMALIZE", "duration_ms": 10.0},
        {"stage": "PARSE_NORMALIZE", "duration_ms": 20.0},
        {"stage": "AGGREGATE", "duration_ms": 5.0},
    ]
    summary = summarize_stage_durations(events)
    assert summary[0]["stage"] == "PARSE_NORMALIZE"
    assert summary[0]["count"] == 2
    assert summary[0]["total_duration_ms"] == 30.0
    assert summary[0]["avg_duration_ms"] == 15.0
    assert summary[0]["min_duration_ms"] == 10.0
    assert summary[0]["max_duration_ms"] == 20.0
    assert summary[1]["stage"] == "AGGREGATE"
    assert summary[1]["total_duration_ms"] == 5.0


def test_summarize_stage_durations_sorted_by_total_descending():
    events = [
        {"stage": "SMALL", "duration_ms": 1.0},
        {"stage": "BIG", "duration_ms": 100.0},
    ]
    summary = summarize_stage_durations(events)
    assert [row["stage"] for row in summary] == ["BIG", "SMALL"]


def test_summarize_stage_durations_empty_input():
    assert summarize_stage_durations([]) == []
