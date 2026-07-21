import pytest

from beam_pipeline_toolkit.log.execution_log import (
    EVENT_TYPE_STAGE_EXCEPTION,
    SEVERITY_ERROR,
    build_execution_log_event,
    exception_event,
)
from beam_pipeline_toolkit.pipeline.schema import PipelineSchema
from beam_pipeline_toolkit.safety.leak_guard import SafetyViolation

SCHEMA = PipelineSchema(
    metrics_namespace="test_ns",
    allowed_stages=frozenset({"AGGREGATE"}),
    allowed_statuses=frozenset({"PASS"}),
)


def test_build_execution_log_event_shape():
    event = build_execution_log_event(
        schema=SCHEMA,
        run_id="run-1",
        stage="AGGREGATE",
        severity=SEVERITY_ERROR,
        event_type="CUSTOM",
        message="something happened",
    )
    assert event["run_id"] == "run-1"
    assert event["stage"] == "AGGREGATE"
    assert event["severity"] == SEVERITY_ERROR
    assert event["event_type"] == "CUSTOM"
    assert event["message"] == "something happened"
    assert "event_time" in event


def test_build_execution_log_event_rejects_unknown_stage():
    with pytest.raises(ValueError):
        build_execution_log_event(
            schema=SCHEMA,
            run_id="run-1",
            stage="NOT_A_REAL_STAGE",
            severity=SEVERITY_ERROR,
            event_type="CUSTOM",
            message="x",
        )


def test_build_execution_log_event_rejects_unknown_severity():
    with pytest.raises(ValueError):
        build_execution_log_event(
            schema=SCHEMA,
            run_id="run-1",
            stage="AGGREGATE",
            severity="NOT_A_SEVERITY",
            event_type="CUSTOM",
            message="x",
        )


def test_build_execution_log_event_runs_leak_guard():
    with pytest.raises(SafetyViolation):
        build_execution_log_event(
            schema=SCHEMA,
            run_id="run-1",
            stage="AGGREGATE",
            severity=SEVERITY_ERROR,
            event_type="CUSTOM",
            message="x",
            customer_email="leak@example.com",
        )


def test_exception_event_never_leaks_exception_string():
    secret_value = "super-secret-raw-record-12345"
    exc = ValueError(secret_value)
    event = exception_event(schema=SCHEMA, run_id="run-1", stage="AGGREGATE", exc=exc)
    assert secret_value not in event["message"]
    assert secret_value not in str(event)
    assert event["exception_type"] == "ValueError"
    assert event["event_type"] == EVENT_TYPE_STAGE_EXCEPTION
    assert event["severity"] == SEVERITY_ERROR


def test_exception_event_extra_context_flows_through():
    exc = KeyError("x")
    event = exception_event(
        schema=SCHEMA, run_id="run-1", stage="AGGREGATE", exc=exc, synthetic_shop_id=90001
    )
    assert event["synthetic_shop_id"] == 90001
