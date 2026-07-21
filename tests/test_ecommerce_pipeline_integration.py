import json

from beam_pipeline_toolkit.ecommerce.pipeline import build_ecommerce_pipeline
from beam_pipeline_toolkit.pipeline.main import run_local
from beam_pipeline_toolkit.pipeline.sinks import read_jsonl

EVENTS = [
    {"event_id": "e1", "run_id": "run-1", "event_type": "session", "shop_id": "shop-1",
     "event_time": "2026-07-19T00:00:00Z", "metric_date": "2026-07-19", "sequence": 1, "sessions_count": 100},
    {"event_id": "e2", "run_id": "run-1", "event_type": "customer", "shop_id": "shop-1",
     "event_time": "2026-07-19T00:00:00Z", "metric_date": "2026-07-19", "sequence": 2},
    {"event_id": "e3", "run_id": "run-1", "event_type": "order", "shop_id": "shop-1",
     "event_time": "2026-07-19T00:00:00Z", "metric_date": "2026-07-19", "sequence": 3,
     "total_price": "49.99", "status": "completed", "return_status": None},
    {"event_id": "e4", "run_id": "run-1", "event_type": "order", "shop_id": "shop-1",
     "event_time": "2026-07-19T00:00:00Z", "metric_date": "2026-07-19", "sequence": 4,
     "total_price": "10.00", "status": "cancelled", "return_status": None},
    {"event_id": "e5", "run_id": "run-1", "event_type": "session", "shop_id": "shop-1",
     "event_time": "2026-07-19T00:00:00Z", "metric_date": "2026-07-19", "sequence": 5, "sessions_count": 50},
    {"event_id": "e6", "run_id": "run-1", "event_type": "order", "shop_id": "shop-1",
     "event_time": "2026-07-19T00:00:00Z", "metric_date": "2026-07-19", "sequence": 6, "status": "completed"},
]


def _run(tmp_path, order_policy=None):
    input_file = tmp_path / "input.jsonl"
    with input_file.open("w", encoding="utf-8") as handle:
        for event in EVENTS:
            handle.write(json.dumps(event) + "\n")

    output_dir = tmp_path / "out"
    kwargs = {}
    if order_policy is not None:
        kwargs["order_policy"] = order_policy

    def pipeline_builder(raw_messages):
        return build_ecommerce_pipeline(raw_messages, **kwargs)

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
    return (
        read_jsonl(output_dir / "metrics.jsonl"),
        read_jsonl(output_dir / "telemetry.jsonl"),
        read_jsonl(output_dir / "invalid_summary.json"),
    )


def test_ecommerce_pipeline_default_policy(tmp_path):
    metrics, telemetry, invalid_summary = _run(tmp_path)

    assert len(metrics) == 1
    row = metrics[0]
    assert row["sessions_count"] == 100  # duplicate session deduped
    assert row["order_count"] == 1  # cancelled order excluded
    assert row["revenue"] == "49.99"
    assert row["average_order_value"] == "49.99"
    assert row["registered_members"] == 1
    assert row["invalid_record_count"] == 2  # 1 duplicate session + 1 structurally invalid order

    assert len(telemetry) == 4
    assert len(invalid_summary) == 1
    assert invalid_summary[0]["duplicate_session_day_count"] == 1
    assert invalid_summary[0]["structural_invalid_count"] == 1


def test_ecommerce_pipeline_accept_all_orders_policy_counts_the_cancelled_order_too(tmp_path):
    from beam_pipeline_toolkit.ecommerce.order_policies import accept_all_orders

    metrics, _telemetry, _invalid_summary = _run(tmp_path, order_policy=accept_all_orders)

    row = metrics[0]
    assert row["order_count"] == 2
    assert row["revenue"] == "59.99"
