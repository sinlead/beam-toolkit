from decimal import Decimal

from beam_pipeline_toolkit.ecommerce.metrics import compute_daily_metrics


def test_compute_daily_metrics_typical_values():
    result = compute_daily_metrics(
        sessions_count=2400, order_count=43, revenue=Decimal("12061.50"), registered_members=6
    )
    assert result["sessions_count"] == 2400
    assert result["order_count"] == 43
    assert result["revenue"] == Decimal("12061.50")
    assert result["average_order_value"] == Decimal("280.50")
    assert result["conversion_rate"] == Decimal("0.0179166667")
    assert result["registered_members"] == 6


def test_compute_daily_metrics_handles_zero_orders_and_sessions():
    result = compute_daily_metrics(sessions_count=0, order_count=0, revenue=Decimal("0"), registered_members=0)
    assert result["average_order_value"] == Decimal("0.00")
    assert result["conversion_rate"] == Decimal("0")
