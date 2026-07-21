from beam_pipeline_toolkit.ecommerce.order_policies import (
    accept_all_orders,
    exclude_cancelled_and_returned,
    partition_by_policy,
)


def test_exclude_cancelled_and_returned_excludes_cancelled():
    assert exclude_cancelled_and_returned({"status": "cancelled"}) is False
    assert exclude_cancelled_and_returned({"status": "Cancelled"}) is False


def test_exclude_cancelled_and_returned_excludes_returned_and_refunded():
    assert exclude_cancelled_and_returned({"status": "completed", "return_status": "returned"}) is False
    assert exclude_cancelled_and_returned({"status": "completed", "return_status": "refunded"}) is False


def test_exclude_cancelled_and_returned_accepts_normal_order():
    assert exclude_cancelled_and_returned({"status": "completed", "return_status": None}) is True


def test_accept_all_orders_is_trivially_true():
    assert accept_all_orders({"status": "cancelled"}) is True


def test_partition_by_policy():
    orders = [{"status": "completed"}, {"status": "cancelled"}, {"status": "completed"}]
    eligible, excluded = partition_by_policy(orders, exclude_cancelled_and_returned)
    assert len(eligible) == 2
    assert len(excluded) == 1
