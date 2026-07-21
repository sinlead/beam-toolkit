import pytest

from beam_pipeline_toolkit.safety.leak_guard import LeakGuard, SafetyViolation, assert_safe, is_safe


def test_default_guard_accepts_aggregate_only_data():
    assert_safe({"run_id": "r1", "order_count": 5, "revenue": "10.00"})


@pytest.mark.parametrize("bad_key", ["email", "customer_email", "phone_number", "auth_token", "raw_payload"])
def test_default_guard_rejects_forbidden_substrings(bad_key):
    with pytest.raises(SafetyViolation):
        assert_safe({bad_key: "value"})


def test_default_guard_walks_nested_lists_and_dicts():
    assert is_safe({"items": [{"count": 1}, {"count": 2}]})
    assert not is_safe({"items": [{"count": 1}, {"customer_email": "x@example.com"}]})


def test_custom_guard_can_narrow_and_extend_the_default_list():
    guard = LeakGuard(forbidden_substrings=("internal_only",), allowed_key_exceptions=("job_name",))
    assert guard.is_safe({"job_name": "my-job", "email": "still-allowed-by-this-guard@example.com"})
    assert not guard.is_safe({"internal_only_field": "x"})


def test_allowed_key_exceptions_are_exact_match_not_substring():
    guard = LeakGuard(allowed_key_exceptions=("name",))
    assert guard.is_safe({"name": "ok"})
    assert not guard.is_safe({"full_name": "still forbidden, substring match wins over near-miss exception"})
