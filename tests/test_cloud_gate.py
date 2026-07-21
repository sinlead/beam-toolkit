import pytest

from beam_pipeline_toolkit.safety.cloud_gate import CloudGateError, assert_gates_open


def test_all_flags_and_matching_confirmation_passes():
    assert_gates_open(
        flags={"--enable-cloud-mode": True, "--execute-cloud-pipeline": True},
        confirmation="I_CONFIRM",
        expected_confirmation="I_CONFIRM",
    )


def test_missing_flag_raises_and_names_it():
    with pytest.raises(CloudGateError, match="--execute-cloud-pipeline"):
        assert_gates_open(
            flags={"--enable-cloud-mode": True, "--execute-cloud-pipeline": False},
            confirmation="I_CONFIRM",
            expected_confirmation="I_CONFIRM",
        )


def test_wrong_confirmation_string_raises():
    with pytest.raises(CloudGateError):
        assert_gates_open(
            flags={"--enable-cloud-mode": True},
            confirmation="WRONG",
            expected_confirmation="I_CONFIRM",
        )


def test_no_confirmation_required_when_expected_confirmation_is_none():
    assert_gates_open(flags={"--enable-x": True, "--execute-x": True})


def test_arbitrary_number_of_flags_supported():
    with pytest.raises(CloudGateError, match="--gate-3"):
        assert_gates_open(flags={"--gate-1": True, "--gate-2": True, "--gate-3": False, "--gate-4": True})
