from unittest import mock

import pytest

from beam_pipeline_toolkit.log.dataflow_logs import (
    DataflowLogsUnavailable,
    _build_filter,
    _normalize_entry,
    get_dataflow_job_logs,
)


def test_build_filter_basic():
    f = _build_filter(job_id="job-1", min_severity=None, search_text=None)
    assert 'resource.type="dataflow_step"' in f
    assert 'resource.labels.job_id="job-1"' in f


def test_build_filter_with_severity_and_search():
    f = _build_filter(job_id="job-1", min_severity="WARNING", search_text='he said "hi"')
    assert "severity>=WARNING" in f
    assert 'textPayload:"he said \\"hi\\""' in f


def test_normalize_entry_text_payload():
    raw = {
        "insertId": "abc",
        "timestamp": "2026-01-01T00:00:00Z",
        "severity": "ERROR",
        "resource": {"labels": {"step_id": "Validate", "job_id": "job-1"}},
        "textPayload": "boom",
    }
    entry = _normalize_entry(raw)
    assert entry.message == "boom"
    assert entry.step == "Validate"
    assert entry.job_id == "job-1"
    assert entry.severity == "ERROR"


def test_normalize_entry_json_payload_message():
    raw = {"jsonPayload": {"message": "structured boom"}, "resource": {"labels": {}}}
    entry = _normalize_entry(raw)
    assert entry.message == "structured boom"


def test_normalize_entry_defaults_severity():
    raw = {"resource": {"labels": {}}}
    entry = _normalize_entry(raw)
    assert entry.severity == "DEFAULT"
    assert entry.message is None


def test_get_dataflow_job_logs_wraps_http_failure():
    with mock.patch(
        "beam_pipeline_toolkit.log.dataflow_logs._authorized_session"
    ) as mock_session:
        mock_session.return_value.post.side_effect = RuntimeError("network down")
        with pytest.raises(DataflowLogsUnavailable):
            get_dataflow_job_logs(project="p", job_id="j")


def test_get_dataflow_job_logs_parses_page():
    class FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {
                "entries": [
                    {
                        "insertId": "1",
                        "severity": "INFO",
                        "resource": {"labels": {"job_id": "j"}},
                        "textPayload": "hello",
                    }
                ],
                "nextPageToken": "token-2",
            }

    with mock.patch(
        "beam_pipeline_toolkit.log.dataflow_logs._authorized_session"
    ) as mock_session:
        mock_session.return_value.post.return_value = FakeResponse()
        page = get_dataflow_job_logs(project="p", job_id="j")
        assert len(page.entries) == 1
        assert page.entries[0].message == "hello"
        assert page.next_page_token == "token-2"
