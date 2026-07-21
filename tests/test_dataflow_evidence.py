from beam_pipeline_toolkit.controlplane.dataflow_evidence import console_url, extract_user_counter, job_url


def test_job_url_and_metrics_url():
    assert job_url("proj", "us-central1", "job-1") == (
        "https://dataflow.googleapis.com/v1b3/projects/proj/locations/us-central1/jobs/job-1"
    )
    assert job_url("proj", "us-central1", "job-1", metrics=True) == (
        "https://dataflow.googleapis.com/v1b3/projects/proj/locations/us-central1/jobs/job-1/metrics"
    )


def test_console_url():
    assert console_url("proj", "us-central1", "job-1") == (
        "https://console.cloud.google.com/dataflow/jobs/us-central1/job-1?project=proj"
    )


def _metrics_response(name, namespace, scalar, origin="user"):
    return {
        "metrics": [
            {
                "name": {"origin": origin, "name": name, "context": {"namespace": namespace}},
                "scalar": scalar,
            }
        ]
    }


def test_extract_user_counter_finds_matching_counter():
    response = _metrics_response("orders_valid", "my_namespace", 42)
    assert extract_user_counter(response, "orders_valid", namespace="my_namespace") == 42


def test_extract_user_counter_returns_none_when_absent():
    response = _metrics_response("orders_valid", "my_namespace", 42)
    assert extract_user_counter(response, "unknown_counter") is None


def test_extract_user_counter_ignores_non_user_origin():
    response = _metrics_response("orders_valid", "my_namespace", 42, origin="system")
    assert extract_user_counter(response, "orders_valid") is None


def test_extract_user_counter_filters_by_namespace_when_given():
    response = _metrics_response("orders_valid", "other_namespace", 42)
    assert extract_user_counter(response, "orders_valid", namespace="my_namespace") is None
