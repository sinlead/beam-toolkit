"""Read-only Dataflow REST API evidence: job metadata + custom Beam counters.

Nothing here submits, cancels, drains, updates, or stops a job -- GET
requests only. Nothing here knows about BigQuery or any particular
counter namespace beyond what the caller asks for; pair this with your
own BigQuery-backed evidence code for a fuller picture, layering
BigQuery-backed metrics/run-events lookups on top of this module.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

from beam_pipeline_toolkit.controlplane.google_auth_client import CloudAccessError, get_authorized_session


class DataflowMetadataUnavailable(RuntimeError):
    """Raised when read-only Dataflow job metadata/metrics cannot be fetched."""


class ReadOnlyCloudAccessError(RuntimeError):
    """Raised when ADC/credential setup itself fails for a read-only call."""


@dataclass(frozen=True)
class DataflowJobSummary:
    """Read-only snapshot of one real Dataflow job's metadata."""

    job_name: str
    job_id_short: str
    region: str
    job_type: str
    runner_state: str
    create_time: Optional[str]
    current_state_time: Optional[str]
    requested_state: Optional[str]
    console_url: str


@dataclass(frozen=True)
class DataflowCounterValue:
    """One named custom Beam counter's value as read from the Dataflow API, if found."""

    name: str
    value: Optional[int]
    found: bool


def _authorized_session():
    """Return an ADC-authenticated session, wrapping auth failures as ``ReadOnlyCloudAccessError``."""
    try:
        return get_authorized_session()
    except CloudAccessError as exc:
        raise ReadOnlyCloudAccessError(str(exc)) from exc


def job_url(project: str, region: str, job_id: str, *, metrics: bool = False) -> str:
    """Return the Dataflow REST API URL for one job, or its ``/metrics`` sub-resource."""
    base = f"https://dataflow.googleapis.com/v1b3/projects/{project}/locations/{region}/jobs/{job_id}"
    return f"{base}/metrics" if metrics else base


def console_url(project: str, region: str, job_id: str) -> str:
    """Return the Cloud Console URL for one Dataflow job."""
    return f"https://console.cloud.google.com/dataflow/jobs/{region}/{job_id}?project={project}"


def get_dataflow_job_summary(
    *, project: str, region: str, job_id: str, job_name_fallback: Optional[str] = None
) -> DataflowJobSummary:
    """Fetches read-only job metadata for one job id."""
    session = _authorized_session()
    url = job_url(project, region, job_id)
    try:
        response = session.get(url, timeout=15)
        response.raise_for_status()
        raw = response.json()
    except Exception as exc:  # noqa: BLE001
        raise DataflowMetadataUnavailable("Could not fetch Dataflow job metadata.") from exc

    runner_state = str(raw.get("currentState", "")).replace("JOB_STATE_", "") or "UNKNOWN"
    short_id = job_id if len(job_id) <= 12 else f"{job_id[:12]}…"

    return DataflowJobSummary(
        job_name=raw.get("name", job_name_fallback or job_id),
        job_id_short=short_id,
        region=region,
        job_type=str(raw.get("type", "")).replace("JOB_TYPE_", "") or "UNKNOWN",
        runner_state=runner_state,
        create_time=raw.get("createTime"),
        current_state_time=raw.get("currentStateTime"),
        requested_state=raw.get("requestedState"),
        console_url=console_url(project, region, job_id),
    )


def is_job_running(*, project: str, region: str, job_id: str) -> bool:
    """True only if the job's real state is RUNNING."""
    try:
        summary = get_dataflow_job_summary(project=project, region=region, job_id=job_id)
    except DataflowMetadataUnavailable:
        return False
    return summary.runner_state == "RUNNING"


def extract_user_counter(metrics_json: "dict[str, Any]", name: str, *, namespace: Optional[str] = None) -> Optional[int]:
    """Extracts one named custom (user) Beam counter's scalar value from a
    Dataflow ``.../metrics`` API response, or ``None`` if not present."""
    for metric in metrics_json.get("metrics", []):
        metric_name = metric.get("name", {})
        if metric_name.get("origin") != "user":
            continue
        if metric_name.get("name") != name:
            continue
        if namespace is not None:
            context = metric_name.get("context", {})
            # Namespace key differs by Beam SDK/runner version -- check both.
            metric_namespace = context.get("namespace") or context.get("original_name", "")
            if metric_namespace and namespace not in str(metric_namespace):
                continue
        scalar = metric.get("scalar")
        if scalar is not None:
            return int(scalar)
    return None


def get_dataflow_job_metrics(
    *,
    project: str,
    region: str,
    job_id: str,
    expected_counter_names: "tuple[str, ...]",
    namespace: Optional[str] = None,
) -> "list[DataflowCounterValue]":
    """Fetches read-only custom Beam counters for one job id.

    Any name in ``expected_counter_names`` not found in the real response
    is reported with ``found=False`` -- never fabricated.
    """
    session = _authorized_session()
    url = job_url(project, region, job_id, metrics=True)
    try:
        response = session.get(url, timeout=15)
        response.raise_for_status()
        raw = response.json()
    except Exception as exc:  # noqa: BLE001
        raise DataflowMetadataUnavailable("Could not fetch Dataflow job metrics.") from exc

    counters = []
    for name in expected_counter_names:
        value = extract_user_counter(raw, name, namespace=namespace)
        counters.append(DataflowCounterValue(name=name, value=value, found=value is not None))
    return counters
