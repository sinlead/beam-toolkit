"""Requests cancellation of a real Dataflow job via the regional REST API.

Uses ``projects.locations.jobs.update`` with ``requestedState:
JOB_STATE_CANCELLED`` through an ADC-authenticated HTTP session -- never
a ``gcloud`` subprocess.
"""
from __future__ import annotations

from beam_pipeline_toolkit.controlplane.google_auth_client import CloudAccessError, get_authorized_session


class DataflowStopUnavailable(RuntimeError):
    """Raised when a cancellation request cannot be completed safely."""


def request_job_cancellation(*, project: str, job_id: str, region: str) -> str:
    """Requests JOB_STATE_CANCELLED for exactly one job id. Returns the
    Dataflow-reported state immediately after the request (typically
    JOB_STATE_CANCELLING -- cancellation is asynchronous)."""
    if not project:
        raise DataflowStopUnavailable("A GCP project id is required.")

    url = f"https://dataflow.googleapis.com/v1b3/projects/{project}/locations/{region}/jobs/{job_id}"
    try:
        session = get_authorized_session()
        response = session.put(url, json={"requestedState": "JOB_STATE_CANCELLED"}, timeout=15)
        response.raise_for_status()
        raw = response.json()
    except CloudAccessError as exc:
        raise DataflowStopUnavailable("Could not authenticate for cloud access.") from exc
    except Exception as exc:  # noqa: BLE001 - never leak library internals to the API layer
        raise DataflowStopUnavailable("Could not request Dataflow job cancellation.") from exc

    return str(raw.get("currentState", "")).replace("JOB_STATE_", "") or "UNKNOWN"
