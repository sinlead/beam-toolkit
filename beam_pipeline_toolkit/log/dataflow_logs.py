"""Read-only Cloud Logging reader for a Dataflow job's own logs.

Dataflow's job-level and worker-level logs are Cloud Logging entries under
``resource.type="dataflow_step"`` -- every Dataflow log source (job
messages, worker harness, docker, kubelet, shuffler, autoscaling, system)
lives under this one resource type, distinguished by ``logName`` (see
``log_name`` on ``DataflowLogEntry``), so filtering only on
``resource.type`` + ``job_id`` (no ``logName`` restriction) already
captures every source -- nothing here narrows it further. This module
wraps GET-only calls to the Cloud Logging API (``entries:list``) to fetch
them -- nothing here writes, deletes, or configures a log sink, and
nothing here persists what it fetches; every call re-reads live from
Cloud Logging.

Pair this with ``beam_pipeline_toolkit.log.execution_log`` for your own
pipeline-level, guaranteed-sanitized event stream -- this module is a
thin pass-through of Dataflow's own raw log entries and does not redact
their content (the same content visible by clicking a step in the native
Dataflow console). If your pipeline ever processes real (non-synthetic)
data, treat these entries with the same caution you would the native
console: an uncaught exception's stack trace can embed the element that
caused it.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from beam_pipeline_toolkit.controlplane.google_auth_client import CloudAccessError, get_authorized_session

_ENTRIES_LIST_URL = "https://logging.googleapis.com/v2/entries:list"

#: Cloud Logging's own maximum page size for entries:list.
MAX_PAGE_SIZE = 1000

#: Safety cap on how many entries get_all_dataflow_job_logs will ever
#: auto-paginate through in one call, so a "fetch everything" request
#: during a live demo can never turn into an unbounded, slow loop.
_DEFAULT_MAX_ENTRIES = 5000


class DataflowLogsUnavailable(RuntimeError):
    """Raised when Cloud Logging entries for a Dataflow job cannot be fetched."""


class ReadOnlyCloudAccessError(RuntimeError):
    """Raised when ADC/credential setup itself fails for a read-only call."""


@dataclass(frozen=True)
class DataflowLogEntry:
    """One real Cloud Logging entry for a Dataflow job, full raw detail.

    Not leak-guarded (see module docstring) -- this is a deliberate,
    complete pass-through of Dataflow's own log content, the same
    content already visible in the native Dataflow console.
    """

    insert_id: Optional[str]
    timestamp: Optional[str]
    severity: str
    step: Optional[str]
    job_id: Optional[str]
    message: Optional[str]
    #: Short label parsed from the entry's full logName, e.g. "job-message",
    #: "worker", "harness", "docker", "kubelet", "shuffler", "system",
    #: "autoscaler" -- distinguishes which Dataflow log source this is.
    log_name: Optional[str]
    #: Every resource label on the entry (region, job_name, step_id, ...),
    #: not just the two this module also surfaces individually above.
    resource_labels: "dict[str, Any]" = field(default_factory=dict)
    #: The entry's full payload (textPayload, jsonPayload, or protoPayload)
    #: verbatim, for callers that need more than the extracted ``message``.
    raw_payload: "dict[str, Any] | str | None" = None


@dataclass(frozen=True)
class DataflowLogPage:
    """One page of real Dataflow log entries, plus a token for the next page if any."""

    entries: "list[DataflowLogEntry]"
    next_page_token: Optional[str]


def _authorized_session():
    """Return an ADC-authenticated session, wrapping auth failures as ``ReadOnlyCloudAccessError``."""
    try:
        return get_authorized_session()
    except CloudAccessError as exc:
        raise ReadOnlyCloudAccessError(str(exc)) from exc


def _build_filter(*, job_id: str, min_severity: Optional[str], search_text: Optional[str]) -> str:
    """Build a Cloud Logging filter string scoped to one Dataflow job's own logs."""
    clauses = [
        'resource.type="dataflow_step"',
        f'resource.labels.job_id="{job_id}"',
    ]
    if min_severity:
        clauses.append(f"severity>={min_severity}")
    if search_text:
        escaped = search_text.replace('"', '\\"')
        clauses.append(f'textPayload:"{escaped}"')
    return " AND ".join(clauses)


def _extract_message(raw: "dict[str, Any]") -> Optional[str]:
    """Extract a display string from whichever payload shape this entry carries."""
    if raw.get("textPayload"):
        return raw["textPayload"]
    json_payload = raw.get("jsonPayload")
    if json_payload:
        return json_payload.get("message") or str(json_payload)
    proto_payload = raw.get("protoPayload")
    if proto_payload:
        return proto_payload.get("status", {}).get("message") or str(proto_payload)
    return None


def _extract_raw_payload(raw: "dict[str, Any]") -> "dict[str, Any] | str | None":
    """Return whichever payload shape this entry carries, verbatim."""
    return raw.get("jsonPayload") or raw.get("protoPayload") or raw.get("textPayload")


def _parse_log_name(log_name: Optional[str]) -> Optional[str]:
    """Shorten a full logName (".../logs/dataflow.googleapis.com%2Fjob-message") to "job-message"."""
    if not log_name:
        return None
    tail = log_name.rsplit("/", 1)[-1]
    tail = tail.replace("dataflow.googleapis.com%2F", "")
    return tail or None


def _normalize_entry(raw: "dict[str, Any]") -> DataflowLogEntry:
    """Project one raw Cloud Logging entry down to a small, stable, but fully-detailed shape."""
    resource_labels = raw.get("resource", {}).get("labels", {})
    return DataflowLogEntry(
        insert_id=raw.get("insertId"),
        timestamp=raw.get("timestamp"),
        severity=raw.get("severity", "DEFAULT"),
        step=resource_labels.get("step_id"),
        job_id=resource_labels.get("job_id"),
        message=_extract_message(raw),
        log_name=_parse_log_name(raw.get("logName")),
        resource_labels=dict(resource_labels),
        raw_payload=_extract_raw_payload(raw),
    )


def get_dataflow_job_logs(
    *,
    project: str,
    job_id: str,
    page_size: int = 200,
    page_token: Optional[str] = None,
    min_severity: Optional[str] = None,
    search_text: Optional[str] = None,
) -> DataflowLogPage:
    """Fetches one page of real Cloud Logging entries for one Dataflow job.

    GET-only: nothing here writes, deletes, or configures a log sink.
    ``min_severity`` is a Cloud Logging severity name (e.g. ``"WARNING"``);
    entries at or above it are returned. ``search_text`` is matched via
    Cloud Logging's own substring filter against the entry's text payload.
    """
    session = _authorized_session()
    body = {
        "resourceNames": [f"projects/{project}"],
        "filter": _build_filter(job_id=job_id, min_severity=min_severity, search_text=search_text),
        "orderBy": "timestamp desc",
        "pageSize": page_size,
    }
    if page_token:
        body["pageToken"] = page_token
    try:
        response = session.post(_ENTRIES_LIST_URL, json=body, timeout=30)
        response.raise_for_status()
        raw = response.json()
    except Exception as exc:  # noqa: BLE001
        raise DataflowLogsUnavailable("Could not fetch Dataflow job logs.") from exc

    entries = [_normalize_entry(entry) for entry in raw.get("entries", [])]
    return DataflowLogPage(entries=entries, next_page_token=raw.get("nextPageToken"))


def get_all_dataflow_job_logs(
    *,
    project: str,
    job_id: str,
    min_severity: Optional[str] = None,
    search_text: Optional[str] = None,
    max_entries: int = _DEFAULT_MAX_ENTRIES,
) -> "list[DataflowLogEntry]":
    """Auto-paginates through every real Cloud Logging entry for one Dataflow job.

    "Every source" already means every ``logName`` under ``dataflow_step``
    (see module docstring) -- this just removes the page-size cap a caller
    would otherwise have to click through manually. Stops at
    ``max_entries`` (default 5000) so a demo can never turn into an
    unbounded, slow loop against a job with a very large log volume.
    """
    entries: "list[DataflowLogEntry]" = []
    page_token: Optional[str] = None
    while len(entries) < max_entries:
        page = get_dataflow_job_logs(
            project=project,
            job_id=job_id,
            page_size=MAX_PAGE_SIZE,
            page_token=page_token,
            min_severity=min_severity,
            search_text=search_text,
        )
        entries.extend(page.entries)
        if not page.next_page_token:
            break
        page_token = page.next_page_token
    return entries[:max_entries]
