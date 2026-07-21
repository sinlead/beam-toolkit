"""Sinks for local (DirectRunner) and cloud (DataflowRunner) modes.

Local sinks are plain JSONL file writers and are always safe to use.
Cloud sinks are gated: each cloud-sink builder takes a ``gate_check``
zero-arg callable (raise unless required cloud gates are open -- see
``beam_pipeline_toolkit.safety.cloud_gate.assert_gates_open``) and calls
it before constructing anything.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable, Iterable

from beam_pipeline_toolkit.safety.leak_guard import assert_safe


def write_jsonl(path: Path, records: "Iterable[dict[str, Any]]") -> int:
    """Write sanitized records to a local JSONL file. Returns record count."""
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", encoding="utf-8") as handle:
        for record in records:
            assert_safe(record)
            handle.write(json.dumps(record, sort_keys=True))
            handle.write("\n")
            count += 1
    return count


def read_jsonl(path: Path) -> "list[dict[str, Any]]":
    """Read a local JSONL file into a list of dicts."""
    records: "list[dict[str, Any]]" = []
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return records


def build_cloud_pubsub_sink(*, topic: str, gate_check: Callable[[], None]):
    """Build a ``WriteToPubSub`` transform. ``gate_check`` must raise
    unless all required cloud gates are open."""
    gate_check()
    from apache_beam.io.gcp.pubsub import WriteToPubSub

    return WriteToPubSub(topic=topic)


def build_cloud_bigquery_sink(*, table: str, gate_check: Callable[[], None]):
    """Build a ``WriteToBigQuery`` transform, append-only, and never
    auto-creating the table (``create_disposition=CREATE_NEVER``) -- the
    table must already exist via your own schema-management process.
    ``gate_check`` must raise unless all required cloud gates are open."""
    gate_check()
    from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery

    return WriteToBigQuery(
        table=table,
        write_disposition=BigQueryDisposition.WRITE_APPEND,
        create_disposition=BigQueryDisposition.CREATE_NEVER,
    )
