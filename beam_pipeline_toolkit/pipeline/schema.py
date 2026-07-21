"""Generic pipeline schema: the contract between parsing, validation,
aggregation, and telemetry stages.

A caller constructs one ``PipelineSchema`` instance describing their
pipeline's telemetry vocabulary and passes it through wherever a stage
needs it; nothing in this package hardcodes stage names or status values.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class PipelineSchema:
    """Caller-supplied contract for one Beam pipeline.

    ``metrics_namespace``: Beam metrics namespace for every counter this
        pipeline emits.
    ``allowed_stages`` / ``allowed_statuses``: closed sets of telemetry
        stage/status strings this pipeline is allowed to report --
        ``build_telemetry_event`` rejects anything outside these sets, so
        a typo fails loudly instead of silently producing an unrecognized
        value downstream.
    """

    metrics_namespace: str
    allowed_stages: "frozenset[str]"
    allowed_statuses: "frozenset[str]"
