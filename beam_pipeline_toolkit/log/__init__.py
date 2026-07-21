"""Generic, reusable logging surface for any Beam pipeline built on this toolkit.

``execution_log``: sanitized exception/lifecycle events per stage.
``stage_timing``: per-stage wall-clock duration events plus aggregation.
``dataflow_logs``: read-only reader for a Dataflow job's own Cloud Logging entries.
"""
from __future__ import annotations
