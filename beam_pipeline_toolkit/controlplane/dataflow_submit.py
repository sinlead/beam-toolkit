"""Generic Dataflow job submission: gate-check, then submit.

This module owns nothing about what pipeline you're submitting -- it
takes a ``submit_fn`` (typically a closure around
``beam_pipeline_toolkit.pipeline.main.run_cloud``, already bound to your
own ``pipeline_builder``/``attach_sinks``) and applies the
gate-check-then-submit pattern uniformly.
"""
from __future__ import annotations

import secrets
import time
from typing import Callable


class CloudSubmissionUnavailable(RuntimeError):
    """Raised when a Dataflow submission cannot proceed safely."""


def generate_job_name(prefix: str) -> str:
    """``<prefix>-<UTC timestamp>-<short random suffix>``, using only
    characters Dataflow job names allow (lowercase alphanumeric + hyphens).
    An optional convenience -- callers may build their own job name
    instead."""
    timestamp = time.strftime("%Y%m%dt%H%M%Sz", time.gmtime())
    suffix = secrets.token_hex(3)
    return f"{prefix}-{timestamp}-{suffix}"


def submit_job(*, gate_check: Callable[[], None], submit_fn: "Callable[[], dict[str, str]]") -> "dict[str, str]":
    """Runs ``gate_check`` (raises on failure), then calls ``submit_fn``
    and returns its result.

    ``submit_fn`` should be a zero-arg closure wrapping e.g.
    ``beam_pipeline_toolkit.pipeline.main.run_cloud(...)`` with all of
    your app's own configuration already bound. This centralizes the
    "never construct a real Dataflow job without the gate check passing
    first, and never leak library internals on failure" pattern -- it
    does not know or care what pipeline it is submitting.
    """
    gate_check()
    try:
        return submit_fn()
    except Exception as exc:  # noqa: BLE001 - never leak library internals to the API layer
        raise CloudSubmissionUnavailable("Could not submit the Dataflow job.") from exc
