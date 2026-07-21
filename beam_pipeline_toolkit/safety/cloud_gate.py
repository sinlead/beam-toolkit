"""Generic "require explicit confirmation before any real cloud action" gate.

Any code path that would construct a real cloud client (Pub/Sub, BigQuery,
Dataflow, or otherwise) should call :func:`assert_gates_open` immediately
before constructing that client -- not earlier, not "close enough."
"""
from __future__ import annotations

from typing import Optional


class CloudGateError(RuntimeError):
    """Raised when cloud-resource-building code is invoked without every
    required gate open."""


def assert_gates_open(
    *,
    flags: "dict[str, bool]",
    confirmation: Optional[str] = None,
    expected_confirmation: Optional[str] = None,
    confirmation_flag_name: str = "--confirm-execution",
) -> None:
    """Raise :class:`CloudGateError` unless every flag in ``flags`` is
    True, and (if ``expected_confirmation`` is given) ``confirmation``
    exactly equals it.

    ``flags`` maps a human-readable flag name (e.g. ``"--enable-cloud-mode"``)
    to its current boolean value -- pass as many as your app needs, there
    is no fixed count (a two-flag "--enable-X + --execute-X" convention
    and a three-gate "+ exact confirmation string" convention both fit
    this same function). This is the single choke point every
    cloud-resource-building code path (a Pub/Sub client, a BigQuery
    client, a Dataflow submission) must call before constructing any
    client or transform.
    """
    missing = [name for name, is_open in flags.items() if not is_open]
    if expected_confirmation is not None and confirmation != expected_confirmation:
        missing.append(f"{confirmation_flag_name} {expected_confirmation}")
    if missing:
        raise CloudGateError(
            "Refusing to build any cloud resource. Missing/invalid gate(s): " + ", ".join(missing)
        )
