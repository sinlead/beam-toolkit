"""Generic e-commerce structural validation helpers.

``build_validate_fn`` returns a ``validate_fn`` compatible with
``beam_pipeline_toolkit.pipeline.validation.Validate`` -- structural/
range checks only. Duplicate-session-day detection needs a grouped view
of events sharing a key, so it belongs in your own ``build_outcome_fn``
instead (see ``deduplicate_sessions`` below).
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Callable, Optional

REASON_MISSING_FIELD = "MISSING_FIELD"
REASON_INVALID_DATE = "INVALID_DATE"
REASON_INVALID_SESSION_COUNT = "INVALID_SESSION_COUNT"
REASON_INVALID_AMOUNT = "INVALID_AMOUNT"
REASON_DUPLICATE_SESSION_DAY = "DUPLICATE_SESSION_DAY"


def build_validate_fn(
    *, required_fields: "tuple[str, ...]", date_field: str = "metric_date"
) -> "Callable[[dict], tuple[bool, Optional[str]]]":
    """Builds a ``validate_fn`` checking required fields, a valid ISO
    date, and e-commerce-specific range checks for session/order records.
    """

    def validate_event(event: dict) -> "tuple[bool, Optional[str]]":
        """Check required fields, date validity, and session/order range rules."""
        for field in required_fields:
            if field not in event or event[field] is None:
                return False, REASON_MISSING_FIELD

        try:
            date.fromisoformat(event[date_field])
        except (ValueError, TypeError, KeyError):
            return False, REASON_INVALID_DATE

        if event.get("event_type") == "session":
            session_count = event.get("sessions_count")
            if session_count is None or session_count < 0:
                return False, REASON_INVALID_SESSION_COUNT

        if event.get("event_type") == "order":
            amount = event.get("total_price")
            if amount is None:
                return False, REASON_INVALID_AMOUNT
            try:
                Decimal(str(amount))
            except InvalidOperation:
                return False, REASON_INVALID_AMOUNT

        return True, None

    return validate_event


def deduplicate_sessions(sessions: "list[dict]", *, sequence_field: str = "sequence") -> "tuple[list[dict], int]":
    """Keeps exactly the first session record (ordered by
    ``sequence_field``) among duplicates for the same key, returning
    ``(kept, duplicate_count)``. Duplicate detection needs the full
    grouped-by-key list, so call this from inside your own
    ``build_outcome_fn``, not from ``validate_fn``.
    """
    ordered = sorted(sessions, key=lambda record: record.get(sequence_field, 0))
    kept = ordered[:1]
    duplicates = ordered[1:]
    return kept, len(duplicates)
