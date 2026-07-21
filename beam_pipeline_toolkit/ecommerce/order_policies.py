"""Pluggable order-validity policy pattern.

Different reporting paths (a dbt model, a legacy admin controller, a new
pipeline) can disagree about which orders count as "valid" for revenue/
order-count purposes. Rather than picking one silently, model each
candidate rule as its own named policy and let the caller choose it
explicitly -- or run two policies over the same data to diagnose exactly
where and how they disagree.

Ship two illustrative generic policies; write your own for your actual
production business rules -- this module intentionally does not encode
any single company's specific filter logic (e.g. a particular
``deleted_at`` convention or return-status enum).
"""
from __future__ import annotations

from typing import Callable, Iterable

OrderValidityPolicy = Callable[[dict], bool]

CANCELLED_STATUSES = frozenset({"cancelled", "canceled"})
NON_ELIGIBLE_RETURN_STATUSES = frozenset({"returned", "refunded"})


def exclude_cancelled_and_returned(order: dict) -> bool:
    """A generic, common-sense default: an order counts unless it was
    cancelled or fully returned/refunded. Most e-commerce reporting
    agrees on at least this much; anything more specific (a deleted-at
    flag, a particular return-status enum, a user-eligibility marker) is
    your own business rule -- write your own policy function for it.
    """
    status = str(order.get("status", "")).lower()
    if status in CANCELLED_STATUSES:
        return False
    return_status = order.get("return_status")
    if return_status is not None and str(return_status).lower() in NON_ELIGIBLE_RETURN_STATUSES:
        return False
    return True


def accept_all_orders(order: dict) -> bool:
    """The trivial policy: every order counts. Useful as a baseline to
    diagnose how much a stricter policy actually excludes."""
    return True


def partition_by_policy(orders: Iterable[dict], policy: OrderValidityPolicy) -> "tuple[list[dict], list[dict]]":
    """Splits ``orders`` into ``(eligible, excluded)`` under ``policy``.

    A plain helper for ad hoc/offline use -- inside a Beam pipeline, apply
    ``policy`` directly inside your own ``build_outcome_fn`` instead (see
    ``beam_pipeline_toolkit.ecommerce.pipeline``).
    """
    eligible: "list[dict]" = []
    excluded: "list[dict]" = []
    for order in orders:
        (eligible if policy(order) else excluded).append(order)
    return eligible, excluded
