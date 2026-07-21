"""Generic e-commerce daily metric computation.

Pure functions, Decimal-safe money math. No pipeline/Beam dependency --
call this from inside your own ``build_outcome_fn``.
"""
from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal
from typing import Any

_CONVERSION_RATE_QUANT = Decimal("0.0000000001")  # 10 decimal places
_MONEY_QUANT = Decimal("0.01")


def compute_daily_metrics(
    *,
    sessions_count: int,
    order_count: int,
    revenue: Decimal,
    registered_members: int,
) -> "dict[str, Any]":
    """- average_order_value = revenue / order_count where order_count > 0, else 0
    - conversion_rate = order_count / sessions_count where sessions_count > 0, else 0
    """
    if order_count > 0:
        average_order_value = (revenue / Decimal(order_count)).quantize(_MONEY_QUANT, rounding=ROUND_HALF_UP)
    else:
        average_order_value = Decimal("0.00")

    if sessions_count > 0:
        conversion_rate = (Decimal(order_count) / Decimal(sessions_count)).quantize(
            _CONVERSION_RATE_QUANT, rounding=ROUND_HALF_UP
        )
    else:
        conversion_rate = Decimal("0")

    return {
        "sessions_count": sessions_count,
        "conversion_rate": conversion_rate,
        "order_count": order_count,
        "average_order_value": average_order_value,
        "revenue": revenue.quantize(_MONEY_QUANT, rounding=ROUND_HALF_UP),
        "registered_members": registered_members,
    }
