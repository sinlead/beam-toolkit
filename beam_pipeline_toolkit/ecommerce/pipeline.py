"""A complete, ready-to-adapt e-commerce pipeline built from the generic
core (``beam_pipeline_toolkit.pipeline``) plus this package's schemas,
metrics, and order-validity policy.

This is a worked example wired all the way through: parse -> validate ->
tag origin -> key by ``(run_id, shop_id, metric_date)`` -> aggregate into
one semantic ``DailyMetricRow``-shaped row per group, plus sanitized
telemetry and an invalid-record summary. Copy this module into your own
app and swap in your real field names/business rules, or import
``build_ecommerce_pipeline`` directly if this shape already fits.
"""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Callable, Optional

import apache_beam as beam

from beam_pipeline_toolkit.ecommerce.metrics import compute_daily_metrics
from beam_pipeline_toolkit.ecommerce.order_policies import OrderValidityPolicy, exclude_cancelled_and_returned
from beam_pipeline_toolkit.ecommerce.validation import (
    REASON_DUPLICATE_SESSION_DAY,
    build_validate_fn,
    deduplicate_sessions,
)
from beam_pipeline_toolkit.pipeline.aggregation import AggregateAndEmit, tag_origin
from beam_pipeline_toolkit.pipeline.metrics import serialize_metric_row
from beam_pipeline_toolkit.pipeline.parsing import ParseNormalize
from beam_pipeline_toolkit.pipeline.schema import PipelineSchema
from beam_pipeline_toolkit.pipeline.telemetry import build_telemetry_event
from beam_pipeline_toolkit.pipeline.validation import Validate

DEFAULT_REQUIRED_FIELDS = (
    "event_id",
    "run_id",
    "event_type",
    "shop_id",
    "event_time",
    "metric_date",
    "sequence",
)

ORIGIN_SESSION = "session"
ORIGIN_CUSTOMER = "customer"
ORIGIN_INVALID_STRUCTURAL = "invalid_structural"

STAGE_SOURCE_READ = "SOURCE_READ"
STAGE_VALIDATE = "VALIDATE"
STAGE_FILTER = "FILTER"
STAGE_AGGREGATE = "AGGREGATE"

STATUS_PASS = "PASS"
STATUS_WARNING = "WARNING"
STATUS_COMPLETED = "COMPLETED"

DEFAULT_ALLOWED_STAGES = frozenset({STAGE_SOURCE_READ, STAGE_VALIDATE, STAGE_FILTER, STAGE_AGGREGATE})
DEFAULT_ALLOWED_STATUSES = frozenset({STATUS_PASS, STATUS_WARNING, STATUS_COMPLETED})


def default_schema(metrics_namespace: str = "ecommerce_pipeline") -> PipelineSchema:
    """Return the default e-commerce ``PipelineSchema`` with this module's stage/status vocabulary."""
    return PipelineSchema(
        metrics_namespace=metrics_namespace,
        allowed_stages=DEFAULT_ALLOWED_STAGES,
        allowed_statuses=DEFAULT_ALLOWED_STATUSES,
    )


def _key_by_shop_date(event: dict) -> tuple:
    """Group-by key: one group per (run_id, shop_id, metric_date)."""
    return (event.get("run_id", "UNKNOWN"), event.get("shop_id", "UNKNOWN"), event.get("metric_date", "UNKNOWN"))


def _origin_for(event: dict) -> str:
    """Classify a valid event as session/customer/order for downstream grouping."""
    event_type = event.get("event_type")
    if event_type == "session":
        return ORIGIN_SESSION
    if event_type == "customer":
        return ORIGIN_CUSTOMER
    return "order"  # further split into eligible/excluded inside build_outcome_fn, by order_policy


def build_outcome_fn_factory(
    *, schema: PipelineSchema, order_policy: OrderValidityPolicy = exclude_cancelled_and_returned
) -> "Callable[[tuple, list[dict]], dict[str, Any]]":
    """Returns a ``build_outcome_fn`` compatible with
    ``beam_pipeline_toolkit.pipeline.aggregation.AggregateAndEmit`` that
    computes one ``DailyMetricRow``-shaped metric row, a sanitized
    telemetry timeline, and an invalid-record summary for one
    ``(run_id, shop_id, metric_date)`` group -- using ``order_policy`` to
    decide which orders count toward revenue/order_count.
    """

    def build_outcome(key: tuple, records: "list[dict]") -> "dict[str, Any]":
        """Compute the metric row, telemetry timeline, and invalid summary for one group."""
        run_id, shop_id, metric_date = key

        sessions = [r for r in records if r.get("_origin") == ORIGIN_SESSION]
        customers = [r for r in records if r.get("_origin") == ORIGIN_CUSTOMER]
        orders = [r for r in records if r.get("event_type") == "order" and r.get("_origin") != ORIGIN_INVALID_STRUCTURAL]
        invalid_structural = [r for r in records if r.get("_origin") == ORIGIN_INVALID_STRUCTURAL]

        kept_sessions, duplicate_count = deduplicate_sessions(sessions)
        orders_eligible = [o for o in orders if order_policy(o)]
        orders_excluded = [o for o in orders if not order_policy(o)]

        sessions_count = sum(int(s.get("sessions_count") or 0) for s in kept_sessions)
        registered_members = len(customers)
        order_count = len(orders_eligible)
        # str() first: Decimal(float) would bake in binary floating-point error.
        revenue = sum((Decimal(str(o["total_price"])) for o in orders_eligible), Decimal("0"))

        invalid_record_count = duplicate_count + len(invalid_structural)

        computed = compute_daily_metrics(
            sessions_count=sessions_count,
            order_count=order_count,
            revenue=revenue,
            registered_members=registered_members,
        )

        metric_row = serialize_metric_row(
            {
                "run_id": run_id,
                "shop_id": shop_id,
                "metric_date": metric_date,
                **computed,
                "invalid_record_count": invalid_record_count,
                "processed_at": datetime.now(timezone.utc).isoformat(),
            }
        )

        total_records = len(records)
        telemetry = [
            build_telemetry_event(
                schema=schema,
                run_id=run_id,
                stage=STAGE_SOURCE_READ,
                record_kind=None,
                count_delta=total_records,
                status=STATUS_PASS,
                sequence=1,
            ),
            build_telemetry_event(
                schema=schema,
                run_id=run_id,
                stage=STAGE_VALIDATE,
                record_kind="session" if duplicate_count else None,
                count_delta=total_records - len(invalid_structural),
                status=STATUS_WARNING if invalid_record_count else STATUS_PASS,
                reason_code=REASON_DUPLICATE_SESSION_DAY if duplicate_count else None,
                sequence=2,
            ),
            build_telemetry_event(
                schema=schema,
                run_id=run_id,
                stage=STAGE_FILTER,
                record_kind="order",
                count_delta=len(orders_excluded),
                status=STATUS_PASS,
                sequence=3,
            ),
            build_telemetry_event(
                schema=schema,
                run_id=run_id,
                stage=STAGE_AGGREGATE,
                record_kind=None,
                count_delta=order_count + len(kept_sessions) + registered_members,
                status=STATUS_COMPLETED,
                sequence=4,
            ),
        ]

        invalid_summary = {
            "run_id": run_id,
            "invalid_record_count": invalid_record_count,
            "duplicate_session_day_count": duplicate_count,
            "structural_invalid_count": len(invalid_structural),
        }

        return {"metrics": metric_row, "telemetry": telemetry, "invalid_summary": invalid_summary}

    return build_outcome


def build_ecommerce_pipeline(
    raw_messages: beam.PCollection,
    *,
    schema: Optional[PipelineSchema] = None,
    required_fields: "tuple[str, ...]" = DEFAULT_REQUIRED_FIELDS,
    order_policy: OrderValidityPolicy = exclude_cancelled_and_returned,
) -> "dict[str, beam.PCollection]":
    """A complete, ready-to-adapt e-commerce Beam pipeline.

    Swap ``order_policy`` for your own business rule, or copy this
    function as a starting point for a pipeline whose shape doesn't fit
    this one exactly. Returns the same ``metrics``/``telemetry``/
    ``invalid_summary``/``unparseable`` PCollection dict as
    ``beam_pipeline_toolkit.pipeline.main.build_pipeline``.
    """
    resolved_schema = schema or default_schema()
    validate_fn = build_validate_fn(required_fields=required_fields)
    build_outcome_fn = build_outcome_fn_factory(schema=resolved_schema, order_policy=order_policy)

    parsed = raw_messages | "ParseNormalize" >> ParseNormalize(metrics_namespace=resolved_schema.metrics_namespace)
    validated = parsed.parsed | "Validate" >> Validate(
        metrics_namespace=resolved_schema.metrics_namespace, validate_fn=validate_fn
    )

    valid_tagged = validated.valid | "TagOrigin" >> beam.Map(lambda event: tag_origin(event, _origin_for(event)))
    invalid_tagged = validated.invalid | "TagInvalid" >> beam.Map(tag_origin, ORIGIN_INVALID_STRUCTURAL)

    flattened = (valid_tagged, invalid_tagged) | "FlattenForAggregation" >> beam.Flatten()

    outcomes = flattened | "AggregateAndEmit" >> AggregateAndEmit(
        metrics_namespace=resolved_schema.metrics_namespace,
        key_fn=_key_by_shop_date,
        build_outcome_fn=build_outcome_fn,
    )

    return {
        "metrics": outcomes.metrics,
        "telemetry": outcomes.telemetry,
        "invalid_summary": outcomes.invalid_summary,
        "unparseable": parsed.unparseable,
    }
