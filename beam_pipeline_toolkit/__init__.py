"""beam_pipeline_toolkit: a reusable Apache Beam pipeline framework.

Generic, domain-agnostic building blocks (parse -> validate -> aggregate
-> sink, plus a Dataflow control-plane API and a leak-guard/cloud-gate
safety layer) under ``beam_pipeline_toolkit.pipeline`` /
``beam_pipeline_toolkit.controlplane`` / ``beam_pipeline_toolkit.safety``.

``beam_pipeline_toolkit.ecommerce`` is an optional, ready-to-adapt
extension built on top of the generic core: e-commerce record/metric
shapes, semantic metric computation, and a pluggable order-validity
policy pattern. It contains no single company's specific business rules
-- adapt it, don't treat it as authoritative.
"""
