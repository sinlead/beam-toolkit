"""Base PipelineOptions shared by DirectRunner (local) and DataflowRunner (cloud).

Cloud arguments have NO defaults on purpose: nothing here ever hardcodes
a project id, bucket, topic, subscription, dataset, or table name.
Extend this class (call ``super()._add_argparse_args(parser)`` first) if
your own app needs additional flags.
"""
from __future__ import annotations

from apache_beam.options.pipeline_options import PipelineOptions


class BaseToolkitPipelineOptions(PipelineOptions):
    """Adds the toolkit's local + cloud arguments to Beam's own options."""

    @classmethod
    def _add_argparse_args(cls, parser) -> None:
        """Register local-mode, cloud-mode, and cloud-confirmation-gate CLI flags."""
        # --- Local (DirectRunner) mode -------------------------------------
        parser.add_argument(
            "--input_jsonl", default=None, help="Local path to a source JSONL file (local mode only)."
        )
        parser.add_argument(
            "--output_dir", default=None, help="Local directory to write output files (local mode only)."
        )
        parser.add_argument("--run_id", default=None, help="Run id for this pipeline execution.")

        # --- Cloud (DataflowRunner streaming) mode --------------------------
        # No defaults are provided for any of these. All must be supplied
        # explicitly by the caller's own submission script/service, which
        # itself must refuse to run without its own confirmation gates
        # (see beam_pipeline_toolkit.safety.cloud_gate).
        parser.add_argument("--input_subscription", default=None)
        parser.add_argument("--telemetry_topic", default=None)
        parser.add_argument("--metrics_table", default=None)
        parser.add_argument("--run_events_table", default=None)

        # --- Cloud confirmation gates ---------------------------------------
        parser.add_argument("--enable_cloud_mode", action="store_true", default=False)
        parser.add_argument("--execute_cloud_pipeline", action="store_true", default=False)
        parser.add_argument("--confirm_cloud_execution", default=None)
