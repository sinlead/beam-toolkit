"""Packaging file used only by DataflowRunner (via --setup_file) to stage
this package onto remote Dataflow workers so they can unpickle DoFns that
import `beam_pipeline_toolkit.*`. Not used by local DirectRunner mode,
and not a general PyPI-publishable package.
"""
from setuptools import setup, find_packages

setup(
    name="beam-pipeline-toolkit",
    version="0.1.0",
    packages=find_packages(include=["beam_pipeline_toolkit", "beam_pipeline_toolkit.*"]),
)
