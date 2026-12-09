"""Minimal in-memory TextUnit execution slice (phase 3)."""

from .gate import textunit_pipeline_check
from .model import TextUnitRecord, TextUnitError, Materialization
from .operations import TextUnitStore

__all__ = ["TextUnitRecord", "TextUnitError", "Materialization", "TextUnitStore", "textunit_pipeline_check"]
