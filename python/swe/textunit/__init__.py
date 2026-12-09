"""Minimal in-memory TextUnit execution slice (phase 3)."""

from .gate import TextUnitOperationTrace, textunit_pipeline_check
from .model import TextUnitRecord, TextUnitError, TextUnitNotFoundError, TextUnitCoverageError, Materialization
from .operations import TextUnitStore

__all__ = ["TextUnitRecord", "TextUnitError", "TextUnitNotFoundError", "TextUnitCoverageError", "Materialization", "TextUnitStore", "TextUnitOperationTrace", "textunit_pipeline_check"]
