"""Minimal in-memory TextUnit execution slice (phase 3)."""

from .gate import TextUnitOperationTrace, textunit_pipeline_check
from .model import (
    Materialization,
    TextUnitCoverageError,
    TextUnitError,
    TextUnitNotFoundError,
    TextUnitReplayError,
    TextUnitRecord,
)
from .operations import TextUnitStore

__all__ = [
    "Materialization",
    "TextUnitCoverageError",
    "TextUnitError",
    "TextUnitNotFoundError",
    "TextUnitOperationTrace",
    "TextUnitRecord",
    "TextUnitReplayError",
    "TextUnitStore",
    "textunit_pipeline_check",
]
