"""USDI span_projection: locators, timestamps, envelope projection, §5 verifier."""

from __future__ import annotations

import hashlib

import pytest

from swe.usdi.span_projection import (
    END_MS,
    SPAN_END,
    SPAN_START,
    START_MS,
    TEXT_SHA256,
    TIME_RANGE_MS,
    VERIFICATION_CLAIM,
    LocatorError,
    SpanProjectionError,
    SpanRef,
    SpanVerificationError,
    TimeFormatError,
    TimeRange,
    TimedSpan,
    locator,
    ms_to_timestamp,
    parse_locator,
    project_span,
    sha256_text,
    span_slice,
    timestamp_to_ms,
    verify_artifact_hash,
    verify_document,
    verify_span_quote,
    verify_unit_coverage,
)
from usdi_helpers import (
    ARTIFACT_BYTES,
    ARTIFACT_SHA256,
    DOCUMENT_TEXT,
    QUOTE_HELLO,
    QUOTE_HELLO_SHA256,
    QUOTE_SECOND,
    QUOTE_SECOND_SHA256,
)


def _span(start: int, end: int, text: str) -> SpanRef:
    return SpanRef(start, end, sha256_text(text), quote=text)


def test_locator_format_and_parse_roundtrip() -> None:
    assert locator(628, 686) == "chars:628-686"
    assert parse_locator("chars:628-686") == (628, 686)
    assert parse_locator("chars:0:47") == (0, 47)
    assert SpanRef(0, 47, "a" * 64).locator == "chars:0-47"


@pytest.mark.parametrize("text", ["", "x", "chars:8-3", "chars:a-b", "chars:1-2-3"])
def test_parse_locator_rejects_malformed(text: str) -> None:
    with pytest.raises(LocatorError):
        parse_locator(text)


def test_span_ref_validation() -> None:
    with pytest.raises(SpanProjectionError):
        SpanRef(-1, 4, "a" * 64)
    with pytest.raises(SpanProjectionError):
        SpanRef(8, 3, "a" * 64)
    with pytest.raises(SpanProjectionError):
        SpanRef(0, 4, "not-a-hash")
    span = SpanRef(0, 11, QUOTE_HELLO_SHA256, quote=QUOTE_HELLO)
    assert span.length == 11
    assert span.locator == "chars:0-11"


def test_time_range_validation() -> None:
    with pytest.raises(SpanProjectionError):
        TimeRange(200, 100)
    with pytest.raises(SpanProjectionError):
        TimeRange(-1, 100)
    assert TimeRange(5480, 10280).start_ms == 5480


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("00:00:05.480", 5480),
        ("00:00:10.280", 10280),
        ("01:02:03.004", 3723004),
        ("12:34:56.789", 45296789),
    ],
)
def test_timestamp_to_ms_is_exact(text: str, expected: int) -> None:
    assert timestamp_to_ms(text) == expected
    assert ms_to_timestamp(expected) == text


@pytest.mark.parametrize("text", ["", "12:00", "00:60:00.000", "00:00:61.000", "5.480"])
def test_timestamp_to_ms_rejects_malformed(text: str) -> None:
    with pytest.raises(TimeFormatError):
        timestamp_to_ms(text)


def test_sha256_text_matches_real_fixture_hashes() -> None:
    assert sha256_text(QUOTE_HELLO) == QUOTE_HELLO_SHA256
    assert sha256_text(QUOTE_SECOND) == QUOTE_SECOND_SHA256
    assert hashlib.sha256(ARTIFACT_BYTES).hexdigest() == ARTIFACT_SHA256


def test_project_span_builds_source_neutral_envelope() -> None:
    span = _span(0, 11, QUOTE_HELLO)
    envelope = project_span(
        "demo:1",
        span,
        time_range=TimeRange(5480, 10280),
        media_type="text/vtt",
        observed_at="2026-12-02T00:00:00Z",
    )
    envelope.validate()
    assert envelope.locator == "chars:0-11"
    assert envelope.content_sha256 == QUOTE_HELLO_SHA256
    assert envelope.media_type == "text/vtt"
    assert envelope.observed_at == "2026-12-02T00:00:00Z"
    assert envelope.properties[SPAN_START] == 0
    assert envelope.properties[SPAN_END] == 11
    assert envelope.properties[TEXT_SHA256] == QUOTE_HELLO_SHA256
    assert envelope.properties[START_MS] == 5480
    assert envelope.properties[END_MS] == 10280
    assert envelope.properties[TIME_RANGE_MS] == (5480, 10280)


def test_project_span_without_time_range_has_no_ms_keys() -> None:
    envelope = project_span("demo:1", _span(0, 11, QUOTE_HELLO))
    assert START_MS not in envelope.properties
    assert END_MS not in envelope.properties
    assert TIME_RANGE_MS not in envelope.properties


def test_project_span_preserves_extra_properties_and_rejects_reserved_keys() -> None:
    envelope = project_span(
        "demo:1", _span(0, 11, QUOTE_HELLO), properties={"language": "sv"}
    )
    assert envelope.properties["language"] == "sv"
    with pytest.raises(SpanProjectionError):
        project_span("demo:1", _span(0, 11, QUOTE_HELLO), properties={SPAN_START: 5})


def test_verify_artifact_hash_rule_1() -> None:
    assert verify_artifact_hash(ARTIFACT_BYTES, ARTIFACT_SHA256) is True
    assert verify_artifact_hash(b"other bytes", ARTIFACT_SHA256) is False


def test_span_slice_and_re_slice_verification() -> None:
    assert span_slice(DOCUMENT_TEXT, _span(0, 11, QUOTE_HELLO)) == QUOTE_HELLO
    assert verify_span_quote(DOCUMENT_TEXT, _span(0, 11, QUOTE_HELLO)) == QUOTE_HELLO
    out_of_range = _span(0, 999, QUOTE_HELLO)
    with pytest.raises(SpanVerificationError) as error:
        span_slice(DOCUMENT_TEXT, out_of_range)
    assert error.value.rule == "span_slice_matches_quote"
    wrong_quote = SpanRef(0, 11, QUOTE_HELLO_SHA256, quote="Hello Bergen")
    with pytest.raises(SpanVerificationError) as error:
        verify_span_quote(DOCUMENT_TEXT, wrong_quote)
    assert error.value.rule == "span_slice_matches_quote"
    wrong_hash = SpanRef(0, 11, "f" * 64, quote=QUOTE_HELLO)
    with pytest.raises(SpanVerificationError) as error:
        verify_span_quote(DOCUMENT_TEXT, wrong_hash)
    assert error.value.rule == "hash_matches_quote"


def test_verify_document_aggregates_all_rules() -> None:
    spans = [
        TimedSpan(_span(0, 11, QUOTE_HELLO), TimeRange(0, 5480)),
        TimedSpan(_span(12, 29, QUOTE_SECOND), TimeRange(5480, 10280)),
    ]
    report = verify_document(
        document=DOCUMENT_TEXT,
        spans=spans,
        artifact_bytes=ARTIFACT_BYTES,
        artifact_sha256=ARTIFACT_SHA256,
    )
    assert report.all_verified is True
    assert report.spans_total == 2
    assert report.spans_verified == 2
    assert report.artifact_hash_matches_bytes is True
    assert report.verification_claim == VERIFICATION_CLAIM
    assert report.to_dict()["spans_verified"] == 2


def test_verify_document_reports_each_broken_rule() -> None:
    spans = [
        _span(0, 11, QUOTE_HELLO),
        SpanRef(12, 29, "f" * 64, quote=QUOTE_SECOND),
    ]
    report = verify_document(
        document=DOCUMENT_TEXT,
        spans=spans,
        artifact_bytes=b"tampered",
        artifact_sha256=ARTIFACT_SHA256,
    )
    assert report.all_verified is False
    assert report.artifact_hash_matches_bytes is False
    assert report.spans_verified == 1
    assert any("hash_matches_quote" in violation for violation in report.violations)
    assert any("artifact_hash_matches_bytes" in violation for violation in report.violations)


def test_verify_document_requires_hash_and_bytes_together() -> None:
    with pytest.raises(SpanProjectionError):
        verify_document(
            document=DOCUMENT_TEXT,
            spans=(_span(0, 11, QUOTE_HELLO),),
            artifact_sha256=ARTIFACT_SHA256,
        )


def test_verify_unit_coverage_rules_4_and_5() -> None:
    span = _span(0, 29, DOCUMENT_TEXT)
    perfect = (
        SpanRef(0, 11, QUOTE_HELLO_SHA256),
        SpanRef(11, 12, sha256_text("\n")),
        SpanRef(12, 29, QUOTE_SECOND_SHA256),
    )
    coverage = verify_unit_coverage(span, perfect)
    assert coverage.units_inside_span is True
    assert coverage.cover_span_without_gap is True
    assert coverage.gaps == ()
    assert coverage.overlaps == ()

    with_gap = (perfect[0], perfect[2])
    coverage = verify_unit_coverage(span, with_gap)
    assert coverage.cover_span_without_gap is False
    assert coverage.gaps == ((11, 12),)

    with_overlap = (
        SpanRef(0, 12, sha256_text(QUOTE_HELLO + "\n")),
        SpanRef(11, 29, sha256_text("\n" + QUOTE_SECOND)),
    )
    coverage = verify_unit_coverage(span, with_overlap)
    assert coverage.cover_span_without_gap is False
    assert coverage.overlaps == ((11, 12),)

    outside = (SpanRef(0, 11, QUOTE_HELLO_SHA256), SpanRef(31, 40, "e" * 64))
    coverage = verify_unit_coverage(span, outside)
    assert coverage.units_inside_span is False

    empty = verify_unit_coverage(span, ())
    assert empty.cover_span_without_gap is False
    assert empty.gaps == ((0, 29),)


def test_invalid_span_or_envelope_never_projects() -> None:
    with pytest.raises(SpanProjectionError):
        SpanRef(0, 11, "Z" * 64, quote=QUOTE_HELLO)
    with pytest.raises(SpanProjectionError):
        project_span("", _span(0, 11, QUOTE_HELLO))  # empty source_uri
