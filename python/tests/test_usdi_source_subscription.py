"""USDI source_subscription: host-paced re-drive types and version decisions."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from swe.usdi.source_contract import SourceContract, SourceVersion, load_contract_text
from swe.usdi.source_subscription import (
    NEW_VERSION,
    SIGNAL_ETAG,
    SIGNAL_FEED_UPDATED,
    SIGNAL_LAST_MODIFIED,
    UNCHANGED,
    UNSUPPORTED,
    SubscriptionDecision,
    SubscriptionError,
    SubscriptionPolicy,
    VersionPrecedence,
    VersionSignal,
    build_version,
    evaluate_subscription,
    subscription_from_contract,
)
from usdi_helpers import contract_json

MODULE_PATH = Path(__file__).resolve().parents[1] / "swe" / "usdi" / "source_subscription.py"


def _policy(**overrides) -> SubscriptionPolicy:
    defaults = dict(
        source_id="demo",
        signals=(SIGNAL_FEED_UPDATED, SIGNAL_ETAG),
        ttl_suggestion_ms=60_000,
    )
    defaults.update(overrides)
    return SubscriptionPolicy(**defaults)


def test_version_signal_kind_is_fail_closed() -> None:
    assert VersionSignal(SIGNAL_ETAG, "abc").key == "etag:abc"
    with pytest.raises(SubscriptionError):
        VersionSignal("fetched_at", "x")
    with pytest.raises(SubscriptionError):
        VersionSignal(SIGNAL_ETAG, "")


def test_subscription_policy_validation() -> None:
    with pytest.raises(SubscriptionError):
        SubscriptionPolicy("")
    with pytest.raises(SubscriptionError):
        _policy(signals=("fetched_at",))
    with pytest.raises(SubscriptionError):
        _policy(ttl_suggestion_ms=-1)
    with pytest.raises(SubscriptionError):
        _policy(etag_never_alone_as_version=False)


def test_version_precedence_validation() -> None:
    with pytest.raises(SubscriptionError):
        VersionPrecedence(order=("fetched_at",))
    assert VersionPrecedence(order=(SIGNAL_FEED_UPDATED,)).order == ("feed_updated",)


def test_no_signals_means_explicit_unsupported() -> None:
    policy = _policy(signals=(), unsupported=("no history",))
    decision = evaluate_subscription(
        policy=policy, content_sha256="a" * 64, observed_signals=()
    )
    assert decision.outcome == UNSUPPORTED
    assert decision.reason == "no history"
    with pytest.raises(SubscriptionError):
        build_version(decision, "v1")


def test_malformed_content_hash_raises() -> None:
    with pytest.raises(SubscriptionError):
        evaluate_subscription(policy=_policy(), content_sha256="not-a-hash")


def test_first_observation_creates_the_first_version() -> None:
    decision = evaluate_subscription(
        policy=_policy(),
        content_sha256="a" * 64,
        observed_signals=(VersionSignal(SIGNAL_ETAG, "e1"),),
    )
    assert decision.outcome == NEW_VERSION
    version = build_version(decision, "v1")
    assert version.version_id == "v1"
    assert version.content_sha256 == "a" * 64
    assert version.signals == ("etag:e1",)


def test_changed_content_hash_always_creates_a_new_version() -> None:
    previous = SourceVersion("v1", "a" * 64)
    decision = evaluate_subscription(
        policy=_policy(), content_sha256="b" * 64, previous=previous, observed_signals=()
    )
    assert decision.outcome == NEW_VERSION
    assert decision.changed_signals == ()
    assert "content hash" in decision.reason


def test_feed_updated_change_creates_a_new_version() -> None:
    previous = SourceVersion("v1", "a" * 64)
    decision = evaluate_subscription(
        policy=_policy(),
        content_sha256="a" * 64,
        previous=previous,
        previous_signals={SIGNAL_FEED_UPDATED: "2026-12-01"},
        observed_signals=(VersionSignal(SIGNAL_FEED_UPDATED, "2026-12-02"),),
    )
    assert decision.outcome == NEW_VERSION
    assert SIGNAL_FEED_UPDATED in decision.changed_signals


def test_etag_alone_never_creates_a_version() -> None:
    previous = SourceVersion("v1", "a" * 64)
    decision = evaluate_subscription(
        policy=_policy(),
        content_sha256="a" * 64,
        previous=previous,
        previous_signals={SIGNAL_ETAG: "e1"},
        observed_signals=(VersionSignal(SIGNAL_ETAG, "e2"),),
    )
    assert decision.outcome == UNCHANGED
    assert "never alone" in decision.reason


def test_precedence_order_restricts_version_triggers() -> None:
    precedence = VersionPrecedence(order=(SIGNAL_FEED_UPDATED,))
    previous = SourceVersion("v1", "a" * 64)
    decision = evaluate_subscription(
        policy=_policy(),
        precedence=precedence,
        content_sha256="a" * 64,
        previous=previous,
        previous_signals={SIGNAL_LAST_MODIFIED: "Mon"},
        observed_signals=(VersionSignal(SIGNAL_LAST_MODIFIED, "Tue"),),
    )
    assert decision.outcome == UNCHANGED
    assert "not version triggers" in decision.reason


def test_unchanged_observation_never_overwrites() -> None:
    previous = SourceVersion("v1", "a" * 64)
    decision = evaluate_subscription(
        policy=_policy(),
        content_sha256="a" * 64,
        previous=previous,
        previous_signals={SIGNAL_FEED_UPDATED: "2026-12-01"},
        observed_signals=(VersionSignal(SIGNAL_FEED_UPDATED, "2026-12-01"),),
    )
    assert decision.outcome == UNCHANGED
    assert decision.to_dict()["outcome"] == "unchanged"


def test_conflicting_signal_observations_raise() -> None:
    with pytest.raises(SubscriptionError):
        evaluate_subscription(
            policy=_policy(),
            content_sha256="a" * 64,
            observed_signals=(
                VersionSignal(SIGNAL_ETAG, "e1"),
                VersionSignal(SIGNAL_ETAG, "e2"),
            ),
        )


def test_subscription_from_contract_projects_policy_data() -> None:
    contract: SourceContract = load_contract_text(contract_json())
    policy = subscription_from_contract(contract)
    assert policy.source_id == "demo-source"
    assert set(policy.signals) == {"etag", "last_modified"}
    assert policy.ttl_suggestion_ms == 60_000
    assert policy.etag_never_alone_as_version is True

    unsupported_contract = load_contract_text(
        contract_json(
            subscribe={
                "supported": False,
                "mechanism": "host-paced re-drive",
                "unsupported_reason": "no history",
            }
        )
    )
    policy = subscription_from_contract(unsupported_contract)
    assert policy.signals == ()
    assert policy.unsupported == ("no history",)


def test_subscription_module_has_no_poller_or_background_job() -> None:
    """Policy data only: no threading/asyncio/timer imports in the module."""

    tree = ast.parse(MODULE_PATH.read_text(encoding="utf-8"), filename=str(MODULE_PATH))
    imports: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imports.add(node.module)
    forbidden = {
        "threading",
        "asyncio",
        "multiprocessing",
        "sched",
        "concurrent.futures",
        "time",
    }
    assert not imports.intersection(forbidden), f"poller machinery found: {imports}"
    assert "host_paced_redrive" in MODULE_PATH.read_text(encoding="utf-8")


def test_decision_roundtrip_via_to_dict() -> None:
    decision = evaluate_subscription(policy=_policy(), content_sha256="a" * 64)
    assert decision.to_dict()["observed_signals"] == []
    assert decision.to_dict()["outcome"] == "new_version"
    assert isinstance(decision, SubscriptionDecision)
