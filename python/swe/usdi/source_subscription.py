"""Host-paced re-drive subscription types and the version-change decision.

A subscription is *policy data*, not a process: ``SubscriptionPolicy`` carries
the source id, the version signals to watch, an explicit unsupported list and
a TTL suggestion.  The mechanism that acts on it is the existing host-paced
re-drive of the SWE workflow runtime -- the host re-invokes
``swe.runtime.WorkflowRunner.run`` / ``.resume`` / ``resume_run`` on its own
schedule (``python/swe/runtime.py``: ``WorkflowRunner`` at line 195,
``resume`` at line 290, ``resume_run`` at line 427).  This module therefore
starts no poller, thread, timer or background job, and imports none of them.

The decision logic is deterministic and fail-closed:

* no subscribed version signals -> ``unsupported`` (explicit, with reason);
* a missing or malformed content hash raises (a version always has a hash);
* a changed content hash -> ``new_version`` (strongest signal);
* a changed version signal in the precedence order -> ``new_version``;
* an etag is never alone as a version signal (spec §4);
* anything else -> ``unchanged`` -- a new observation never silently
  overwrites an existing version; the host mints a fresh ``SourceVersion``
  via :func:`build_version`.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from swe.usdi.source_contract import SourceContract, SourceVersion

#: The mechanism is the existing host-paced re-drive of the SWE runtime;
#: there is deliberately no new poller anywhere in this package.
MECHANISM = "host_paced_redrive"
MECHANISM_REFERENCE = "swe.runtime.WorkflowRunner.run/.resume/resume_run (python/swe/runtime.py:195/290/427)"

SIGNAL_ETAG = "etag"
SIGNAL_LAST_MODIFIED = "last_modified"
SIGNAL_FEED_UPDATED = "feed_updated"
SIGNAL_PROGRAM_VERSION_ID = "program_version_id"
SIGNAL_CONTENT_SHA256 = "content_sha256"

SIGNAL_KINDS = frozenset(
    {
        SIGNAL_ETAG,
        SIGNAL_LAST_MODIFIED,
        SIGNAL_FEED_UPDATED,
        SIGNAL_PROGRAM_VERSION_ID,
        SIGNAL_CONTENT_SHA256,
    }
)

NEW_VERSION = "new_version"
UNCHANGED = "unchanged"
UNSUPPORTED = "unsupported"

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class SubscriptionError(Exception):
    """Base error for subscription mechanics."""


@dataclass(frozen=True, slots=True)
class VersionSignal:
    """One observed version signal (etag, last-modified, feed-updated, ...).

    The signal kind is fail-closed: unknown kinds raise at construction.
    """

    kind: str
    value: str
    observed_at: str | None = None

    def __post_init__(self) -> None:
        if self.kind not in SIGNAL_KINDS:
            raise SubscriptionError(
                f"unknown version signal kind {self.kind!r}; expected one of "
                f"{sorted(SIGNAL_KINDS)}"
            )
        if not isinstance(self.value, str) or not self.value.strip():
            raise SubscriptionError("signal value must be a non-empty string")

    @property
    def key(self) -> str:
        return f"{self.kind}:{self.value}"


@dataclass(frozen=True, slots=True)
class SubscriptionPolicy:
    """Subscription as policy data (no process, no poller).

    ``signals`` lists the version signal kinds the source emits; ``unsupported``
    records explicit unsupported signals/mechanisms with reasons (never
    silent); ``ttl_suggestion_ms=None`` means no polling -- the host decides
    the re-drive schedule.  ``etag_never_alone_as_version`` is always true.
    """

    source_id: str
    signals: tuple[str, ...] = ()
    unsupported: tuple[str, ...] = ()
    ttl_suggestion_ms: int | None = None
    conditional_request: bool = True
    etag_never_alone_as_version: bool = True

    def __post_init__(self) -> None:
        if not isinstance(self.source_id, str) or not self.source_id.strip():
            raise SubscriptionError("source_id must be a non-empty string")
        object.__setattr__(self, "signals", tuple(self.signals))
        object.__setattr__(self, "unsupported", tuple(self.unsupported))
        for kind in self.signals:
            if kind not in SIGNAL_KINDS:
                raise SubscriptionError(
                    f"unknown signal kind {kind!r} in policy.signals; expected one of "
                    f"{sorted(SIGNAL_KINDS)}"
                )
        if self.ttl_suggestion_ms is not None and (
            not isinstance(self.ttl_suggestion_ms, int)
            or isinstance(self.ttl_suggestion_ms, bool)
            or self.ttl_suggestion_ms < 0
        ):
            raise SubscriptionError("ttl_suggestion_ms must be a non-negative integer or None")
        if self.etag_never_alone_as_version is not True:
            raise SubscriptionError("etag_never_alone_as_version must be true (spec §4)")


@dataclass(frozen=True, slots=True)
class VersionPrecedence:
    """Which signals may trigger a new version, strongest first.

    An empty ``order`` means every signal kind may trigger (except that an
    etag is never alone).  The content hash is always consulted first; hosts
    that version by feed-updated use ``order=("feed_updated",)`` so that only
    that signal and the content hash create versions.
    """

    order: tuple[str, ...] = ()
    content_sha256_strongest: bool = True
    etag_never_alone: bool = True

    def __post_init__(self) -> None:
        object.__setattr__(self, "order", tuple(self.order))
        for kind in self.order:
            if kind not in SIGNAL_KINDS:
                raise SubscriptionError(
                    f"unknown signal kind {kind!r} in precedence order; expected one of "
                    f"{sorted(SIGNAL_KINDS)}"
                )


@dataclass(frozen=True, slots=True)
class SubscriptionDecision:
    """The outcome of one host-paced re-drive observation."""

    outcome: Literal["new_version", "unchanged", "unsupported"]
    reason: str
    content_sha256: str
    changed_signals: tuple[str, ...] = ()
    observed_signals: tuple[VersionSignal, ...] = ()

    @property
    def is_new_version(self) -> bool:
        return self.outcome == NEW_VERSION

    def to_dict(self) -> dict[str, object]:
        return {
            "outcome": self.outcome,
            "reason": self.reason,
            "content_sha256": self.content_sha256,
            "changed_signals": list(self.changed_signals),
            "observed_signals": [signal.key for signal in self.observed_signals],
        }


def build_version(decision: SubscriptionDecision, version_id: str) -> SourceVersion:
    """Mint the fresh version the decision announces (never an overwrite).

    Raises when the decision is not ``new_version``: an unchanged or
    unsupported observation must not produce a version.
    """

    if decision.outcome != NEW_VERSION:
        raise SubscriptionError(
            f"cannot build a version from outcome {decision.outcome!r}: {decision.reason}"
        )
    if not isinstance(version_id, str) or not version_id.strip():
        raise SubscriptionError("version_id must be a non-empty string")
    return SourceVersion(
        version_id=version_id,
        content_sha256=decision.content_sha256,
        signals=tuple(signal.key for signal in decision.observed_signals),
    )


def evaluate_subscription(
    *,
    policy: SubscriptionPolicy,
    observed_signals: Sequence[VersionSignal] = (),
    content_sha256: str,
    previous: SourceVersion | None = None,
    previous_signals: Mapping[str, str] | None = None,
    precedence: VersionPrecedence | None = None,
) -> SubscriptionDecision:
    """Decide new version / unchanged / unsupported for one observation.

    Pure and deterministic.  ``previous_signals`` maps signal kind to the
    value observed with the previous version; ``previous.content_sha256`` is
    compared to the fresh hash.  See the module docstring for the rules.
    """

    precedence = precedence or VersionPrecedence()
    if not isinstance(content_sha256, str) or not _SHA256_RE.fullmatch(content_sha256):
        raise SubscriptionError("content_sha256 must be 64 lowercase hex characters")
    signals = tuple(observed_signals)
    if not policy.signals:
        reason = policy.unsupported[0] if policy.unsupported else "no version signals subscribed"
        return SubscriptionDecision(
            UNSUPPORTED, reason, content_sha256, observed_signals=signals
        )
    if policy.etag_never_alone_as_version is False:
        raise SubscriptionError("etag_never_alone_as_version must be true (spec §4)")

    observed: dict[str, str] = {}
    for signal in signals:
        prior = observed.get(signal.kind)
        if prior is not None and prior != signal.value:
            raise SubscriptionError(
                f"conflicting observations for signal {signal.kind!r}: "
                f"{prior!r} vs {signal.value!r}"
            )
        observed[signal.kind] = signal.value

    if previous is None:
        return SubscriptionDecision(
            NEW_VERSION,
            "first observation creates the first version",
            content_sha256,
            observed_signals=signals,
        )

    content_changed = previous.content_sha256 != content_sha256
    previous_signals = previous_signals or {}
    changed_kinds = tuple(
        sorted(
            kind
            for kind, value in observed.items()
            if kind not in previous_signals or previous_signals[kind] != value
        )
    )

    if content_changed:
        return SubscriptionDecision(
            NEW_VERSION,
            "content hash changed",
            content_sha256,
            changed_signals=changed_kinds,
            observed_signals=signals,
        )

    triggers = set(precedence.order) if precedence.order else SIGNAL_KINDS
    # An etag may confirm but never alone create a version (spec §4).
    triggered = tuple(
        kind
        for kind in changed_kinds
        if kind in triggers
        and not (kind == SIGNAL_ETAG and precedence.etag_never_alone)
    )
    if triggered:
        return SubscriptionDecision(
            NEW_VERSION,
            f"version signal changed: {', '.join(triggered)}",
            content_sha256,
            changed_signals=changed_kinds,
            observed_signals=signals,
        )
    if changed_kinds and SIGNAL_ETAG in changed_kinds and precedence.etag_never_alone:
        return SubscriptionDecision(
            UNCHANGED,
            "an etag is never alone as a version signal (spec §4)",
            content_sha256,
            changed_signals=changed_kinds,
            observed_signals=signals,
        )
    if changed_kinds:
        return SubscriptionDecision(
            UNCHANGED,
            f"changed signals are not version triggers under the precedence order: "
            f"{', '.join(changed_kinds)}",
            content_sha256,
            changed_signals=changed_kinds,
            observed_signals=signals,
        )
    return SubscriptionDecision(
        UNCHANGED,
        "no version signal changed; the previous version is never overwritten",
        content_sha256,
        observed_signals=signals,
    )


def subscription_from_contract(
    contract: SourceContract, *, ttl_override_ms: int | None = None
) -> SubscriptionPolicy:
    """Project a contract's subscribe section onto the policy-data type.

    The contract is the per-source declaration; the host may still override
    the TTL suggestion for its own re-drive schedule.
    """

    subscribe = contract.subscribe
    contract_policy = subscribe.policy
    unsupported: list[str] = []
    if not subscribe.supported:
        unsupported.append(subscribe.unsupported_reason or "subscribe unsupported by contract")
    ttl = (
        ttl_override_ms
        if ttl_override_ms is not None
        else (contract_policy.ttl_ms if contract_policy else None)
    )
    conditional = True
    if contract_policy is not None and contract_policy.conditional_request is not None:
        conditional = contract_policy.conditional_request
    return SubscriptionPolicy(
        source_id=contract.contract_id,
        signals=subscribe.signals,
        unsupported=tuple(unsupported),
        ttl_suggestion_ms=ttl,
        conditional_request=conditional,
        etag_never_alone_as_version=True,
    )
