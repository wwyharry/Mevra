"""Deterministic belief aggregation algorithm (Design Spec §8.5, M1 deliverable).

Belief recomputation is split into two steps — deterministic evidence aggregation and policy
interpretation — forbidding "let an LLM decide at runtime":

1. Fix the target Claim, Scope, and knowledge watermark;
2. Gather ClaimVersions, active EvidenceLinks, source groups, isolation, and pin status visible at that
   watermark;
3. Deduplicate independence by `source_group_id` and distinguish direct / indirect / self-assessment /
   unresolved;
4. Partition into four evidence sets (support, refute, contextual, unresolved) without collapsing into a
   simple vote count;
5. Apply status rules and StabilityPolicy (see `RULE_TABLE_VERSION`);
6. Produce before/after diff, unresolved unknowns, and provenance basis summary;
7. Representational projection changes must never trigger this flow; routine automatic flows must
   not weaken user-pinned content, though safety signals may still quarantine.

**Confidence and calibration context**: By default `confidence=NULL`, using epistemic status only.
Calibrated probabilities may only be emitted once a calibration context accumulates sufficient
hit/miss outcomes and validates its mapping (M3 deliverable); this module does not emit confidence.

The three status dimensions must never be collapsed into a single "trustworthiness" score;
confidence must never be derived directly from retrieval similarity, access count, or model tone.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from agent_memory.domain.enums import (
    AssertionStatus,
    AvailabilityStatus,
    EpistemicStatus,
    EvidenceDirectness,
    EvidencePolarity,
    VerificationStatus,
)

#: Rule baseline version; any rule change must bump the version and document it (Design Spec §8.5)
#:
#: Version changelog:
#: - v1: Initial deterministic aggregation (four sets, source isolation, sole basis isolated).
#: - v2: (1) "Sole basis deleted" is merged alongside "isolated" into unavailable basis — when the
#:   sole supporting basis is unavailable but other clues remain -> `needs_review` (§8.5 table);
#:   (2) `refuted` requires a trusted refuting source (§8.5 "direct, trusted refutation", §15.2
#:   trust-zone matrix) — direct refutations from untrusted sources exit to `unverifiable` instead
#:   of `refuted`; (3) refutations left standing only because the sole basis was deleted/isolated
#:   do not yield `refuted`.
RULE_TABLE_VERSION = "belief-rules-v2"

#: Evidence without a source group is grouped under this key (not counted as independent within it)
UNKNOWN_SOURCE_GROUP = "__no_source_group__"


@dataclass(frozen=True, slots=True)
class EvidenceItem:
    """A single visible evidence assertion (input)."""

    evidence_link_id: str
    claim_version_id: str
    source_group_id: str | None
    polarity: EvidencePolarity
    directness: EvidenceDirectness
    assertion_status: AssertionStatus
    #: Propagation marker indicating the source's trust zone is quarantined
    source_isolated: bool = False
    #: Whether the underlying evidence segment has been deleted under authorization
    segment_deleted: bool = False
    #: Whether the evidence source is in a trusted zone (Design Spec §15.2: user_confirmed /
    #: reproducible / private_material). Used only as a precondition for `refuted` (§8.5 "direct,
    #: trusted refutation"): direct refutations from `external_untrusted` / `model_derived` cannot
    #: produce `refuted` and route to `unverifiable` instead. Defaults to True for backward compat.
    source_trusted: bool = True

    @property
    def effective_group(self) -> str:
        return self.source_group_id or UNKNOWN_SOURCE_GROUP

    @property
    def is_live(self) -> bool:
        """Assertion is live: active and backing segment not deleted."""
        return (
            self.assertion_status is AssertionStatus.ACTIVE and not self.segment_deleted
        )


@dataclass(frozen=True, slots=True)
class EvidenceSets:
    """Four evidence sets (independent source-group key sets plus per-group details)."""

    support_groups: frozenset[str]
    refute_groups: frozenset[str]
    contextual_groups: frozenset[str]
    unresolved_groups: frozenset[str]
    support_details: tuple[EvidenceItem, ...] = ()
    refute_details: tuple[EvidenceItem, ...] = ()
    #: Count of multiple direct support/refute links within the same group (independence inflation guard)
    same_group_duplicates: int = 0


@dataclass(frozen=True, slots=True)
class BeliefEvaluation:
    """Output of a single deterministic belief aggregation."""

    epistemic_status: EpistemicStatus
    verification_status: VerificationStatus
    availability_status: AvailabilityStatus
    reason_code: str
    rule_table_version: str
    evidence_sets: EvidenceSets
    #: Unresolved unknowns (unresolved identity, truncated counterevidence search, isolated sole basis, etc.)
    unknowns: tuple[str, ...] = ()
    #: True when routing to `needs_review` instead of automatic revision
    requires_review: bool = False
    #: Stop-loss quarantine triggered by a safety or pollution signal
    quarantined_by_safety: bool = False
    #: Basis summary at source-group granularity (no body text copied): group_key -> role
    rationale_groups: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class _Partitioned:
    """Partitioned sets plus auxiliary group sets needed for sole-basis detection (internal)."""

    sets: EvidenceSets
    same_group_duplicates: int
    #: Evidence groups whose source is quarantined (Design Spec §15.3)
    isolated_groups: frozenset[str]
    #: Evidence groups whose segment was deleted under authorization (Design Spec §8.5 sole-basis-deleted
    #: branch)
    removed_groups: frozenset[str]
    #: Groups that ever had a direct-support assertion (incl. withdrawn/deleted/isolated), for sole-basis
    #: checks
    support_basis_groups: frozenset[str]


def _partition(items: tuple[EvidenceItem, ...]) -> _Partitioned:
    """Partition evidence by polarity/directness and deduplicate independence by source group (Design
    Spec §8.5 steps 3-4).
    """
    support_groups: set[str] = set()
    refute_groups: set[str] = set()
    contextual_groups: set[str] = set()
    unresolved_groups: set[str] = set()
    support_details: list[EvidenceItem] = []
    refute_details: list[EvidenceItem] = []
    seen_support_links: set[str] = set()
    seen_refute_links: set[str] = set()
    duplicates = 0
    isolated_groups: set[str] = set()
    removed_groups: set[str] = set()
    support_basis_groups: set[str] = set()

    for it in items:
        group = it.effective_group
        if it.source_isolated:
            isolated_groups.add(group)
        if it.segment_deleted:
            # Deleted sole basis is treated identically to isolated basis (Design Spec §8.5
            # `needs_review` row): record in `removed_groups` for sole-basis checks.
            removed_groups.add(group)
        if (
            it.directness is EvidenceDirectness.DIRECT
            and it.polarity is EvidencePolarity.SUPPORTS
        ):
            # Direct support (including withdrawn/deleted rows): tracked regardless of `is_live`
            # so we can detect when the sole supporting basis became deleted or isolated.
            support_basis_groups.add(group)
        if not it.is_live:
            continue
        if it.directness is EvidenceDirectness.UNRESOLVED:
            unresolved_groups.add(group)
            continue
        if it.directness is EvidenceDirectness.SELF_ASSESSMENT:
            # Self-assessments do not count as independent external verification (Design Spec §8.4); keep
            # as context
            contextual_groups.add(group)
            continue
        if it.polarity is EvidencePolarity.SUPPORTS:
            if it.directness is EvidenceDirectness.DIRECT:
                if group in support_groups:
                    duplicates += 1
                support_groups.add(group)
                support_details.append(it)
            else:
                # Indirect support: keep as context; insufficient alone for `supported`
                contextual_groups.add(group)
        elif it.polarity is EvidencePolarity.REFUTES:
            if it.directness is EvidenceDirectness.DIRECT:
                if group in refute_groups:
                    duplicates += 1
                refute_groups.add(group)
                refute_details.append(it)
            else:
                contextual_groups.add(group)
        else:
            contextual_groups.add(group)

    # Deduplicate multiple links within the same group (counted per link ID for support/refute)
    for it in support_details:
        if it.evidence_link_id in seen_support_links:
            duplicates += 1
        seen_support_links.add(it.evidence_link_id)
    for it in refute_details:
        if it.evidence_link_id in seen_refute_links:
            duplicates += 1
        seen_refute_links.add(it.evidence_link_id)

    sets = EvidenceSets(
        support_groups=frozenset(support_groups),
        refute_groups=frozenset(refute_groups),
        contextual_groups=frozenset(contextual_groups),
        unresolved_groups=frozenset(unresolved_groups),
        support_details=tuple(support_details),
        refute_details=tuple(refute_details),
        same_group_duplicates=duplicates,
    )
    return _Partitioned(
        sets=sets,
        same_group_duplicates=duplicates,
        isolated_groups=frozenset(isolated_groups),
        removed_groups=frozenset(removed_groups),
        support_basis_groups=frozenset(support_basis_groups),
    )


def _append_sole_basis_unknowns(
    unknowns: list[str],
    *,
    isolated_basis: frozenset[str],
    removed_basis: frozenset[str],
) -> None:
    """Record unknown flags when the sole supporting basis is unavailable (Design Spec §8.5
    `needs_review`).
    """
    if isolated_basis:
        unknowns.append("sole_support_isolated")
    if removed_basis:
        unknowns.append("sole_support_deleted")


def evaluate_belief(
    items: tuple[EvidenceItem, ...],
    *,
    verification_status_hint: VerificationStatus = VerificationStatus.UNVERIFIED,
    volatile_stale: bool = False,
    identity_unresolved: bool = False,
    counterevidence_search_truncated: bool = False,
    safety_signal: bool = False,
    user_pinned: bool = False,
) -> BeliefEvaluation:
    """Deterministic belief aggregation (rule baseline `RULE_TABLE_VERSION`).

    Args:
        items: Visible evidence assertions for the claim.
        verification_status_hint: Existing verification status from the verification flow;
            `stale` affects verification scheduling only and never alters epistemic status.
        volatile_stale: True when past the volatile re-check window -> `verification_status=stale`.
        identity_unresolved: Unresolved `subject_key` identity -> `needs_review`.
        counterevidence_search_truncated: Truncated counterevidence search -> `needs_review`.
        safety_signal: Safety or pollution signal -> immediate stop-loss `quarantined`.
        user_pinned: User-pinned flag; routine automatic flows must not weaken pinned content
            (this function reports evaluation only; callers enforce pin-protection transitions).
    """
    partition = _partition(items)
    sets = partition.sets
    unknowns: list[str] = []
    requires_review = False

    # Available basis: live, non-isolated direct support/refute details (Design Spec §8.5 steps 2-4).
    support_available = {
        it.effective_group for it in sets.support_details if not it.source_isolated
    }
    refute_available = {
        it.effective_group for it in sets.refute_details if not it.source_isolated
    }
    # Trusted-refutation guard (Design Spec §8.5 "direct, trusted refutation", §15.2): untrusted sources
    # do not count.
    trusted_refute_available = {
        it.effective_group
        for it in sets.refute_details
        if it.source_trusted and not it.source_isolated
    }
    # Sole basis unavailable: all prior direct support became deleted or isolated (Design Spec §8.5
    # `needs_review` row).
    removed_basis = partition.support_basis_groups & partition.removed_groups
    isolated_basis = partition.support_basis_groups & partition.isolated_groups
    basis_unavailable = bool(removed_basis or isolated_basis) and not support_available

    if safety_signal:
        epistemic = EpistemicStatus.UNKNOWN
        availability = AvailabilityStatus.QUARANTINED
        reason = "safety_quarantine"
        requires_review = True
    else:
        # Primary decision rules (Design Spec §8.5 table)
        has_direct_support = bool(support_available)
        has_direct_refute = bool(refute_available)

        if has_direct_support and has_direct_refute:
            epistemic = EpistemicStatus.CONTESTED
            reason = "direct_support_and_refute_unresolved"
        elif has_direct_refute and not support_available:
            if basis_unavailable:
                # Sole supporting basis was deleted/isolated: cannot conclude `refuted` (unverifiable !=
                # refuted).
                epistemic = EpistemicStatus.UNKNOWN
                if removed_basis and not isolated_basis:
                    reason = "sole_support_deleted_cannot_refute"
                else:
                    reason = "sole_support_isolated_cannot_refute"
                requires_review = True
                _append_sole_basis_unknowns(
                    unknowns, isolated_basis=isolated_basis, removed_basis=removed_basis
                )
            elif not trusted_refute_available:
                # All direct refutations come from untrusted zones (`external_untrusted`/`model_derived`):
                # refutation cannot be verified -> exit as `unverifiable` rather than `refuted` (Design
                # Spec §15.2, §8.5).
                epistemic = EpistemicStatus.UNVERIFIABLE
                reason = "direct_refute_untrusted_unverifiable"
                unknowns.append("refute_source_untrusted")
            else:
                epistemic = EpistemicStatus.REFUTED
                reason = "direct_refute_stands"
        elif has_direct_support and not has_direct_refute:
            epistemic = EpistemicStatus.SUPPORTED
            reason = "independent_direct_support_no_unresolved_refute"
        elif sets.unresolved_groups or sets.contextual_groups:
            epistemic = EpistemicStatus.UNKNOWN
            reason = "only_unresolved_or_contextual_evidence"
        else:
            epistemic = EpistemicStatus.UNKNOWN
            reason = "no_evidence"

        if basis_unavailable and not requires_review:
            # Sole supporting basis isolated/deleted while other clues remain -> `needs_review` (Design
            # Spec §8.5 table)
            requires_review = True
            _append_sole_basis_unknowns(
                unknowns, isolated_basis=isolated_basis, removed_basis=removed_basis
            )

        availability = (
            AvailabilityStatus.NEEDS_REVIEW if requires_review else AvailabilityStatus.ACTIVE
        )

    if identity_unresolved:
        requires_review = True
        unknowns.append("identity_unresolved")
        availability = AvailabilityStatus.NEEDS_REVIEW
    if counterevidence_search_truncated:
        requires_review = True
        unknowns.append("counterevidence_search_truncated")

    # `verification_status`: `stale` affects verification scheduling only, never epistemic status (Design
    # Spec §8.5)
    verification = verification_status_hint
    if volatile_stale:
        verification = VerificationStatus.STALE

    rationale: dict[str, str] = {}
    for g in sets.support_groups:
        rationale[g] = "direct_support"
    for g in sets.refute_groups:
        rationale[g] = "direct_refute"
    for g in sets.contextual_groups:
        rationale[g] = "contextual"
    for g in sets.unresolved_groups:
        rationale[g] = "unresolved"

    return BeliefEvaluation(
        epistemic_status=epistemic,
        verification_status=verification,
        availability_status=availability,
        reason_code=reason,
        rule_table_version=RULE_TABLE_VERSION,
        evidence_sets=sets,
        unknowns=tuple(unknowns),
        requires_review=requires_review,
        quarantined_by_safety=safety_signal,
        rationale_groups=rationale,
    )


@dataclass(frozen=True, slots=True)
class BeliefDiff:
    """Before/after diff of a belief evaluation (step 6)."""

    changed: bool
    before: BeliefEvaluation | None
    after: BeliefEvaluation
    field_changes: tuple[str, ...] = ()


def diff_evaluations(before: BeliefEvaluation | None, after: BeliefEvaluation) -> BeliefDiff:
    changes: list[str] = []
    if before is None:
        changes.append("created")
    else:
        for fname in ("epistemic_status", "verification_status", "availability_status"):
            if getattr(before, fname) != getattr(after, fname):
                changes.append(fname)
        if before.reason_code != after.reason_code:
            changes.append("reason_code")
    return BeliefDiff(
        changed=bool(changes),
        before=before,
        after=after,
        field_changes=tuple(changes),
    )


def evaluation_to_dict(ev: BeliefEvaluation) -> dict[str, object]:
    return {
        "epistemic_status": ev.epistemic_status.value,
        "verification_status": ev.verification_status.value,
        "availability_status": ev.availability_status.value,
        "reason_code": ev.reason_code,
        "rule_table_version": ev.rule_table_version,
        "unknowns": list(ev.unknowns),
        "requires_review": ev.requires_review,
        "quarantined_by_safety": ev.quarantined_by_safety,
        "support_groups": sorted(ev.evidence_sets.support_groups),
        "refute_groups": sorted(ev.evidence_sets.refute_groups),
        "contextual_groups": sorted(ev.evidence_sets.contextual_groups),
        "unresolved_groups": sorted(ev.evidence_sets.unresolved_groups),
        "same_group_duplicates": ev.evidence_sets.same_group_duplicates,
    }


__all__ = [
    "RULE_TABLE_VERSION",
    "EvidenceItem",
    "EvidenceSets",
    "BeliefEvaluation",
    "BeliefDiff",
    "evaluate_belief",
    "diff_evaluations",
    "evaluation_to_dict",
]
