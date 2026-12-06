#!/usr/bin/env python3
"""Zero-dependency, zero-API-key governance walkthrough of Mevra's core epistemic engine.

Run directly after `pip install -e .`:
    python examples/quickstart_governance.py

Demonstrates 6 invariants that naive vector-store memory systems get wrong:
  1. Provenance-backed deterministic belief evaluation (no similarity-as-confidence)
  2. Same-source repetition deduplication (INV-002: no inflated independence)
  3. Self-assessment isolation (model self-praise cannot independently verify a claim)
  4. Memory-poisoning defense (untrusted external refutation cannot flip a trusted belief)
  5. Explicit conflict detection (direct support + direct refute -> CONTESTED, never silent overwrite)
  6. Safe degradation when the sole supporting evidence is quarantined or deleted
"""

from __future__ import annotations

from agent_memory.domain.belief import RULE_TABLE_VERSION, EvidenceItem, evaluate_belief
from agent_memory.domain.enums import AssertionStatus, EvidenceDirectness, EvidencePolarity


def _show(step: str, items: tuple[EvidenceItem, ...]) -> None:
    res = evaluate_belief(items)
    print(f"\n[{step}]")
    print(f"  epistemic_status    : {res.epistemic_status.value}")
    print(f"  availability_status : {res.availability_status.value}")
    print(f"  reason_code         : {res.reason_code}")
    print(
        f"  independent groups  : support={len(res.evidence_sets.support_groups)}, "
        f"refute={len(res.evidence_sets.refute_groups)}, "
        f"contextual={len(res.evidence_sets.contextual_groups)}, "
        f"same_group_duplicates={res.evidence_sets.same_group_duplicates}"
    )
    if res.unknowns:
        print(f"  unknowns            : {list(res.unknowns)}")
    if res.requires_review:
        print("  requires_review     : True")


def main() -> None:
    print(f"=== Mevra Deterministic Governance Demo ({RULE_TABLE_VERSION}) ===")
    print('Claim under evaluation: "Production database uses PostgreSQL 17 + pgvector."')

    # 1. Single trusted user confirmation -> SUPPORTED
    e_user_1 = EvidenceItem(
        evidence_link_id="ev-001",
        claim_version_id="cv-001",
        source_group_id="grp-user-alice",
        polarity=EvidencePolarity.SUPPORTS,
        directness=EvidenceDirectness.DIRECT,
        assertion_status=AssertionStatus.ACTIVE,
        source_trusted=True,
    )
    _show("1. Trusted direct user confirmation", (e_user_1,))

    # 2. Same source repeats the same claim 3x -> deduplicated to 1 independent group (INV-002)
    e_user_dup1 = EvidenceItem(
        evidence_link_id="ev-002",
        claim_version_id="cv-001",
        source_group_id="grp-user-alice",
        polarity=EvidencePolarity.SUPPORTS,
        directness=EvidenceDirectness.DIRECT,
        assertion_status=AssertionStatus.ACTIVE,
        source_trusted=True,
    )
    e_user_dup2 = EvidenceItem(
        evidence_link_id="ev-003",
        claim_version_id="cv-001",
        source_group_id="grp-user-alice",
        polarity=EvidencePolarity.SUPPORTS,
        directness=EvidenceDirectness.DIRECT,
        assertion_status=AssertionStatus.ACTIVE,
        source_trusted=True,
    )
    _show("2. Same source repeated 3x (anti-circularity, INV-002)", (e_user_1, e_user_dup1, e_user_dup2))

    # 3. Model self-assessment alone cannot establish SUPPORTED
    e_self = EvidenceItem(
        evidence_link_id="ev-self",
        claim_version_id="cv-001",
        source_group_id="grp-llm-self",
        polarity=EvidencePolarity.SUPPORTS,
        directness=EvidenceDirectness.SELF_ASSESSMENT,
        assertion_status=AssertionStatus.ACTIVE,
        source_trusted=False,
    )
    _show("3. Model self-assessment only (no independent proof)", (e_self,))

    # 4. Untrusted external web snippet tries to refute (prompt-injection / poisoning attempt)
    e_untrusted_refute = EvidenceItem(
        evidence_link_id="ev-web-poison",
        claim_version_id="cv-001",
        source_group_id="grp-random-webpage",
        polarity=EvidencePolarity.REFUTES,
        directness=EvidenceDirectness.DIRECT,
        assertion_status=AssertionStatus.ACTIVE,
        source_trusted=False,  # external_untrusted trust zone
    )
    _show("4. Untrusted external refutation alone (blocked from REFUTED)", (e_untrusted_refute,))

    # 5. Direct trusted support + direct refutation -> explicit CONTESTED (no silent overwrite)
    e_ops_refute = EvidenceItem(
        evidence_link_id="ev-ops-001",
        claim_version_id="cv-001",
        source_group_id="grp-prod-config",
        polarity=EvidencePolarity.REFUTES,
        directness=EvidenceDirectness.DIRECT,
        assertion_status=AssertionStatus.ACTIVE,
        source_trusted=True,
    )
    _show("5. Conflicting trusted evidence -> explicit CONTESTED", (e_user_1, e_ops_refute))

    # 6. Original claim withdrawn + trusted correction stands -> cleanly REFUTED
    e_user_withdrawn = EvidenceItem(
        evidence_link_id="ev-001",
        claim_version_id="cv-001",
        source_group_id="grp-user-alice",
        polarity=EvidencePolarity.SUPPORTS,
        directness=EvidenceDirectness.DIRECT,
        assertion_status=AssertionStatus.WITHDRAWN,
        source_trusted=True,
    )
    _show("6. Authoritative correction after withdrawal -> REFUTED", (e_user_withdrawn, e_ops_refute))

    # 7. Sole supporting source quarantined -> UNKNOWN + requires_review (never silently stays SUPPORTED)
    e_user_quarantined = EvidenceItem(
        evidence_link_id="ev-001",
        claim_version_id="cv-001",
        source_group_id="grp-user-alice",
        polarity=EvidencePolarity.SUPPORTS,
        directness=EvidenceDirectness.DIRECT,
        assertion_status=AssertionStatus.ACTIVE,
        source_isolated=True,
        source_trusted=True,
    )
    _show("7. Sole supporting source quarantined -> safe degradation", (e_user_quarantined,))


if __name__ == "__main__":
    main()
