"""Operator implementation contracts and normalization (Design Spec §13.3, §13.2).

- One contract entry per operator: canonical result, key preconditions, and read effect;
- `normalize_operation` produces the canonical Operation representation whose hash binds
  targets, parameters, and expected version heads; model explanation fields
  (`explanation`, `rationale`, etc.) are excluded from hashing while parameter changes
  always produce a new hash;
- `check_preconditions` runs both during proposal validation and again before commit
  (for composite operators, every step must satisfy its preconditions or none commit;
  Design Spec §13.3);
- `current_head` / `check_expected_head` implement expected-head version checks;
- `delete` never enters the ordinary auto-evolution approval path (it must use the
  Chapter 15 authorized deletion protocol).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from agent_memory.application.events import canonical_json
from agent_memory.domain.enums import Operator
from agent_memory.domain.errors import (
    InvariantViolationError,
    ResourceNotFoundError,
    ScopeForbiddenError,
    ValidationError,
)
from agent_memory.domain.value_objects import sha256_hex
from agent_memory.infrastructure.db.models_core import (
    Claim,
    ClaimVersion,
    Pattern,
    Procedure,
    Source,
)

#: Canonical Operation representation version (bump on format change; old hashes cannot be reused)
OPERATION_NORMALIZATION_VERSION = "operation-norm-v1"

#: Model explanation keys excluded from hashing (§13.2: prose may change display only)
EXPLANATION_KEYS: frozenset[str] = frozenset(
    {"explanation", "rationale", "display_text", "note", "comment", "summary_text"}
)

#: Metadata keys permitted for `annotate` (§13.3: annotate must not alter core claim semantics)
ANNOTATE_METADATA_KEYS: frozenset[str] = frozenset(
    {"metadata", "labels", "context", "locator", "explanation", "note", "relation"}
)

#: Keys supplying new evidence required by `revise` (§13.3: revise requires new evidence)
REVISE_NEW_EVIDENCE_KEYS: tuple[str, ...] = ("new_evidence", "evidence_refs", "based_on_evidence")

#: Representational operators (§13.3: alter reading projections only, never beliefs)
REPRESENTATIONAL_OPERATORS: frozenset[Operator] = frozenset(
    {Operator.REINDEX, Operator.RECOMPOSE}
)


@dataclass(frozen=True, slots=True)
class OperatorContract:
    """One row of the operator contract table (Design Spec §13.3)."""

    operator: Operator
    #: Canonical result (§13.3 "Canonical Result" column)
    canonical_result: str
    #: Key preconditions (§13.3 "Key Preconditions" column)
    key_preconditions: str
    #: Read effect (§13.3 "Read Effect" column)
    read_effect: str
    #: Semantic operators must be compensable; ambiguous reversal elevates risk (§13.3)
    requires_compensation: bool


#: Operator implementation contract table (Design Spec §13.3 baseline)
OPERATOR_CONTRACTS: dict[Operator, OperatorContract] = {
    op.operator: op
    for op in (
        OperatorContract(
            Operator.ANNOTATE,
            "New metadata or contextual relation",
            "Does not alter core claim semantics",
            "Adds explanatory and locator context",
            False,
        ),
        OperatorContract(
            Operator.LINK,
            "New EvidenceLink or dependency edge",
            "Both endpoint versions, Scope, and relation type are explicit",
            "Participates in evidence expansion",
            True,
        ),
        OperatorContract(
            Operator.REVISE,
            "New ClaimVersion and, when needed, new BeliefRevision",
            "Predecessor head matches and new supporting evidence is provided",
            "Older versions remain replayable",
            True,
        ),
        OperatorContract(
            Operator.SPLIT,
            "Multiple child Claims/Patterns and identity mapping",
            "Preserves original meaning jointly without dropping shared conditions",
            "Children are verified independently without double-counting evidence",
            True,
        ),
        OperatorContract(
            Operator.MERGE,
            "Unified identity mapping and new version",
            "Same identity, compatible semantics, definitions, and valid time",
            "Former identities remain auditable instead of physically deleted",
            True,
        ),
        OperatorContract(
            Operator.GENERALIZE,
            "New PatternVersion",
            "Supports, holdout, counterexamples, and unknown regions are complete",
            "Explicitly marks extrapolated coverage",
            True,
        ),
        OperatorContract(
            Operator.SPECIALIZE,
            "Narrowed PatternVersion or specialized child Pattern",
            "Counterexample lies within claimed coverage; valid experience is preserved",
            "Reduces out-of-coverage misuse",
            True,
        ),
        OperatorContract(
            Operator.RETRACT,
            "Retraction assertion or availability change",
            "Core commonality no longer holds or supporting basis is invalidated",
            "Excluded from active knowledge on default reads",
            True,
        ),
        OperatorContract(
            Operator.QUARANTINE,
            "Source or object quarantine assertion",
            "Security risk or contamination signal present",
            "Suspends normal recall and promotion",
            True,
        ),
        OperatorContract(
            Operator.ARCHIVE,
            "Retains history while leaving default active set",
            "Explicit retention policy exists",
            "Restorable for audit queries",
            True,
        ),
        OperatorContract(
            Operator.DELETE,
            "Physical purge and Tombstone",
            "Explicit user authorization and deletion propagation plan",
            "Plaintext is unrecoverable online",
            False,
        ),
        OperatorContract(
            Operator.PROMOTE,
            "New ProcedureVersion with higher reuse level",
            "Multiple reliable experiences, holdout, permission ceiling, and stop conditions pass",
            "Default reuse within bounded Scope",
            True,
        ),
        OperatorContract(
            Operator.DEMOTE,
            "New ProcedureVersion with lower reuse level",
            "Risk, failure, or environment drift detected",
            "Rapidly exits default execution",
            True,
        ),
        OperatorContract(
            Operator.REINDEX,
            "New retrieval projection version",
            "Canonical semantics unchanged",
            "Affects candidate recall only",
            False,
        ),
        OperatorContract(
            Operator.RECOMPOSE,
            "New Summary or reading-template projection",
            "Source anchoring and coverage checks pass",
            "Affects reading organization and cost only",
            False,
        ),
    )
}


def strip_explanation(value: Any) -> Any:
    """Recursively strip explanatory keys (§13.2: model prose must not affect hashes)."""
    if isinstance(value, dict):
        return {
            k: strip_explanation(v) for k, v in value.items() if k not in EXPLANATION_KEYS
        }
    if isinstance(value, list):
        return [strip_explanation(v) for v in value]
    return value


def normalize_operation(spec: dict[str, Any], ordinal: int) -> dict[str, Any]:
    """Build the canonical Operation representation (Design Spec §13.2).

    Accepts a dict dumped from `dto.OperationSpec` and emits a deterministic structure for
    `operation_hash` and `candidate_hash` with explanatory keys stripped.
    """
    operator = Operator.safe_parse(spec["operator"])
    payload = strip_explanation(dict(spec.get("operation_payload_json") or {}))
    return {
        "normalization_version": OPERATION_NORMALIZATION_VERSION,
        "ordinal": ordinal,
        "operator": operator.value,
        "target_type": str(spec["target_type"]),
        "target_id": str(spec["target_id"]),
        "expected_head_json": dict(spec.get("expected_head_json") or {}),
        "operation_payload_json": payload,
        "compensation_hint_json": strip_explanation(
            dict(spec.get("compensation_hint_json") or {})
        ),
    }


def operation_hash(normalized: dict[str, Any]) -> str:
    """Compute the semantic hash of an Operation (parameter changes yield a new hash; §13.2)."""
    return sha256_hex(canonical_json(normalized))


def normalized_from_row(row: Any) -> dict[str, Any]:
    """Rebuild canonical Operation representation from an `evolution.operations` row for hash re-checks."""
    return normalize_operation(
        {
            "operator": row.operator,
            "target_type": row.target_type,
            "target_id": str(row.target_id),
            "expected_head_json": dict(row.expected_head_json),
            "operation_payload_json": dict(row.operation_payload_json),
            "compensation_hint_json": dict(row.compensation_hint_json),
        },
        row.ordinal,
    )


# --------------------------------------------------------------------------- #
# Preconditions (§13.3; verified both at proposal validation and pre-commit)
# --------------------------------------------------------------------------- #
def check_preconditions(
    session: Session,
    normalized: dict[str, Any],
    *,
    scope_id: str,
) -> None:
    """Validate operator contract preconditions and raise a domain error on failure (§13.3).

    Performs deterministic checks only (no model calls inside transactions; INV-016).
    Model-dependent gates (Pattern coverage, Procedure promotion) run in `patterns`/`procedures`.
    """
    operator = Operator.safe_parse(normalized["operator"])
    if operator is Operator.DELETE:
        raise ValidationError(
            "delete cannot enter the standard auto-evolution approval path "
            "(Design Spec §13.3; must use Chapter 15 authorized deletion protocol)",
            context={"operator": operator.value},
        )
    contract = OPERATOR_CONTRACTS[operator]
    target_type = normalized["target_type"]
    target_id = normalized["target_id"]
    payload = normalized["operation_payload_json"]

    # Target must exist in canonical store (blast radius starts from real targets; §13.5)
    if target_type not in {"projection"}:
        _require_target(session, target_type, target_id, scope_id)

    if operator is Operator.ANNOTATE:
        illegal = set(payload) - ANNOTATE_METADATA_KEYS
        if illegal:
            raise InvariantViolationError(
                "annotate must not alter core claim semantics (Design Spec §13.3)",
                context={"illegal_keys": sorted(illegal)},
            )
    elif operator is Operator.LINK:
        for key in ("segment_id", "polarity", "directness"):
            if not payload.get(key):
                raise ValidationError(f"link payload missing {key}", context={"key": key})
    elif operator is Operator.REVISE:
        if not payload.get("content_text"):
            raise ValidationError("revise requires content_text")
        if not any(payload.get(key) for key in REVISE_NEW_EVIDENCE_KEYS):
            raise ValidationError(
                "revise precondition requires new evidence (Design Spec §13.3)",
                context={"expected_keys": list(REVISE_NEW_EVIDENCE_KEYS)},
            )
    elif operator is Operator.SPLIT:
        subs = payload.get("sub_claims") or []
        if len(subs) < 2:
            raise ValidationError("split requires >= 2 sub_claims")
        if "shared_conditions" not in payload:
            raise InvariantViolationError(
                "split must not drop shared conditions (Design Spec §13.3): "
                "payload must include shared_conditions"
            )
    elif operator is Operator.MERGE:
        _check_merge_compatibility(session, target_type, target_id, payload)
    elif operator is Operator.GENERALIZE:
        for key in (
            "observation_coverage",
            "claimed_coverage",
            "unknown_regions",
            "exceptions",
        ):
            if key not in payload:
                raise ValidationError(
                    "generalize requires all four coverage elements (Design Spec §13.11)",
                    context={"missing": key},
                )
    elif operator is Operator.SPECIALIZE:
        if "claimed_coverage" not in payload:
            raise ValidationError("specialize requires narrowed claimed_coverage")
        if "preserved_observations" not in payload:
            raise InvariantViolationError(
                "specialize must preserve valid experiences (Design Spec §13.3): "
                "payload.preserved_observations"
            )
    elif operator in (Operator.RETRACT, Operator.QUARANTINE, Operator.ARCHIVE):
        if not payload.get("reason"):
            raise ValidationError(f"{operator.value} requires payload.reason")
    elif operator in (Operator.PROMOTE, Operator.DEMOTE):
        if not payload.get("promotion_level"):
            raise ValidationError(f"{operator.value} requires payload.promotion_level")
    elif operator in REPRESENTATIONAL_OPERATORS:
        illegal = set(payload) & {"content_text", "content_json", "epistemic_status"}
        if illegal:
            raise InvariantViolationError(
                "representational evolution changes projections only (INV-024): "
                "payload must not modify belief fields",
                context={"illegal_keys": sorted(illegal)},
            )
        if not payload.get("projection"):
            raise ValidationError(f"{operator.value} requires payload.projection")
    _ = contract  # Contract table is pinned per operator; keep reference explicitly.


def _require_target(
    session: Session, target_type: str, target_id: str, scope_id: str
) -> Any:
    """Verify target exists and belongs to the proposal Scope (cross-scope escalates risk separately)."""
    try:
        tid = uuid.UUID(target_id)
    except ValueError as exc:
        raise ValidationError("invalid target_id", context={"target_id": target_id}) from exc
    model_by_type: dict[str, type] = {
        "claim": Claim,
        "claim_version": ClaimVersion,
        "pattern": Pattern,
        "procedure": Procedure,
        "source": Source,
    }
    model = model_by_type.get(target_type)
    if model is None:
        # Other target types (e.g., projection) are validated by their dedicated contract.
        return None
    row = session.get(model, tid)
    if row is None:
        raise ResourceNotFoundError(
            "operation target not found",
            context={"target_type": target_type, "target_id": target_id},
        )
    row_scope = str(getattr(row, "scope_id", scope_id))
    if row_scope != scope_id:
        raise ScopeForbiddenError(
            "operation target belongs to another scope",
            context={"target_type": target_type, "target_id": target_id},
        )
    return row


def _check_merge_compatibility(
    session: Session, target_type: str, target_id: str, payload: dict[str, Any]
) -> None:
    """Enforce `merge` compatibility rules (§13.3): same identity, semantics, definitions, and valid time.

    Adversarial case (§19.7): same subject with different time, units, or conditions must be
    rejected. Deterministic proxy: identical `subject_key` + identical normalized content hash
    + compatible `valid_range`.
    """
    if target_type != "claim":
        raise ValidationError("merge target must be a claim")
    sources = [str(s) for s in (payload.get("source_claim_ids") or [])]
    if not sources:
        raise ValidationError("merge requires payload.source_claim_ids")
    primary = session.get(Claim, uuid.UUID(target_id))
    if primary is None:
        raise ResourceNotFoundError("merge target claim not found")
    heads: dict[str, ClaimVersion] = {}
    for cid in [target_id, *sources]:
        claim = session.get(Claim, uuid.UUID(cid))
        if claim is None:
            raise ResourceNotFoundError("merge source claim not found", context={"claim_id": cid})
        if claim.subject_key != primary.subject_key or claim.claim_type != primary.claim_type:
            raise InvariantViolationError(
                "merge precondition 'same identity' failed (Design Spec §13.3)",
                context={"claim_id": cid, "reason": "subject_key/claim_type mismatch"},
            )
        head = _claim_head(session, cid)
        heads[cid] = head
    primary_head = heads[target_id]
    for cid, head in heads.items():
        if head.content_hash != primary_head.content_hash:
            raise InvariantViolationError(
                "merge precondition 'compatible semantics/definitions' failed "
                "(Design Spec §13.3; §19.7 adversarial case: differing time/units/conditions)",
                context={"claim_id": cid, "reason": "content_hash mismatch"},
            )
        if not _ranges_compatible(primary_head.valid_range, head.valid_range):
            raise InvariantViolationError(
                "merge precondition 'compatible valid time' failed (Design Spec §13.3)",
                context={"claim_id": cid, "reason": "valid_range incompatible"},
            )


def _claim_head(session: Session, claim_id: str) -> ClaimVersion:
    stmt = (
        select(ClaimVersion)
        .where(ClaimVersion.claim_id == uuid.UUID(claim_id))
        .order_by(ClaimVersion.version_no.desc())
        .limit(1)
    )
    head = session.execute(stmt).scalar_one_or_none()
    if head is None:
        raise ResourceNotFoundError("claim has no versions", context={"claim_id": claim_id})
    return head


def _ranges_compatible(a: Any, b: Any) -> bool:
    """Return whether two `[)` tstzranges are time-compatible (overlapping or equal)."""
    return bool(a.overlaps(b) or a == b)


# --------------------------------------------------------------------------- #
# Version-head pre-check (§13.7: every Operation's target head matches expected_head_json)
# --------------------------------------------------------------------------- #
def current_head(session: Session, target_type: str, target_id: str) -> dict[str, Any]:
    """Return the current version head of a target (compared against `expected_head_json`)."""
    if target_type == "claim":
        head = _claim_head(session, target_id)
        return {
            "version_no": head.version_no,
            "claim_version_id": str(head.claim_version_id),
            "content_hash": head.content_hash,
        }
    if target_type == "pattern":
        from agent_memory.infrastructure.db.models_core import PatternVersion

        stmt = (
            select(PatternVersion)
            .where(PatternVersion.pattern_id == uuid.UUID(target_id))
            .order_by(PatternVersion.version_no.desc())
            .limit(1)
        )
        head = session.execute(stmt).scalar_one_or_none()
        if head is None:
            return {"version_no": 0}
        return {"version_no": head.version_no, "pattern_version_id": str(head.pattern_version_id)}
    if target_type == "procedure":
        from agent_memory.infrastructure.db.models_core import ProcedureVersion

        stmt = (
            select(ProcedureVersion)
            .where(ProcedureVersion.procedure_id == uuid.UUID(target_id))
            .order_by(ProcedureVersion.version_no.desc())
            .limit(1)
        )
        head = session.execute(stmt).scalar_one_or_none()
        if head is None:
            return {"version_no": 0}
        return {
            "version_no": head.version_no,
            "promotion_level": head.promotion_level,
            "procedure_version_id": str(head.procedure_version_id),
        }
    if target_type == "claim_version":
        row = session.get(ClaimVersion, uuid.UUID(target_id))
        return {"claim_version_id": str(row.claim_version_id) if row else None}
    return {}


def check_expected_head(
    session: Session, normalized: dict[str, Any], *, require: bool = True
) -> dict[str, Any]:
    """Compare `expected_head_json` against current head; raise `BaselineConflictError` on mismatch.

    Semantic operators must provide `expected_head_json` (`require=True`); representational
    operators may omit it.
    """
    expected = dict(normalized.get("expected_head_json") or {})
    target_type = normalized["target_type"]
    if not expected:
        if require and Operator.safe_parse(normalized["operator"]) not in (
            REPRESENTATIONAL_OPERATORS | {Operator.ANNOTATE}
        ):
            raise ValidationError(
                "semantic operation requires expected_head_json (Design Spec §13.2 target version head)",
                context={"target_type": target_type},
            )
        return current_head(session, target_type, normalized["target_id"])
    actual = current_head(session, target_type, normalized["target_id"])
    for key, value in expected.items():
        if key not in actual or actual[key] != value:
            from agent_memory.domain.errors import BaselineConflictError

            raise BaselineConflictError(
                "operation expected_head mismatch (Design Spec §13.7)",
                context={
                    "target_type": target_type,
                    "target_id": normalized["target_id"],
                    "expected": expected,
                    "actual": actual,
                },
            )
    return actual


def semantic_targets(normalized: dict[str, Any]) -> list[tuple[str, str]]:
    """Return canonical targets affected by an operation (used by impact analysis and pin checks)."""
    targets = [(normalized["target_type"], normalized["target_id"])]
    payload = normalized["operation_payload_json"]
    for key in ("source_claim_ids", "sub_claims"):
        for item in payload.get(key) or []:
            if isinstance(item, dict) and "claim_id" in item:
                targets.append(("claim", str(item["claim_id"])))
            else:
                targets.append(("claim", str(item)))
    return targets


@dataclass(slots=True)
class OperationPlan:
    """Ordered canonical composite operator plan for a proposal (all-or-nothing commit)."""

    normalized_ops: list[dict[str, Any]] = field(default_factory=list)

    @property
    def operators(self) -> tuple[Operator, ...]:
        return tuple(Operator.safe_parse(op["operator"]) for op in self.normalized_ops)


__all__ = [
    "ANNOTATE_METADATA_KEYS",
    "EXPLANATION_KEYS",
    "OPERATION_NORMALIZATION_VERSION",
    "OPERATOR_CONTRACTS",
    "OperationPlan",
    "REPRESENTATIONAL_OPERATORS",
    "check_expected_head",
    "check_preconditions",
    "current_head",
    "normalize_operation",
    "normalized_from_row",
    "operation_hash",
    "semantic_targets",
    "strip_explanation",
]
