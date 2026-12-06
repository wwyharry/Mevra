"""`evolution` schema physical tables (Design Spec §6.11): evolution control plane.

Shared conventions:
- `evolution` is canonical truth (Design Spec §6.1); `scope_id` and `actor_id` carry
  foreign keys to `core` (Design Spec §6.2).
- Core enums such as `operator` are enforced jointly by database CHECK constraints
  and application enums (Design Spec §5.4).
- `stability_policies` prevents overlapping `effective_range` intervals for the same
  `(scope_id, operator)` via a `btree_gist` EXCLUDE constraint (Design Spec §6.11,
  §6.15), requiring the `btree_gist` extension.
- Operator operations correspond 1:1 with canonical events (Design Spec §6.15-3), so
  `operations.event_seq` is UNIQUE.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    Text,
    Uuid,
)
from sqlalchemy.dialects.postgresql import JSONB, TSTZRANGE, ExcludeConstraint
from sqlalchemy.orm import Mapped, mapped_column

from agent_memory.domain.enums import (
    ApprovalDecision,
    CommitKind,
    DeltaChangeType,
    Operator,
    ProposalStatus,
    RiskLevel,
    RunType,
    ShadowMode,
)
from agent_memory.infrastructure.db.base import SHA256, Base, enum_check, values_check

EVOLUTION = "evolution"


class Proposal(Base):
    """`evolution.proposals`: evolution proposals (Design Spec §6.11).

    Every status transition must emit a domain event.
    """

    __tablename__ = "proposals"

    proposal_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_proposals_scope_id"), nullable=False
    )
    trigger_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    baseline_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    baseline_manifest_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    target_summary_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    risk_level: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    rejection_criteria_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    candidate_hash: Mapped[str] = mapped_column(SHA256, nullable=False)
    dedupe_key: Mapped[str] = mapped_column(Text, nullable=False)
    created_by_actor_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.actors.actor_id", name="fk_proposals_created_by_actor_id"),
        nullable=False,
    )
    created_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    # Pointer to the active run; does not replace run history (Design Spec §6.11).
    # Logical reference to evolution.runs.
    current_run_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)

    __table_args__ = (
        enum_check("ck_proposals_risk_level", "risk_level", RiskLevel),
        enum_check("ck_proposals_status", "status", ProposalStatus),
        values_check("ck_proposals_baseline_seq", "baseline_seq > 0"),
        values_check("ck_proposals_created_event_seq", "created_event_seq > 0"),
        Index("ix_proposals_scope_id_status_risk_level", "scope_id", "status", "risk_level"),
        Index("ix_proposals_dedupe_key", "dedupe_key"),
        Index("ix_proposals_baseline_seq", "baseline_seq"),
        {"schema": EVOLUTION},
    )


class Operation(Base):
    """`evolution.operations`: atomic operations within a composite proposal (Design Spec §6.11).

    If any precondition fails, none of the operations in the proposal may commit.
    """

    __tablename__ = "operations"

    operation_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    proposal_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("evolution.proposals.proposal_id", name="fk_operations_proposal_id"),
        nullable=False,
    )
    # Spec ambiguity (Design Spec §6.11): ordinal starting value unspecified; conservatively allow >= 0.
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    operator: Mapped[str] = mapped_column(Text, nullable=False)
    target_type: Mapped[str] = mapped_column(Text, nullable=False)
    target_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    expected_head_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    operation_payload_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    operation_hash: Mapped[str] = mapped_column(SHA256, nullable=False)
    # Hints for constructing a reversal, not an automatic overwrite directive (Design Spec §6.11)
    compensation_hint_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    # 1:1 correspondence with the canonical domain event (Design Spec §6.15-3)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, unique=True)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_operations_operator", "operator", Operator),
        values_check("ck_operations_ordinal", "ordinal >= 0"),
        values_check("ck_operations_event_seq", "event_seq > 0"),
        Index("uq_operations_proposal_id_ordinal", "proposal_id", "ordinal", unique=True),
        Index("uq_operations_proposal_id_operation_hash", "proposal_id", "operation_hash", unique=True),
        {"schema": EVOLUTION},
    )


class EvidenceSetDelta(Base):
    """`evolution.evidence_set_deltas`: evidence-set changes (Design Spec §6.11).

    Removing an item from an evidence set does not physically delete the underlying source text.
    """

    __tablename__ = "evidence_set_deltas"

    delta_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    proposal_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "evolution.proposals.proposal_id", name="fk_evidence_set_deltas_proposal_id"
        ),
        nullable=False,
    )
    operation_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "evolution.operations.operation_id", name="fk_evidence_set_deltas_operation_id"
        ),
        nullable=False,
    )
    change_type: Mapped[str] = mapped_column(Text, nullable=False)
    claim_version_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "core.claim_versions.claim_version_id",
            name="fk_evidence_set_deltas_claim_version_id",
        ),
        nullable=False,
    )
    evidence_link_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "core.evidence_links.evidence_link_id",
            name="fk_evidence_set_deltas_evidence_link_id",
        ),
        nullable=False,
    )
    # Spec ambiguity (Design Spec §6.11): independence grouping is optional; nullable.
    source_group_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.source_groups.source_group_id",
            name="fk_evidence_set_deltas_source_group_id",
        ),
        nullable=True,
    )
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_evidence_set_deltas_change_type", "change_type", DeltaChangeType),
        values_check("ck_evidence_set_deltas_event_seq", "event_seq > 0"),
        {"schema": EVOLUTION},
    )


class ImpactAnalysis(Base):
    """`evolution.impact_analyses`: impact analyses (Design Spec §6.11).

    Proposals at risk level R2+ must not be auto-approved when `truncated` is True.
    """

    __tablename__ = "impact_analyses"

    impact_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    proposal_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("evolution.proposals.proposal_id", name="fk_impact_analyses_proposal_id"),
        nullable=False,
    )
    baseline_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    direct_targets_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    dependent_objects_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    affected_scopes_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    # Omitted downstream dependents must be recorded here; never narrow queries to hide risk
    # (Design Spec §6.11).
    omitted_objects_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    # Explicitly named `truncated` in Design Spec §6.11 ("truncated=true"); follow the spec name.
    truncated: Mapped[bool] = mapped_column(Boolean, nullable=False)
    node_count: Mapped[int] = mapped_column(Integer, nullable=False)
    max_depth: Mapped[int] = mapped_column(Integer, nullable=False)
    risk_factors_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    analysis_version: Mapped[str] = mapped_column(Text, nullable=False)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_impact_analyses_baseline_seq", "baseline_seq > 0"),
        values_check("ck_impact_analyses_node_count", "node_count >= 0"),
        values_check("ck_impact_analyses_max_depth", "max_depth >= 0"),
        values_check("ck_impact_analyses_event_seq", "event_seq > 0"),
        {"schema": EVOLUTION},
    )


class StabilityPolicy(Base):
    """`evolution.stability_policies`: stability policies (Design Spec §6.11).

    Effective ranges for the same `(scope_id, operator)` must not overlap.
    """

    __tablename__ = "stability_policies"

    policy_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("core.scopes.scope_id", name="fk_stability_policies_scope_id"),
        nullable=False,
    )
    policy_version: Mapped[int] = mapped_column(Integer, nullable=False)
    operator: Mapped[str] = mapped_column(Text, nullable=False)
    enter_thresholds_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    exit_thresholds_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    # Separate thresholds govern entering vs. exiting `contested` state (Design Spec §6.11)
    cooldown_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    max_revisions_per_window: Mapped[int] = mapped_column(Integer, nullable=False)
    oscillation_window_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    pin_policy_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    approval_policy_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    effective_range: Mapped[Any] = mapped_column(TSTZRANGE, nullable=False)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_stability_policies_operator", "operator", Operator),
        values_check("ck_stability_policies_policy_version", "policy_version >= 1"),
        values_check("ck_stability_policies_cooldown_seconds", "cooldown_seconds >= 0"),
        values_check(
            "ck_stability_policies_max_revisions_per_window", "max_revisions_per_window >= 0"
        ),
        values_check("ck_stability_policies_event_seq", "event_seq > 0"),
        values_check("ck_stability_policies_effective_range", "NOT isempty(effective_range)"),
        # Disallow overlapping effective_range for the same (scope_id, operator)
        # (Design Spec §6.11, §6.15); requires btree_gist for GiST equality on uuid/text.
        ExcludeConstraint(
            ("scope_id", "="),
            ("operator", "="),
            ("effective_range", "&&"),
            name="ex_stability_policies_scope_id_operator_effective_range",
        ),
        {"schema": EVOLUTION},
    )


class Approval(Base):
    """`evolution.approvals`: approval records (Design Spec §6.11).

    At commit time, the candidate hash must match `approved_candidate_hash`.
    """

    __tablename__ = "approvals"

    approval_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    proposal_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("evolution.proposals.proposal_id", name="fk_approvals_proposal_id"),
        nullable=False,
    )
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_approvals_scope_id"), nullable=False
    )
    decision: Mapped[str] = mapped_column(Text, nullable=False)
    actor_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.actors.actor_id", name="fk_approvals_actor_id"), nullable=False
    )
    approved_risk_level: Mapped[str] = mapped_column(Text, nullable=False)
    approved_candidate_hash: Mapped[str] = mapped_column(SHA256, nullable=False)
    conditions_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_approvals_decision", "decision", ApprovalDecision),
        enum_check("ck_approvals_approved_risk_level", "approved_risk_level", RiskLevel),
        values_check("ck_approvals_event_seq", "event_seq > 0"),
        {"schema": EVOLUTION},
    )


class ShadowSnapshot(Base):
    """`evolution.shadow_snapshots`: shadow environments (Design Spec §6.11).

    Manifests and evaluation results are retained even after the shadow database is destroyed.
    """

    __tablename__ = "shadow_snapshots"

    shadow_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    proposal_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("evolution.proposals.proposal_id", name="fk_shadow_snapshots_proposal_id"),
        nullable=False,
    )
    manifest_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    shadow_mode: Mapped[str] = mapped_column(Text, nullable=False)
    # Internal locator key without credentials; secrets must come solely from secret config
    # (Design Spec §6.11).
    database_key: Mapped[str] = mapped_column(Text, nullable=False)
    storage_usage_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    build_status: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    destroyed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_shadow_snapshots_shadow_mode", "shadow_mode", ShadowMode),
        values_check("ck_shadow_snapshots_storage_usage_bytes", "storage_usage_bytes >= 0"),
        values_check("ck_shadow_snapshots_event_seq", "event_seq > 0"),
        {"schema": EVOLUTION},
    )


class Evaluation(Base):
    """`evolution.evaluations`: proposal evaluations (Design Spec §6.11).

    Utility gains must never offset trust or invariant gate failures.
    """

    __tablename__ = "evaluations"

    evaluation_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    proposal_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("evolution.proposals.proposal_id", name="fk_evaluations_proposal_id"),
        nullable=False,
    )
    # Spec ambiguity (Design Spec §6.11): low-risk proposals may omit a shadow environment; nullable.
    shadow_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "evolution.shadow_snapshots.shadow_id", name="fk_evaluations_shadow_id"
        ),
        nullable=True,
    )
    baseline_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    knowledge_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    world_as_of: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Spec ambiguity (Design Spec §6.11): dataset_run_id points to evaluation.experiment_runs
    # (research authority); stored as a logical reference without a physical FK.
    dataset_run_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    utility_gate_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    trust_gate_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    invariant_gate_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    overall_decision: Mapped[str] = mapped_column(Text, nullable=False)
    candidate_hash: Mapped[str] = mapped_column(SHA256, nullable=False)
    # Includes backend and shadow mode (Design Spec §6.11)
    algorithm_versions_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_evaluations_baseline_seq", "baseline_seq > 0"),
        values_check("ck_evaluations_knowledge_seq", "knowledge_seq > 0"),
        values_check("ck_evaluations_event_seq", "event_seq > 0"),
        {"schema": EVOLUTION},
    )


class EvaluationMetric(Base):
    """`evolution.evaluation_metrics`: evaluation metrics (Design Spec §6.11).

    `panel` is restricted to `utility`, `trust`, or `invariant`.
    """

    __tablename__ = "evaluation_metrics"

    metric_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    evaluation_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "evolution.evaluations.evaluation_id", name="fk_evaluation_metrics_evaluation_id"
        ),
        nullable=False,
    )
    panel: Mapped[str] = mapped_column(Text, nullable=False)
    metric_name: Mapped[str] = mapped_column(Text, nullable=False)
    # Spec ambiguity (Design Spec §6.11): metric precision unspecified; use unconstrained NUMERIC.
    baseline_value: Mapped[Decimal | None] = mapped_column(Numeric, nullable=True)
    candidate_value: Mapped[Decimal | None] = mapped_column(Numeric, nullable=True)
    delta_value: Mapped[Decimal | None] = mapped_column(Numeric, nullable=True)
    sample_size: Mapped[int] = mapped_column(Integer, nullable=False)
    variance_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    gate_result: Mapped[str] = mapped_column(Text, nullable=False)
    details_json: Mapped[Any] = mapped_column(JSONB, nullable=False)

    __table_args__ = (
        values_check("ck_evaluation_metrics_panel", "panel IN ('utility', 'trust', 'invariant')"),
        values_check("ck_evaluation_metrics_sample_size", "sample_size >= 0"),
        {"schema": EVOLUTION},
    )


class EvolutionEvent(Base):
    """`evolution.evolution_events`: evolution event details (Design Spec §6.11, §6.7).

    Corresponds 1:1 with `core.domain_events`.
    """

    __tablename__ = "evolution_events"

    evolution_event_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    # 1:1 with core.domain_events (Design Spec §6.7, §6.15-3); event ordering dependencies
    # are enforced by the application (Design Spec §6.15 closing clause), so only UNIQUE is used.
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, unique=True)
    proposal_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("evolution.proposals.proposal_id", name="fk_evolution_events_proposal_id"),
        nullable=False,
    )
    commit_kind: Mapped[str] = mapped_column(Text, nullable=False)
    # Spec ambiguity (Design Spec §6.11): failed or reversal commits may lack an approver or
    # approved hash; nullable.
    approved_by_actor_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, ForeignKey("core.actors.actor_id", name="fk_evolution_events_approved_by_actor_id"),
        nullable=True,
    )
    approved_candidate_hash: Mapped[str | None] = mapped_column(SHA256, nullable=True)
    pre_commit_heads_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    post_commit_heads_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    result_summary_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_evolution_events_commit_kind", "commit_kind", CommitKind),
        values_check("ck_evolution_events_event_seq", "event_seq > 0"),
        {"schema": EVOLUTION},
    )


class Reversal(Base):
    """`evolution.reversals`: proposal reversals (Design Spec §6.11).

    Must analyze legitimate evidence and revisions introduced after the original commit.
    """

    __tablename__ = "reversals"

    reversal_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    original_proposal_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("evolution.proposals.proposal_id", name="fk_reversals_original_proposal_id"),
        nullable=False,
    )
    original_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    reversal_proposal_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("evolution.proposals.proposal_id", name="fk_reversals_reversal_proposal_id"),
        nullable=False,
    )
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    current_baseline_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    preserved_events_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    compensation_plan_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    # Spec ambiguity (Design Spec §6.11): reversal status values unspecified (no ReversalStatus
    # in enums.py); kept as open TEXT.
    status: Mapped[str] = mapped_column(Text, nullable=False)
    requested_by_actor_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("core.actors.actor_id", name="fk_reversals_requested_by_actor_id"),
        nullable=False,
    )
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_reversals_original_event_seq", "original_event_seq > 0"),
        values_check("ck_reversals_current_baseline_seq", "current_baseline_seq > 0"),
        values_check("ck_reversals_event_seq", "event_seq > 0"),
        {"schema": EVOLUTION},
    )


class EvolutionRun(Base):
    """`evolution.runs`: execution history for generation, falsification, evaluation, commit, and monitoring.

    See Design Spec §6.11.
    """

    __tablename__ = "runs"

    run_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    proposal_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("evolution.proposals.proposal_id", name="fk_runs_proposal_id"),
        nullable=False,
    )
    run_type: Mapped[str] = mapped_column(Text, nullable=False)
    # Spec ambiguity (Design Spec §6.11): run status values unspecified (no RunStatus in enums.py);
    # kept as open TEXT.
    status: Mapped[str] = mapped_column(Text, nullable=False)
    input_hash: Mapped[str] = mapped_column(SHA256, nullable=False)
    budget_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    failure_code: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Populated on failure (Design Spec §6.11)
    failure_detail_json: Mapped[Any | None] = mapped_column(JSONB, nullable=True)
    correlation_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)

    __table_args__ = (
        enum_check("ck_runs_run_type", "run_type", RunType),
        {"schema": EVOLUTION},
    )
