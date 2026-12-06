"""Canonical domain event type registry (Design Spec §6.7).

One atomic canonical commit = one database transaction = N `core.domain_events` (one event per
canonical mutation, sharing `correlation_id` and the same idempotency-key prefix). Event schema
upgrades must provide backward-compatible read converters: `event_version` tags each schema version.
This module is the shared naming contract written by `application` and consumed by
`projection`/`workers`; individual modules must not invent ad-hoc event strings.

Payload conventions (`payload_json`):
- Prefer referencing canonical records (`resource_type` + `resource_id`) rather than duplicating
  large Artifact bodies;
- After authorized deletion, redact `payload_sha256` and body content per policy (Design Spec §15.5
  event ledger redaction).
"""

from __future__ import annotations

# --------------------------------------------------------------------------- #
# Capture and experience (M1)
# --------------------------------------------------------------------------- #
SCOPE_CREATED = "ScopeCreated"
ACTOR_REGISTERED = "ActorRegistered"
SOURCE_REGISTERED = "SourceRegistered"
SOURCE_ASSERTION_ADDED = "SourceAssertionAdded"
SOURCE_QUARANTINED = "SourceQuarantined"
ARTIFACT_CAPTURED = "ArtifactCaptured"
ARTIFACT_DELETED = "ArtifactDeleted"
SEGMENT_RECORDED = "SegmentRecorded"
EPISODE_CREATED = "EpisodeCreated"
OBSERVATION_RECORDED = "ObservationRecorded"

# --------------------------------------------------------------------------- #
# Memory formation (M1)
# --------------------------------------------------------------------------- #
CLAIM_CREATED = "ClaimCreated"
CLAIM_VERSION_APPENDED = "ClaimVersionAppended"
EVIDENCE_LINK_ADDED = "EvidenceLinkAdded"
EVIDENCE_LINK_WITHDRAWN = "EvidenceLinkWithdrawn"
BELIEF_REVISION_APPENDED = "BeliefRevisionAppended"
PIN_ASSERTED = "PinAsserted"

# --------------------------------------------------------------------------- #
# Judgments, verification, and attribution (M3)
# --------------------------------------------------------------------------- #
JUDGMENT_REGISTERED = "JudgmentRegistered"
VERIFICATION_PLAN_REGISTERED = "VerificationPlanRegistered"
VERIFICATION_PLAN_STATUS_CHANGED = "VerificationPlanStatusChanged"
OUTCOME_RECORDED = "OutcomeRecorded"
OUTCOME_CORRECTED = "OutcomeCorrected"
ATTRIBUTION_RECORDED = "AttributionRecorded"

# --------------------------------------------------------------------------- #
# Evolution (M4-M6)
# --------------------------------------------------------------------------- #
EVOLUTION_PROPOSED = "EvolutionProposed"
EVOLUTION_STATUS_CHANGED = "EvolutionStatusChanged"
EVOLUTION_APPROVED = "EvolutionApproved"
EVOLUTION_REJECTED = "EvolutionRejected"
EVOLUTION_COMMITTED = "EvolutionCommitted"
REVERSAL_REQUESTED = "ReversalRequested"
REVERSAL_COMMITTED = "ReversalCommitted"
PATTERN_CREATED = "PatternCreated"
PATTERN_VERSION_APPENDED = "PatternVersionAppended"
PROCEDURE_VERSION_APPENDED = "ProcedureVersionAppended"

# --------------------------------------------------------------------------- #
# Deletion and retention (M4)
# --------------------------------------------------------------------------- #
DELETION_REQUESTED = "DeletionRequested"
CONTENT_DELETED = "ContentDeleted"
RETENTION_SWEEP_COMPLETED = "RetentionSweepCompleted"

#: All registered event types (readers encountering unknown values must safely degrade and log a protocol
#: error, Design Spec §5.4)
ALL_EVENT_TYPES: frozenset[str] = frozenset(
    {
        SCOPE_CREATED,
        ACTOR_REGISTERED,
        SOURCE_REGISTERED,
        SOURCE_ASSERTION_ADDED,
        SOURCE_QUARANTINED,
        ARTIFACT_CAPTURED,
        ARTIFACT_DELETED,
        SEGMENT_RECORDED,
        EPISODE_CREATED,
        OBSERVATION_RECORDED,
        CLAIM_CREATED,
        CLAIM_VERSION_APPENDED,
        EVIDENCE_LINK_ADDED,
        EVIDENCE_LINK_WITHDRAWN,
        BELIEF_REVISION_APPENDED,
        PIN_ASSERTED,
        JUDGMENT_REGISTERED,
        VERIFICATION_PLAN_REGISTERED,
        VERIFICATION_PLAN_STATUS_CHANGED,
        OUTCOME_RECORDED,
        OUTCOME_CORRECTED,
        ATTRIBUTION_RECORDED,
        EVOLUTION_PROPOSED,
        EVOLUTION_STATUS_CHANGED,
        EVOLUTION_APPROVED,
        EVOLUTION_REJECTED,
        EVOLUTION_COMMITTED,
        REVERSAL_REQUESTED,
        REVERSAL_COMMITTED,
        PATTERN_CREATED,
        PATTERN_VERSION_APPENDED,
        PROCEDURE_VERSION_APPENDED,
        DELETION_REQUESTED,
        CONTENT_DELETED,
        RETENTION_SWEEP_COMPLETED,
    }
)

#: Current event schema version; upgrades must preserve legacy event parsers (Design Spec §17.7)
EVENT_SCHEMA_VERSION = 1
