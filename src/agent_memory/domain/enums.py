"""Core enums (Design Spec §5.4).

Core enums are jointly enforced by database check constraints and application enums; arbitrary
strings must not enter constrained columns. Adding an enum value constitutes a protocol upgrade;
readers encountering unknown values must safely degrade and log a protocol error rather than
silently falling back to a default — use `parse_enum` / `Enum.safe_parse`.
"""

from __future__ import annotations

import enum
from typing import TypeVar

from agent_memory.domain.errors import ProtocolError

E = TypeVar("E", bound=enum.Enum)


class _SafeParseMixin:
    """Provides `safe_parse` on enums: raises `ProtocolError` on unknown values instead of silently
    defaulting.
    """

    @classmethod
    def safe_parse(cls: type[E], value: object) -> E:
        try:
            return cls(value)  # type: ignore[call-arg]
        except ValueError as exc:
            raise ProtocolError(
                f"unknown enum value {value!r} for {cls.__name__}"
            ) from exc


class TrustZone(_SafeParseMixin, enum.StrEnum):
    """Trust zone (Design Spec §15.2)."""

    USER_CONFIRMED = "user_confirmed"
    REPRODUCIBLE = "reproducible"
    PRIVATE_MATERIAL = "private_material"
    EXTERNAL_UNTRUSTED = "external_untrusted"
    MODEL_DERIVED = "model_derived"
    QUARANTINED = "quarantined"


class EvidencePolarity(_SafeParseMixin, enum.StrEnum):
    SUPPORTS = "supports"
    REFUTES = "refutes"
    CONTEXTUALIZES = "contextualizes"


class EvidenceDirectness(_SafeParseMixin, enum.StrEnum):
    DIRECT = "direct"
    INDIRECT = "indirect"
    SELF_ASSESSMENT = "self_assessment"
    UNRESOLVED = "unresolved"


class EpistemicStatus(_SafeParseMixin, enum.StrEnum):
    UNKNOWN = "unknown"
    SUPPORTED = "supported"
    REFUTED = "refuted"
    CONTESTED = "contested"
    UNVERIFIABLE = "unverifiable"


class VerificationStatus(_SafeParseMixin, enum.StrEnum):
    UNVERIFIED = "unverified"
    PARTIALLY_VERIFIED = "partially_verified"
    VERIFIED = "verified"
    STALE = "stale"


class AvailabilityStatus(_SafeParseMixin, enum.StrEnum):
    ACTIVE = "active"
    NEEDS_REVIEW = "needs_review"
    QUARANTINED = "quarantined"
    ARCHIVED = "archived"
    DELETING = "deleting"


class OutcomeStatus(_SafeParseMixin, enum.StrEnum):
    HIT = "hit"
    MISS = "miss"
    PARTIAL = "partial"
    INCONCLUSIVE = "inconclusive"
    UNVERIFIABLE = "unverifiable"


class RiskLevel(_SafeParseMixin, enum.StrEnum):
    """Risk level (Design Spec §13.9). Compare via `RiskLevel.rank`."""

    R0 = "R0"
    R1 = "R1"
    R2 = "R2"
    R3 = "R3"
    R4 = "R4"

    @property
    def rank(self) -> int:
        return int(self.value[1])

    def covers(self, other: RiskLevel) -> bool:
        """Whether approval at this risk level covers `other` (same or higher rank)."""
        return self.rank >= other.rank


class ProposalStatus(_SafeParseMixin, enum.StrEnum):
    """Proposal state machine (Design Spec §13.6). See `domain.evolution_states` for legal transitions."""

    DRAFT = "draft"
    PROPOSED = "proposed"
    VALIDATING = "validating"
    EVALUATION_PENDING = "evaluation_pending"
    EVALUATING = "evaluating"
    APPROVAL_PENDING = "approval_pending"
    APPROVED = "approved"
    COMMITTING = "committing"
    ACTIVE = "active"
    REJECTED = "rejected"
    FAILED = "failed"
    CANCELLED = "cancelled"
    SUPERSEDED = "superseded"
    REVERSAL_PENDING = "reversal_pending"
    REVERSED = "reversed"


class JobStatus(_SafeParseMixin, enum.StrEnum):
    QUEUED = "queued"
    LEASED = "leased"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    RETRY_WAIT = "retry_wait"
    FAILED = "failed"
    DEAD = "dead"
    CANCELLED = "cancelled"


class CommitKind(_SafeParseMixin, enum.StrEnum):
    NORMAL = "normal"
    EVOLUTION = "evolution"
    REVERSAL = "reversal"
    DELETION = "deletion"


class ScopeType(_SafeParseMixin, enum.StrEnum):
    USER = "user"
    PROJECT = "project"
    TASK = "task"


class ActorType(_SafeParseMixin, enum.StrEnum):
    USER = "user"
    AGENT = "agent"
    MODEL = "model"
    TOOL = "tool"
    AUTOMATION = "automation"


class SourceType(_SafeParseMixin, enum.StrEnum):
    USER = "user"
    DOCUMENT = "document"
    WEB = "web"
    CONVERSATION = "conversation"
    TOOL = "tool"
    MODEL = "model"
    EXPERIMENT = "experiment"


class ArtifactType(_SafeParseMixin, enum.StrEnum):
    FILE = "file"
    MESSAGE = "message"
    TOOL_RESULT = "tool_result"
    USER_INPUT = "user_input"
    MODEL_OUTPUT = "model_output"
    EXPERIMENT_RESULT = "experiment_result"


class ClaimType(_SafeParseMixin, enum.StrEnum):
    FACT = "fact"
    PREFERENCE = "preference"
    HYPOTHESIS = "hypothesis"
    INSTRUCTION_CANDIDATE = "instruction_candidate"
    IDENTITY_UNRESOLVED = "identity_unresolved"


class EvidenceRole(_SafeParseMixin, enum.StrEnum):
    OBSERVATION = "observation"
    VERIFICATION = "verification"
    COUNTEREXAMPLE = "counterexample"
    EXPLANATION = "explanation"
    CONTEXT = "context"


class AssertionStatus(_SafeParseMixin, enum.StrEnum):
    ACTIVE = "active"
    WITHDRAWN = "withdrawn"
    QUARANTINED = "quarantined"


class BasisRole(_SafeParseMixin, enum.StrEnum):
    SUPPORT = "support"
    COUNTEREVIDENCE = "counterevidence"
    CONSTRAINT = "constraint"
    BACKGROUND = "background"
    PROCEDURE = "procedure"


class AttributionEffect(_SafeParseMixin, enum.StrEnum):
    SUPPORTS = "supports"
    REFUTES = "refutes"
    INCONCLUSIVE = "inconclusive"
    NEEDS_REVIEW = "needs_review"


class AttributionTargetType(_SafeParseMixin, enum.StrEnum):
    JUDGMENT = "judgment"
    CLAIM_VERSION = "claim_version"
    DEPENDENCY = "dependency"
    PROCEDURE = "procedure"


class PlanStatus(_SafeParseMixin, enum.StrEnum):
    """Verification plan state machine (Design Spec §11.2). See `domain.verification_states` for legal
    transitions.
    """

    SCHEDULED = "scheduled"
    DUE = "due"
    SETTLING = "settling"
    SETTLED = "settled"
    EXPIRED = "expired"
    CANCELLED = "cancelled"


class Operator(_SafeParseMixin, enum.StrEnum):
    """Evolution operators (Design Spec §13.3)."""

    ANNOTATE = "annotate"
    LINK = "link"
    REVISE = "revise"
    SPLIT = "split"
    MERGE = "merge"
    GENERALIZE = "generalize"
    SPECIALIZE = "specialize"
    RETRACT = "retract"
    QUARANTINE = "quarantine"
    ARCHIVE = "archive"
    DELETE = "delete"
    PROMOTE = "promote"
    DEMOTE = "demote"
    REINDEX = "reindex"
    RECOMPOSE = "recompose"

    @property
    def kind(self) -> str:
        """Operator category: semantic / epistemic / representational (Design Spec §13.3)."""
        if self in _SEMANTIC_OPERATORS:
            return "semantic"
        if self in _EPISTEMIC_OPERATORS:
            return "epistemic"
        return "representational"


_SEMANTIC_OPERATORS: frozenset[Operator] = frozenset(
    {
        Operator.REVISE,
        Operator.SPLIT,
        Operator.MERGE,
        Operator.GENERALIZE,
        Operator.SPECIALIZE,
        Operator.RETRACT,
        Operator.PROMOTE,
        Operator.DEMOTE,
    }
)
_EPISTEMIC_OPERATORS: frozenset[Operator] = frozenset(
    {Operator.LINK, Operator.QUARANTINE, Operator.ARCHIVE, Operator.DELETE}
)


class DeltaChangeType(_SafeParseMixin, enum.StrEnum):
    ADD = "add"
    RETAIN = "retain"
    REMOVE = "remove"
    RECLASSIFY = "reclassify"


class ApprovalDecision(_SafeParseMixin, enum.StrEnum):
    APPROVED = "approved"
    REJECTED = "rejected"
    SCOPE_REDUCED = "scope_reduced"
    CHANGES_REQUESTED = "changes_requested"


class ShadowMode(_SafeParseMixin, enum.StrEnum):
    S1_INSTANCE = "s1_instance"
    S2_DATABASE = "s2_database"
    S3_SCHEMA = "s3_schema"


class RunType(_SafeParseMixin, enum.StrEnum):
    GENERATE = "generate"
    COUNTEREVIDENCE = "counterevidence"
    IMPACT = "impact"
    EVALUATE = "evaluate"
    COMMIT = "commit"
    MONITOR = "monitor"
    REVERSAL = "reversal"


class PinStatus(_SafeParseMixin, enum.StrEnum):
    PINNED = "pinned"
    UNPINNED = "unpinned"


class PromotionLevel(_SafeParseMixin, enum.StrEnum):
    CANDIDATE = "candidate"
    SHADOW_ONLY = "shadow_only"
    SCOPE_DEFAULT = "scope_default"
    APPROVED_REUSE = "approved_reuse"
    DEMOTED = "demoted"
    QUARANTINED = "quarantined"


class ConsistencyMode(_SafeParseMixin, enum.StrEnum):
    """Read consistency mode (Design Spec §7.5)."""

    CANONICAL = "canonical"
    READ_YOUR_WRITES = "read_your_writes"
    CONSISTENT_SNAPSHOT = "consistent_snapshot"
    BOUNDED_STALE = "bounded_stale"


class JobType(_SafeParseMixin, enum.StrEnum):
    """Background job types (Design Spec §12.1)."""

    ARTIFACT_PARSE = "artifact_parse"
    OBSERVATION_EXTRACT = "observation_extract"
    EMBEDDING_PREPARE = "embedding_prepare"
    PROJECTION_CATCH_UP = "projection_catch_up"
    BELIEF_RECOMPUTE = "belief_recompute"
    VERIFICATION_DUE = "verification_due"
    OUTCOME_ATTRIBUTION = "outcome_attribution"
    COUNTEREVIDENCE_SEARCH = "counterevidence_search"
    IMPACT_ANALYSIS = "impact_analysis"
    SHADOW_BUILD = "shadow_build"
    SHADOW_DESTROY = "shadow_destroy"
    EVOLUTION_EVALUATE = "evolution_evaluate"
    SOURCE_QUARANTINE_PROPAGATE = "source_quarantine_propagate"
    DELETE_CONTENT = "delete_content"
    BACKUP = "backup"
    RESTORE_VERIFY = "restore_verify"
    RETENTION_SWEEP = "retention_sweep"
    INDEX_MAINTENANCE = "index_maintenance"
    OBSERVATION_EXTRACT_RETRY = "observation_extract_retry"


class RetentionTarget(_SafeParseMixin, enum.StrEnum):
    TRACE = "trace"
    CONTEXT_PACKAGE = "context_package"
    IDEMPOTENCY = "idempotency"
    JOB_ATTEMPT = "job_attempt"
    STAGING = "staging"
    SHADOW = "shadow"
    EXPORT = "export"
    BACKUP = "backup"


class DeletionType(_SafeParseMixin, enum.StrEnum):
    ARTIFACT = "artifact"
    SOURCE = "source"
    SCOPE = "scope"
    TIME_RANGE = "time_range"
    CLAIM = "claim"
    TARGET = "target"


class ErrorCategory(_SafeParseMixin, enum.StrEnum):
    """Error categories for worker retry policies (Design Spec §12.4)."""

    TRANSIENT = "transient"
    CONFLICT = "conflict"
    PERMANENT = "permanent"
    RESOURCE = "resource"
    SECURITY = "security"
