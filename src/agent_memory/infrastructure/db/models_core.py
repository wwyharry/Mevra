"""`core` schema physical tables (Design Spec §6.3–§6.10): canonical truth layer.

Shared conventions (Design Spec §6.2, §5.1):
- UUID primary keys are generated in the application layer as UUIDv7 (`sa.Uuid`, no
  server-side default).
- `event_seq` is the canonical ledger sequence number (global sequence
  `ops.ledger_event_seq`, BIGINT, CHECK > 0); tables with a 1:1 correspondence to
  domain events (Design Spec §6.15-3) additionally enforce UNIQUE.
- All timestamps use `timestamptz`; validity intervals use half-open `[)` `tstzrange`
  and reject empty ranges (Design Spec §6.15-7).
- All foreign keys are explicitly named and forbid `ON DELETE CASCADE`
  (Design Spec §6.15-11); deletions are executed by a controlled worker in dependency
  order.
- Nullability convention: columns explicitly marked NULL in the spec are nullable;
  chain predecessor pointers (`previous_`/`based_on_`/`corrects_`, etc.) are nullable
  for the head row; remaining columns default conservatively to NOT NULL, with
  "Spec ambiguity" comments documenting individual trade-offs.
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
    ForeignKeyConstraint,
    Index,
    Integer,
    Numeric,
    Text,
    Uuid,
    desc,
)
from sqlalchemy.dialects.postgresql import JSONB, TSTZRANGE
from sqlalchemy.orm import Mapped, mapped_column

from agent_memory.domain.enums import (
    ActorType,
    ArtifactType,
    AssertionStatus,
    AttributionEffect,
    AttributionTargetType,
    AvailabilityStatus,
    BasisRole,
    ClaimType,
    CommitKind,
    DeletionType,
    EpistemicStatus,
    EvidenceDirectness,
    EvidencePolarity,
    EvidenceRole,
    OutcomeStatus,
    PinStatus,
    PlanStatus,
    PromotionLevel,
    ScopeType,
    SourceType,
    TrustZone,
    VerificationStatus,
)
from agent_memory.infrastructure.db.base import SHA256, Base, enum_check, values_check
from agent_memory.infrastructure.db.models_ops import LEDGER_EVENT_SEQ

CORE = "core"


class Scope(Base):
    """`core.scopes`: isolation scopes (Design Spec §6.3).

    `parent_scope_id` is immutable after creation; cycle prevention is enforced on insert.
    """

    __tablename__ = "scopes"

    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    parent_scope_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_scopes_parent_scope_id"), nullable=True
    )
    scope_type: Mapped[str] = mapped_column(Text, nullable=False)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    policy_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    created_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_scopes_scope_type", "scope_type", ScopeType),
        values_check("ck_scopes_created_event_seq", "created_event_seq > 0"),
        Index("ix_scopes_parent_scope_id_scope_id", "parent_scope_id", "scope_id"),
        {"schema": CORE},
    )


class Actor(Base):
    """`core.actors`: operating principals (Design Spec §6.3).

    Model or tool upgrades must never reuse an `external_key` with a different meaning.
    """

    __tablename__ = "actors"

    actor_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_actors_scope_id"), nullable=False
    )
    actor_type: Mapped[str] = mapped_column(Text, nullable=False)
    display_name: Mapped[str] = mapped_column(Text, nullable=False)
    external_key: Mapped[str] = mapped_column(Text, nullable=False)
    created_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_actors_actor_type", "actor_type", ActorType),
        values_check("ck_actors_created_event_seq", "created_event_seq > 0"),
        # Unique per (scope_id, actor_type, external_key) (Design Spec §6.3)
        Index(
            "uq_actors_scope_id_actor_type_external_key",
            "scope_id",
            "actor_type",
            "external_key",
            unique=True,
        ),
        {"schema": CORE},
    )


class Source(Base):
    """`core.sources`: evidence sources (Design Spec §6.3).

    Current trust zone is resolved by appending rows to `source_assertions`.
    """

    __tablename__ = "sources"

    source_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_sources_scope_id"), nullable=False
    )
    source_type: Mapped[str] = mapped_column(Text, nullable=False)
    canonical_locator: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Spec ambiguity (Design Spec §6.3): locator_fingerprint is used only for intra-scope
    # deduplication checks and does not substitute for source identity, so a non-unique
    # index is used to avoid forcibly merging distinct sources with the same fingerprint.
    locator_fingerprint: Mapped[str | None] = mapped_column(Text, nullable=True)
    initial_trust_zone: Mapped[str] = mapped_column(Text, nullable=False)
    created_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_sources_source_type", "source_type", SourceType),
        enum_check("ck_sources_initial_trust_zone", "initial_trust_zone", TrustZone),
        values_check("ck_sources_created_event_seq", "created_event_seq > 0"),
        Index("ix_sources_scope_id_locator_fingerprint", "scope_id", "locator_fingerprint"),
        {"schema": CORE},
    )


class SourceAssertion(Base):
    """`core.source_assertions`: append-only source trust assertion chain (Design Spec §6.3)."""

    __tablename__ = "source_assertions"

    source_assertion_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    source_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.sources.source_id", name="fk_source_assertions_source_id"),
        nullable=False,
    )
    # Predecessor in the append chain; UNIQUE enforces a linear chain (Design Spec §6.3, §6.15-1).
    previous_assertion_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.source_assertions.source_assertion_id",
            name="fk_source_assertions_previous_assertion_id",
        ),
        nullable=True,
        unique=True,
    )
    trust_zone: Mapped[str] = mapped_column(Text, nullable=False)
    assertion_status: Mapped[str] = mapped_column(Text, nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_source_assertions_trust_zone", "trust_zone", TrustZone),
        enum_check("ck_source_assertions_assertion_status", "assertion_status", AssertionStatus),
        values_check("ck_source_assertions_event_seq", "event_seq > 0"),
        {"schema": CORE},
    )


class SourceRevision(Base):
    """`core.source_revisions`: source revisions (Design Spec §6.3)."""

    __tablename__ = "source_revisions"

    source_revision_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    source_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.sources.source_id", name="fk_source_revisions_source_id"),
        nullable=False,
    )
    revision_no: Mapped[int] = mapped_column(Integer, nullable=False)
    artifact_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.artifacts.artifact_id", name="fk_source_revisions_artifact_id"),
        nullable=False,
    )
    observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    locator_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_source_revisions_revision_no", "revision_no >= 1"),
        values_check("ck_source_revisions_event_seq", "event_seq > 0"),
        Index("uq_source_revisions_source_id_revision_no", "source_id", "revision_no", unique=True),
        Index("uq_source_revisions_source_id_artifact_id", "source_id", "artifact_id", unique=True),
        {"schema": CORE},
    )


class SourceGroup(Base):
    """`core.source_groups`: source independence groupings (Design Spec §6.3)."""

    __tablename__ = "source_groups"

    source_group_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_source_groups_scope_id"), nullable=False
    )
    # Spec ambiguity (Design Spec §6.3): group_method values (publisher/.../model_lineage)
    # are not part of Design Spec §5.4 core enums and have no domain.enums contract; kept
    # as open TEXT managed by the application without a CHECK constraint.
    group_method: Mapped[str] = mapped_column(Text, nullable=False)
    method_version: Mapped[str] = mapped_column(Text, nullable=False)
    confidence_label: Mapped[str] = mapped_column(Text, nullable=False)
    created_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_source_groups_created_event_seq", "created_event_seq > 0"),
        {"schema": CORE},
    )


class SourceGroupMember(Base):
    """`core.source_group_members`: group membership assertions (Design Spec §6.3).

    Membership changes are expressed by appending new assertion rows.
    """

    __tablename__ = "source_group_members"

    source_group_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("core.source_groups.source_group_id", name="fk_source_group_members_source_group_id"),
        primary_key=True,
    )
    source_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("core.sources.source_id", name="fk_source_group_members_source_id"),
        primary_key=True,
    )
    membership_role: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    # Third column of composite primary key (source_group_id, source_id, event_seq) (Design Spec §6.3)
    event_seq: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_source_group_members_event_seq", "event_seq > 0"),
        {"schema": CORE},
    )


class Artifact(Base):
    """`core.artifacts`: raw artifact metadata (Design Spec §6.4).

    Raw binary/text payloads are stored in `ArtifactStore`.
    """

    __tablename__ = "artifacts"

    artifact_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_artifacts_scope_id"), nullable=False
    )
    artifact_type: Mapped[str] = mapped_column(Text, nullable=False)
    media_type: Mapped[str] = mapped_column(Text, nullable=False)
    sha256: Mapped[str] = mapped_column(SHA256, nullable=False)
    size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    storage_key: Mapped[str] = mapped_column(Text, nullable=False)
    encryption_json: Mapped[Any | None] = mapped_column(JSONB, nullable=True)
    original_name: Mapped[str | None] = mapped_column(Text, nullable=True)
    captured_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    parser_version: Mapped[str | None] = mapped_column(Text, nullable=True)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_artifacts_artifact_type", "artifact_type", ArtifactType),
        values_check("ck_artifacts_size_bytes", "size_bytes >= 0"),
        values_check("ck_artifacts_event_seq", "event_seq > 0"),
        # Deduplication lookup on (scope_id, sha256) (Design Spec §6.4)
        Index("ix_artifacts_scope_id_sha256", "scope_id", "sha256"),
        # Supports composite FK (artifact_id, scope_id) from artifact_segments (Design Spec §6.15-9)
        Index("uq_artifacts_artifact_id_scope_id", "artifact_id", "scope_id", unique=True),
        {"schema": CORE},
    )


class ArtifactSegment(Base):
    """`core.artifact_segments`: artifact segments (Design Spec §6.4).

    Citations must pinpoint both `segment_id` and `locator_json`.
    """

    __tablename__ = "artifact_segments"

    segment_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    artifact_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    # Composite FK enforces matching scope_id between segment and artifact (Design Spec §6.15-9).
    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    segment_ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    locator_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    content_text: Mapped[str | None] = mapped_column(Text, nullable=True)
    content_sha256: Mapped[str] = mapped_column(SHA256, nullable=False)
    normalization_version: Mapped[str] = mapped_column(Text, nullable=False)
    observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        ForeignKeyConstraint(
            ["artifact_id", "scope_id"],
            ["core.artifacts.artifact_id", "core.artifacts.scope_id"],
            name="fk_artifact_segments_artifact_id_scope_id",
        ),
        # Spec ambiguity (Design Spec §6.4): segment_ordinal starting index unspecified; allow >= 0.
        values_check("ck_artifact_segments_segment_ordinal", "segment_ordinal >= 0"),
        values_check("ck_artifact_segments_event_seq", "event_seq > 0"),
        Index(
            "uq_artifact_segments_artifact_id_seg_ordinal_sha256",
            "artifact_id",
            "segment_ordinal",
            "content_sha256",
            unique=True,
        ),
        {"schema": CORE},
    )


class Episode(Base):
    """`core.episodes`: task or session trajectories (Design Spec §6.4)."""

    __tablename__ = "episodes"

    episode_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_episodes_scope_id"), nullable=False
    )
    episode_type: Mapped[str] = mapped_column(Text, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    # Spec ambiguity (Design Spec §6.4): in-progress episodes have no ended_at yet; nullable.
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Must record model/tool/data versions affecting reproducibility; never store secrets (Design Spec §6.4).
    environment_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    agent_actor_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.actors.actor_id", name="fk_episodes_agent_actor_id"), nullable=False
    )
    # Spec ambiguity (Design Spec §6.4): root episodes have no parent; nullable.
    parent_episode_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, ForeignKey("core.episodes.episode_id", name="fk_episodes_parent_episode_id"),
        nullable=True,
    )
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (values_check("ck_episodes_event_seq", "event_seq > 0"), {"schema": CORE})


class Observation(Base):
    """`core.observations`: structured observations (Design Spec §6.4).

    Inherits trust and independence from its source; never promoted to fact automatically.
    """

    __tablename__ = "observations"

    observation_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_observations_scope_id"), nullable=False
    )
    episode_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, ForeignKey("core.episodes.episode_id", name="fk_observations_episode_id"),
        nullable=True,
    )
    subject_key: Mapped[str | None] = mapped_column(Text, nullable=True)
    observation_type: Mapped[str] = mapped_column(Text, nullable=False)
    content_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    source_segment_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.artifact_segments.segment_id", name="fk_observations_source_segment_id"
        ),
        nullable=True,
    )
    generated_by_actor_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("core.actors.actor_id", name="fk_observations_generated_by_actor_id"),
        nullable=False,
    )
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_observations_event_seq", "event_seq > 0"),
        Index(
            "ix_observations_scope_id_subject_key_observed_at",
            "scope_id",
            "subject_key",
            "observed_at",
        ),
        Index("ix_observations_source_segment_id", "source_segment_id"),
        {"schema": CORE},
    )


class Claim(Base):
    """`core.claims`: stable claim identities (Design Spec §6.5).

    Does not store current claim text or confidence scores.
    """

    __tablename__ = "claims"

    claim_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_claims_scope_id"), nullable=False
    )
    subject_key: Mapped[str] = mapped_column(Text, nullable=False)
    # Spec ambiguity (Design Spec §6.5): spec lists sample claim_type values with "etc.";
    # enforced as a closed set via enums.py CHECK; adding values is a protocol upgrade
    # (Design Spec §5.4).
    claim_type: Mapped[str] = mapped_column(Text, nullable=False)
    created_by_actor_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.actors.actor_id", name="fk_claims_created_by_actor_id"),
        nullable=False,
    )
    created_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_claims_claim_type", "claim_type", ClaimType),
        values_check("ck_claims_created_event_seq", "created_event_seq > 0"),
        Index("ix_claims_scope_id_subject_key_claim_type", "scope_id", "subject_key", "claim_type"),
        # Supports composite FK (claim_id, scope_id) from claim_versions (Design Spec §6.15-9)
        Index("uq_claims_claim_id_scope_id", "claim_id", "scope_id", unique=True),
        {"schema": CORE},
    )


class ClaimVersion(Base):
    """`core.claim_versions`: append-only claim versions (Design Spec §6.5).

    New versions are created only on semantic changes.
    """

    __tablename__ = "claim_versions"

    claim_version_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    claim_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    # Composite FK enforces scope consistency with the parent Claim (Design Spec §6.5, §6.15-9).
    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    version_no: Mapped[int] = mapped_column(Integer, nullable=False)
    content_text: Mapped[str] = mapped_column(Text, nullable=False)
    content_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    valid_range: Mapped[Any] = mapped_column(TSTZRANGE, nullable=False)
    language: Mapped[str] = mapped_column(Text, nullable=False)
    content_hash: Mapped[str] = mapped_column(SHA256, nullable=False)
    change_reason: Mapped[str] = mapped_column(Text, nullable=False)
    # Unique predecessor forms a linear chain, preventing silent forks (Design Spec §6.5, §6.15-1).
    based_on_version_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.claim_versions.claim_version_id", name="fk_claim_versions_based_on_version_id"
        ),
        nullable=True,
        unique=True,
    )
    # 1:1 correspondence with the event that produced this version (Design Spec §6.5, §6.15-3)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, unique=True)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        ForeignKeyConstraint(
            ["claim_id", "scope_id"],
            ["core.claims.claim_id", "core.claims.scope_id"],
            name="fk_claim_versions_claim_id_scope_id",
        ),
        values_check("ck_claim_versions_version_no", "version_no >= 1"),
        values_check("ck_claim_versions_event_seq", "event_seq > 0"),
        values_check("ck_claim_versions_valid_range", "NOT isempty(valid_range)"),
        Index("uq_claim_versions_claim_id_version_no", "claim_id", "version_no", unique=True),
        Index("ix_claim_versions_claim_id_version_no_desc", "claim_id", desc("version_no")),
        Index("ix_claim_versions_valid_range", "valid_range", postgresql_using="gist"),
        Index("ix_claim_versions_content_hash", "content_hash"),
        {"schema": CORE},
    )


class EvidenceLink(Base):
    """`core.evidence_links`: evidence-link assertion chain (Design Spec §6.5).

    Modifications append a new row referencing `previous_link_id`.
    """

    __tablename__ = "evidence_links"

    evidence_link_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    link_group_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    previous_link_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.evidence_links.evidence_link_id", name="fk_evidence_links_previous_link_id"
        ),
        nullable=True,
        unique=True,
    )
    claim_version_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "core.claim_versions.claim_version_id", name="fk_evidence_links_claim_version_id"
        ),
        nullable=False,
    )
    segment_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("core.artifact_segments.segment_id", name="fk_evidence_links_segment_id"),
        nullable=False,
    )
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_evidence_links_scope_id"), nullable=False
    )
    polarity: Mapped[str] = mapped_column(Text, nullable=False)
    directness: Mapped[str] = mapped_column(Text, nullable=False)
    # Spec ambiguity (Design Spec §6.5): spec lists sample evidence_role values with "etc.";
    # enforced as a closed set via enums.py CHECK.
    evidence_role: Mapped[str] = mapped_column(Text, nullable=False)
    assertion_status: Mapped[str] = mapped_column(Text, nullable=False)
    source_group_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.source_groups.source_group_id", name="fk_evidence_links_source_group_id"
        ),
        nullable=True,
    )
    rationale_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, unique=True)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_evidence_links_polarity", "polarity", EvidencePolarity),
        enum_check("ck_evidence_links_directness", "directness", EvidenceDirectness),
        enum_check("ck_evidence_links_evidence_role", "evidence_role", EvidenceRole),
        enum_check("ck_evidence_links_assertion_status", "assertion_status", AssertionStatus),
        values_check("ck_evidence_links_event_seq", "event_seq > 0"),
        Index(
            "ix_evidence_links_claim_version_id_assertion_status",
            "claim_version_id",
            "assertion_status",
        ),
        Index("ix_evidence_links_segment_id", "segment_id"),
        Index("ix_evidence_links_link_group_id_event_seq", "link_group_id", "event_seq"),
        Index("ix_evidence_links_source_group_id", "source_group_id"),
        {"schema": CORE},
    )


class BeliefRevision(Base):
    """`core.belief_revisions`: belief revision chain (Design Spec §6.6).

    The three orthogonal status dimensions must never be collapsed into a single confidence score.
    """

    __tablename__ = "belief_revisions"

    belief_revision_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    claim_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.claims.claim_id", name="fk_belief_revisions_claim_id"),
        nullable=False,
    )
    claim_version_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "core.claim_versions.claim_version_id", name="fk_belief_revisions_claim_version_id"
        ),
        nullable=False,
    )
    # Spec ambiguity (Design Spec §6.6): the spec explicitly states beliefs may differ
    # across scopes, so belief chains are partitioned by (scope_id, claim_id) and scope_id
    # need not equal the Claim's scope; hence no composite FK on (claim_id, scope_id).
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("core.scopes.scope_id", name="fk_belief_revisions_scope_id"),
        nullable=False,
    )
    previous_revision_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.belief_revisions.belief_revision_id",
            name="fk_belief_revisions_previous_revision_id",
        ),
        nullable=True,
        unique=True,
    )
    epistemic_status: Mapped[str] = mapped_column(Text, nullable=False)
    verification_status: Mapped[str] = mapped_column(Text, nullable=False)
    availability_status: Mapped[str] = mapped_column(Text, nullable=False)
    # Probability in [0, 1]; NULL when no calibration context is provided (Design Spec §5.1, §6.6).
    confidence: Mapped[Decimal | None] = mapped_column(Numeric(6, 5), nullable=True)
    # Spec ambiguity (Design Spec §6.6): target table of calibration_context_id is unspecified;
    # no FK is created, while a CHECK enforces non-NULL whenever confidence is present.
    calibration_context_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    reason_code: Mapped[str] = mapped_column(Text, nullable=False)
    rationale_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    attribution_record_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.attribution_records.attribution_id",
            name="fk_belief_revisions_attribution_record_id",
        ),
        nullable=True,
    )
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, unique=True)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_belief_revisions_epistemic_status", "epistemic_status", EpistemicStatus),
        enum_check(
            "ck_belief_revisions_verification_status", "verification_status", VerificationStatus
        ),
        enum_check(
            "ck_belief_revisions_availability_status", "availability_status", AvailabilityStatus
        ),
        values_check("ck_belief_revisions_event_seq", "event_seq > 0"),
        values_check(
            "ck_belief_revisions_confidence",
            "confidence IS NULL OR (confidence >= 0 AND confidence <= 1)",
        ),
        values_check(
            "ck_belief_revisions_calibration_context_id",
            "confidence IS NULL OR calibration_context_id IS NOT NULL",
        ),
        Index(
            "uq_belief_revisions_scope_id_claim_id_event_seq",
            "scope_id",
            "claim_id",
            "event_seq",
            unique=True,
        ),
        # Resolves the latest revision per (scope_id, claim_id) (Design Spec §6.6)
        Index(
            "ix_belief_revisions_scope_id_claim_id_event_seq_desc",
            "scope_id",
            "claim_id",
            desc("event_seq"),
        ),
        {"schema": CORE},
    )


class DomainEvent(Base):
    """`core.domain_events`: canonical event ledger (Design Spec §6.7).

    Primary key `event_seq` is allocated from `ops.ledger_event_seq`.
    """

    __tablename__ = "domain_events"

    # Totally ordered BIGINT ledger primary key from global sequence; gaps allowed (Design Spec §5.1, §6.7).
    event_seq: Mapped[int] = mapped_column(
        BigInteger, LEDGER_EVENT_SEQ, primary_key=True, server_default=LEDGER_EVENT_SEQ.next_value()
    )
    event_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False, unique=True)
    event_type: Mapped[str] = mapped_column(Text, nullable=False)
    event_version: Mapped[int] = mapped_column(Integer, nullable=False)
    aggregate_type: Mapped[str] = mapped_column(Text, nullable=False)
    aggregate_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_domain_events_scope_id"), nullable=False
    )
    actor_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.actors.actor_id", name="fk_domain_events_actor_id"), nullable=False
    )
    occurred_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    correlation_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    causation_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    idempotency_key: Mapped[str] = mapped_column(Text, nullable=False)
    payload_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    # Cleared per policy after authorized deletion (Design Spec §6.7)
    payload_sha256: Mapped[str | None] = mapped_column(SHA256, nullable=True)
    commit_kind: Mapped[str] = mapped_column(Text, nullable=False)

    __table_args__ = (
        enum_check("ck_domain_events_commit_kind", "commit_kind", CommitKind),
        values_check("ck_domain_events_event_version", "event_version >= 1"),
        values_check("ck_domain_events_event_seq", "event_seq > 0"),
        Index("ix_domain_events_scope_id_event_seq", "scope_id", "event_seq"),
        Index(
            "ix_domain_events_aggregate_type_aggregate_id_event_seq",
            "aggregate_type",
            "aggregate_id",
            "event_seq",
        ),
        Index("ix_domain_events_event_type_event_seq", "event_type", "event_seq"),
        Index("ix_domain_events_recorded_at_event_seq", "recorded_at", "event_seq"),
        Index("ix_domain_events_correlation_id", "correlation_id"),
        {"schema": CORE},
    )


class JudgmentSnapshot(Base):
    """`core.judgment_snapshots`: immutable judgment snapshots (Design Spec §6.8)."""

    __tablename__ = "judgment_snapshots"

    judgment_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("core.scopes.scope_id", name="fk_judgment_snapshots_scope_id"),
        nullable=False,
    )
    episode_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, ForeignKey("core.episodes.episode_id", name="fk_judgment_snapshots_episode_id"),
        nullable=True,
    )
    judgment_type: Mapped[str] = mapped_column(Text, nullable=False)
    statement_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    knowledge_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    world_as_of: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Spec ambiguity (Design Spec §6.8): context_package_id references projection.context_packages,
    # but `core` must not depend on `projection` (Design Spec §6.1-1); stored as a logical reference.
    context_package_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    # Whether the frozen basis satisfies protocol completeness; explicitly named `audit_complete`
    # in Design Spec §6.8.
    audit_complete: Mapped[bool] = mapped_column(Boolean, nullable=False)
    actor_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.actors.actor_id", name="fk_judgment_snapshots_actor_id"),
        nullable=False,
    )
    judged_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, unique=True)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_judgment_snapshots_knowledge_seq", "knowledge_seq > 0"),
        values_check("ck_judgment_snapshots_event_seq", "event_seq > 0"),
        {"schema": CORE},
    )


class JudgmentBasis(Base):
    """`core.judgment_basis`: frozen judgment basis items (Design Spec §6.8).

    Must preserve version and role rather than storing only a Claim ID.
    """

    __tablename__ = "judgment_basis"

    judgment_basis_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    judgment_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("core.judgment_snapshots.judgment_id", name="fk_judgment_basis_judgment_id"),
        nullable=False,
    )
    claim_version_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "core.claim_versions.claim_version_id", name="fk_judgment_basis_claim_version_id"
        ),
        nullable=False,
    )
    # Spec ambiguity (Design Spec §6.8): depending on basis_role, belief_revision_id and
    # evidence_link_id need not both be present; nullable.
    belief_revision_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.belief_revisions.belief_revision_id",
            name="fk_judgment_basis_belief_revision_id",
        ),
        nullable=True,
    )
    evidence_link_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.evidence_links.evidence_link_id", name="fk_judgment_basis_evidence_link_id"
        ),
        nullable=True,
    )
    basis_role: Mapped[str] = mapped_column(Text, nullable=False)
    # Spec ambiguity (Design Spec §6.8): context_item_id references a context package item;
    # nullable because a judgment need not originate from a context package.
    context_item_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_judgment_basis_basis_role", "basis_role", BasisRole),
        values_check("ck_judgment_basis_event_seq", "event_seq > 0"),
        {"schema": CORE},
    )


class VerificationPlan(Base):
    """`core.verification_plans`: verification plans (Design Spec §6.8).

    A verification plan must be registered before outcomes can be recorded.
    """

    __tablename__ = "verification_plans"

    plan_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    judgment_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "core.judgment_snapshots.judgment_id", name="fk_verification_plans_judgment_id"
        ),
        nullable=False,
    )
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("core.scopes.scope_id", name="fk_verification_plans_scope_id"),
        nullable=False,
    )
    metric_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    window_range: Mapped[Any] = mapped_column(TSTZRANGE, nullable=False)
    source_policy_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    counterevidence_policy_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    adapter_key: Mapped[str] = mapped_column(Text, nullable=False)
    plan_status: Mapped[str] = mapped_column(Text, nullable=False)
    dedupe_key: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    # Spec ambiguity (Design Spec §6.8): backfilled plans must be marked retrospective,
    # though the spec omits a column name; conservatively added `is_retrospective`
    # (following Design Spec §6.2 `is_` boolean prefix), defaulting to False.
    is_retrospective: Mapped[bool] = mapped_column(Boolean, nullable=False)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_verification_plans_plan_status", "plan_status", PlanStatus),
        values_check("ck_verification_plans_event_seq", "event_seq > 0"),
        values_check("ck_verification_plans_window_range", "NOT isempty(window_range)"),
        {"schema": CORE},
    )


class OutcomeEvent(Base):
    """`core.outcome_events`: verification outcomes (Design Spec §6.8).

    Corrections append a new row referencing the superseded outcome instead of overwriting.
    """

    __tablename__ = "outcome_events"

    outcome_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    plan_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.verification_plans.plan_id", name="fk_outcome_events_plan_id"),
        nullable=False,
    )
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_outcome_events_scope_id"), nullable=False
    )
    outcome_status: Mapped[str] = mapped_column(Text, nullable=False)
    outcome_value_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    # Spec ambiguity (Design Spec §6.8): outcomes such as `unverifiable` may lack a result
    # artifact segment; nullable.
    result_segment_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.artifact_segments.segment_id", name="fk_outcome_events_result_segment_id"
        ),
        nullable=True,
    )
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    corrects_outcome_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.outcome_events.outcome_id", name="fk_outcome_events_corrects_outcome_id"
        ),
        nullable=True,
    )
    adapter_key: Mapped[str] = mapped_column(Text, nullable=False)
    external_event_key: Mapped[str] = mapped_column(Text, nullable=False)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, unique=True)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_outcome_events_outcome_status", "outcome_status", OutcomeStatus),
        values_check("ck_outcome_events_event_seq", "event_seq > 0"),
        # Unique per (plan_id, adapter_key, external_event_key) (Design Spec §6.15-5)
        Index(
            "uq_outcome_events_plan_id_adapter_key_external_event_key",
            "plan_id",
            "adapter_key",
            "external_event_key",
            unique=True,
        ),
        {"schema": CORE},
    )


class AttributionRecord(Base):
    """`core.attribution_records`: outcome attribution records (Design Spec §6.8).

    Attributions never directly mutate beliefs.
    """

    __tablename__ = "attribution_records"

    attribution_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    outcome_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("core.outcome_events.outcome_id", name="fk_attribution_records_outcome_id"),
        nullable=False,
    )
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("core.scopes.scope_id", name="fk_attribution_records_scope_id"),
        nullable=False,
    )
    target_type: Mapped[str] = mapped_column(Text, nullable=False)
    target_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    directness: Mapped[str] = mapped_column(Text, nullable=False)
    attribution_effect: Mapped[str] = mapped_column(Text, nullable=False)
    # Spec ambiguity (Design Spec §6.2/§6.8): conflicts with the `_json` suffix convention,
    # but follows the explicit column name in the spec.
    independent_source_groups: Mapped[Any] = mapped_column(JSONB, nullable=False)
    dependency_path_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    method_version: Mapped[str] = mapped_column(Text, nullable=False)
    rationale_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, unique=True)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check(
            "ck_attribution_records_target_type", "target_type", AttributionTargetType
        ),
        enum_check("ck_attribution_records_directness", "directness", EvidenceDirectness),
        enum_check(
            "ck_attribution_records_attribution_effect", "attribution_effect", AttributionEffect
        ),
        values_check("ck_attribution_records_event_seq", "event_seq > 0"),
        {"schema": CORE},
    )


class Pattern(Base):
    """`core.patterns`: stable identities for formal abstractions (Design Spec §6.9)."""

    __tablename__ = "patterns"

    pattern_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_patterns_scope_id"), nullable=False
    )
    pattern_type: Mapped[str] = mapped_column(Text, nullable=False)
    created_by_actor_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.actors.actor_id", name="fk_patterns_created_by_actor_id"),
        nullable=False,
    )
    created_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_patterns_created_event_seq", "created_event_seq > 0"),
        {"schema": CORE},
    )


class PatternVersion(Base):
    """`core.pattern_versions`: pattern versions (Design Spec §6.9).

    Claimed coverage and observed coverage must be stored separately.
    """

    __tablename__ = "pattern_versions"

    pattern_version_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    pattern_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.patterns.pattern_id", name="fk_pattern_versions_pattern_id"),
        nullable=False,
    )
    version_no: Mapped[int] = mapped_column(Integer, nullable=False)
    statement_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    observation_coverage_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    claimed_coverage_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    unknown_regions_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    exceptions_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    valid_range: Mapped[Any] = mapped_column(TSTZRANGE, nullable=False)
    based_on_version_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.pattern_versions.pattern_version_id",
            name="fk_pattern_versions_based_on_version_id",
        ),
        nullable=True,
        unique=True,
    )
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_pattern_versions_version_no", "version_no >= 1"),
        values_check("ck_pattern_versions_event_seq", "event_seq > 0"),
        values_check("ck_pattern_versions_valid_range", "NOT isempty(valid_range)"),
        Index("uq_pattern_versions_pattern_id_version_no", "pattern_id", "version_no", unique=True),
        {"schema": CORE},
    )


class PatternSupport(Base):
    """`core.pattern_supports`: empirical support for patterns (Design Spec §6.9).

    Counterexamples are preserved via `support_role`.
    """

    __tablename__ = "pattern_supports"

    pattern_support_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    pattern_version_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "core.pattern_versions.pattern_version_id",
            name="fk_pattern_supports_pattern_version_id",
        ),
        nullable=False,
    )
    support_type: Mapped[str] = mapped_column(Text, nullable=False)
    claim_version_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "core.claim_versions.claim_version_id", name="fk_pattern_supports_claim_version_id"
        ),
        nullable=False,
    )
    episode_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.episodes.episode_id", name="fk_pattern_supports_episode_id"),
        nullable=False,
    )
    # Spec ambiguity (Design Spec §6.9): independence grouping is optional; nullable.
    source_group_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.source_groups.source_group_id", name="fk_pattern_supports_source_group_id"
        ),
        nullable=True,
    )
    support_role: Mapped[str] = mapped_column(Text, nullable=False)
    # Spec ambiguity (Design Spec §6.9): counterexample_status applies only to counterexamples;
    # nullable for non-counterexample support rows.
    counterexample_status: Mapped[str | None] = mapped_column(Text, nullable=True)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_pattern_supports_event_seq", "event_seq > 0"),
        {"schema": CORE},
    )


class Procedure(Base):
    """`core.procedures`: stable procedure identities (Design Spec §6.9)."""

    __tablename__ = "procedures"

    procedure_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_procedures_scope_id"), nullable=False
    )
    created_by_actor_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.actors.actor_id", name="fk_procedures_created_by_actor_id"),
        nullable=False,
    )
    created_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_procedures_created_event_seq", "created_event_seq > 0"),
        {"schema": CORE},
    )


class ProcedureVersion(Base):
    """`core.procedure_versions`: procedure versions (Design Spec §6.9).

    Steps are untrusted data and must never exceed the permission ceiling.
    """

    __tablename__ = "procedure_versions"

    procedure_version_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    procedure_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.procedures.procedure_id", name="fk_procedure_versions_procedure_id"),
        nullable=False,
    )
    version_no: Mapped[int] = mapped_column(Integer, nullable=False)
    based_on_version_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.procedure_versions.procedure_version_id",
            name="fk_procedure_versions_based_on_version_id",
        ),
        nullable=True,
        unique=True,
    )
    preconditions_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    required_tools_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    steps_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    expected_outcome_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    completion_criteria_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    contraindications_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    failure_handling_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    stop_conditions_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    human_checkpoints_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    permission_ceiling_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    compatible_environment_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    promotion_level: Mapped[str] = mapped_column(Text, nullable=False)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check(
            "ck_procedure_versions_promotion_level", "promotion_level", PromotionLevel
        ),
        values_check("ck_procedure_versions_version_no", "version_no >= 1"),
        values_check("ck_procedure_versions_event_seq", "event_seq > 0"),
        Index(
            "uq_procedure_versions_procedure_id_version_no",
            "procedure_id",
            "version_no",
            unique=True,
        ),
        {"schema": CORE},
    )


class TransformationLineage(Base):
    """`core.transformation_lineage`: transformation lineage (Design Spec §6.9).

    Lineage records never increase independent evidentiary weight.
    """

    __tablename__ = "transformation_lineage"

    lineage_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("core.scopes.scope_id", name="fk_transformation_lineage_scope_id"),
        nullable=False,
    )
    output_type: Mapped[str] = mapped_column(Text, nullable=False)
    output_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    input_type: Mapped[str] = mapped_column(Text, nullable=False)
    input_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    transformation_type: Mapped[str] = mapped_column(Text, nullable=False)
    # Stub outputs use fixed "deterministic_stub" so they remain searchable (Design Spec §5.5, §6.9).
    algorithm_or_model_version: Mapped[str] = mapped_column(Text, nullable=False)
    # Spec ambiguity (Design Spec §6.9): non-model transformations have no prompt version; nullable.
    prompt_version: Mapped[str | None] = mapped_column(Text, nullable=True)
    parameters_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    actor_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.actors.actor_id", name="fk_transformation_lineage_actor_id"),
        nullable=False,
    )
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_transformation_lineage_event_seq", "event_seq > 0"),
        # Bidirectional output/input lineage lookup indexes (Design Spec §6.9)
        Index(
            "ix_transformation_lineage_output_type_output_id", "output_type", "output_id"
        ),
        Index("ix_transformation_lineage_input_type_input_id", "input_type", "input_id"),
        {"schema": CORE},
    )


class PinAssertion(Base):
    """`core.pin_assertions`: pin assertion chain (Design Spec §6.9).

    Automated evolution must never semantically modify pinned objects.
    """

    __tablename__ = "pin_assertions"

    pin_assertion_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.scopes.scope_id", name="fk_pin_assertions_scope_id"), nullable=False
    )
    target_type: Mapped[str] = mapped_column(Text, nullable=False)
    target_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    # Predecessor in the append chain (Design Spec §6.9); linear chain like source_assertions.
    previous_assertion_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid,
        ForeignKey(
            "core.pin_assertions.pin_assertion_id",
            name="fk_pin_assertions_previous_assertion_id",
        ),
        nullable=True,
        unique=True,
    )
    pin_status: Mapped[str] = mapped_column(Text, nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    actor_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("core.actors.actor_id", name="fk_pin_assertions_actor_id"), nullable=False
    )
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_pin_assertions_pin_status", "pin_status", PinStatus),
        values_check("ck_pin_assertions_event_seq", "event_seq > 0"),
        {"schema": CORE},
    )


class Tombstone(Base):
    """`core.tombstones`: deletion tombstones (Design Spec §6.10).

    Must never retain content text, searchable snippets, embeddings, or reversible hashes.
    """

    __tablename__ = "tombstones"

    tombstone_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    # Spec ambiguity (Design Spec §6.10, §6.2): tombstones must outlive deleted scopes,
    # so no FK is placed on scope_id to avoid blocking controlled deletion (Design Spec §12.3).
    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    target_type: Mapped[str] = mapped_column(Text, nullable=False)
    target_token: Mapped[str] = mapped_column(Text, nullable=False)
    deletion_type: Mapped[str] = mapped_column(Text, nullable=False)
    deleted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    # Logical reference to ops.deletion_requests; `core` does not depend on `ops`, so no FK.
    deletion_request_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)

    __table_args__ = (
        enum_check("ck_tombstones_deletion_type", "deletion_type", DeletionType),
        values_check("ck_tombstones_event_seq", "event_seq > 0"),
        {"schema": CORE},
    )
