"""`projection` schema physical tables (Design Spec §6.12): read models.

Shared conventions:
- `projection` is not canonical truth (Design Spec §6.1): tables may be dropped and
  rebuilt per algorithm identity; no projection row may serve as independent evidence.
  Cross-schema references store logical keys only (no physical FKs) to preserve
  rebuild and deletion independence.
- Every projection table includes `projection_version` and `last_event_seq`
  (Design Spec §6.1-2).
- Spec ambiguity (Design Spec §6.12): `projection_version` type is unspecified; TEXT
  is used to support semantic version tags.
- `search_documents.lexical_vector` uses `tsvector` + GIN (with the `simple` text
  search configuration applied when building lexical vectors in the application).
  `embeddings.vector` uses an unconstrained pgvector `Vector()` (dimensions are
  managed per algorithm identity and enforced per `projection_version` by the
  application; Design Spec §6.15-6).
"""

from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from pgvector.sqlalchemy import Vector
from sqlalchemy import BigInteger, DateTime, ForeignKey, Index, Integer, Numeric, Text, Uuid
from sqlalchemy.dialects.postgresql import JSONB, TSTZRANGE, TSVECTOR
from sqlalchemy.orm import Mapped, mapped_column

from agent_memory.domain.enums import (
    AvailabilityStatus,
    ConsistencyMode,
    EpistemicStatus,
    VerificationStatus,
)
from agent_memory.infrastructure.db.base import SHA256, Base, enum_check, values_check

PROJECTION = "projection"


class CurrentBelief(Base):
    """`projection.current_beliefs`: current belief read view (Design Spec §6.12).

    Must never be updated directly by API handlers.
    """

    __tablename__ = "current_beliefs"

    projection_version: Mapped[str] = mapped_column(Text, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    claim_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    claim_version_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    belief_revision_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    epistemic_status: Mapped[str] = mapped_column(Text, nullable=False)
    verification_status: Mapped[str] = mapped_column(Text, nullable=False)
    availability_status: Mapped[str] = mapped_column(Text, nullable=False)
    confidence: Mapped[Decimal | None] = mapped_column(Numeric(6, 5), nullable=True)
    last_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    built_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        enum_check("ck_current_beliefs_epistemic_status", "epistemic_status", EpistemicStatus),
        enum_check(
            "ck_current_beliefs_verification_status", "verification_status", VerificationStatus
        ),
        enum_check(
            "ck_current_beliefs_availability_status", "availability_status", AvailabilityStatus
        ),
        values_check(
            "ck_current_beliefs_confidence",
            "confidence IS NULL OR (confidence >= 0 AND confidence <= 1)",
        ),
        values_check("ck_current_beliefs_last_event_seq", "last_event_seq > 0"),
        {"schema": PROJECTION},
    )


class SearchDocument(Base):
    """`projection.search_documents`: lexical search documents (Design Spec §6.12, §10.3)."""

    __tablename__ = "search_documents"

    projection_version: Mapped[str] = mapped_column(Text, primary_key=True)
    search_document_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    target_type: Mapped[str] = mapped_column(Text, nullable=False)
    target_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    # Spec ambiguity (Design Spec §6.12): nullable when the target object has no version.
    target_version_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    content_text: Mapped[str] = mapped_column(Text, nullable=False)
    normalized_text: Mapped[str] = mapped_column(Text, nullable=False)
    # Lexical tsvector; always built using the 'simple' text search config (Design Spec §6.12, §10.3).
    lexical_vector: Mapped[Any] = mapped_column(TSVECTOR, nullable=False)
    tokenizer_version: Mapped[str] = mapped_column(Text, nullable=False)
    algorithm_identity: Mapped[str] = mapped_column(Text, nullable=False)
    source_segment_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    availability_status: Mapped[str] = mapped_column(Text, nullable=False)
    valid_range: Mapped[Any] = mapped_column(TSTZRANGE, nullable=False)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)

    __table_args__ = (
        enum_check(
            "ck_search_documents_availability_status", "availability_status", AvailabilityStatus
        ),
        values_check("ck_search_documents_valid_range", "NOT isempty(valid_range)"),
        values_check("ck_search_documents_last_event_seq", "last_event_seq > 0"),
        # GIN index; scope and availability filtering are guaranteed by the
        # (projection_version, scope_id, availability_status) index plus query predicates
        # (Design Spec §6.12, §6.15-14).
        Index(
            "ix_search_documents_lexical_vector",
            "lexical_vector",
            postgresql_using="gin",
        ),
        # Index for apply, deletion, and deduplication paths (Design Spec §6.15-13)
        Index(
            "ix_search_documents_projection_version_target_type_target_id",
            "projection_version",
            "target_type",
            "target_id",
        ),
        Index(
            "ix_search_documents_pv_scope_avail",
            "projection_version",
            "scope_id",
            "availability_status",
        ),
        {"schema": PROJECTION},
    )


class Embedding(Base):
    """`projection.embeddings`: vector embeddings (Design Spec §6.12, §6.15-6).

    Any change to the four-tuple algorithm identity requires a new `projection_version`.
    """

    __tablename__ = "embeddings"

    projection_version: Mapped[str] = mapped_column(Text, primary_key=True)
    embedding_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    target_type: Mapped[str] = mapped_column(Text, nullable=False)
    target_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    target_version_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    source_segment_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    embedding_model: Mapped[str] = mapped_column(Text, nullable=False)
    model_revision: Mapped[str] = mapped_column(Text, nullable=False)
    dimensions: Mapped[int] = mapped_column(Integer, nullable=False)
    normalization_version: Mapped[str] = mapped_column(Text, nullable=False)
    # Unconstrained pgvector Vector: dimension is governed by algorithm identity and
    # enforced uniformly per projection_version in the application
    # (conservative resolution of Design Spec §6.12 / §6.15-6 ambiguity).
    vector: Mapped[Any] = mapped_column(Vector(), nullable=False)
    content_hash: Mapped[str] = mapped_column(SHA256, nullable=False)
    last_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_embeddings_dimensions", "dimensions > 0"),
        values_check("ck_embeddings_last_event_seq", "last_event_seq > 0"),
        # Index for apply, deletion, and deduplication paths (Design Spec §6.15-13)
        Index(
            "ix_embeddings_projection_version_target_type_target_id",
            "projection_version",
            "target_type",
            "target_id",
        ),
        {"schema": PROJECTION},
    )


class GraphEdge(Base):
    """`projection.graph_edges`: graph edges (Design Spec §6.12).

    Recursive queries must enforce depth, node-count, and scope bounds.
    """

    __tablename__ = "graph_edges"

    projection_version: Mapped[str] = mapped_column(Text, primary_key=True)
    graph_edge_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    from_type: Mapped[str] = mapped_column(Text, nullable=False)
    from_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    # Spec ambiguity (Design Spec §6.12): edge_type "covers at least" 8 types; kept as open TEXT.
    edge_type: Mapped[str] = mapped_column(Text, nullable=False)
    to_type: Mapped[str] = mapped_column(Text, nullable=False)
    to_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    source_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    valid_range: Mapped[Any] = mapped_column(TSTZRANGE, nullable=False)
    last_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)

    __table_args__ = (
        values_check("ck_graph_edges_source_event_seq", "source_event_seq > 0"),
        values_check("ck_graph_edges_valid_range", "NOT isempty(valid_range)"),
        values_check("ck_graph_edges_last_event_seq", "last_event_seq > 0"),
        {"schema": PROJECTION},
    )


class Summary(Base):
    """`projection.summaries`: derived summaries (Design Spec §6.12).

    Must remain traceable to their sources and must never be written back as independent facts.
    """

    __tablename__ = "summaries"

    summary_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    projection_version: Mapped[str] = mapped_column(Text, nullable=False)
    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    target_type: Mapped[str] = mapped_column(Text, nullable=False)
    target_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    target_version_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    summary_text: Mapped[str] = mapped_column(Text, nullable=False)
    summary_hash: Mapped[str] = mapped_column(SHA256, nullable=False)
    template_version: Mapped[str] = mapped_column(Text, nullable=False)
    model_identity: Mapped[str] = mapped_column(Text, nullable=False)
    source_manifest_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    coverage_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    omissions_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    last_event_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_summaries_last_event_seq", "last_event_seq > 0"),
        # Target lookup index matching search_documents and embeddings (Design Spec §6.15-13)
        Index(
            "ix_summaries_projection_version_target_type_target_id",
            "projection_version",
            "target_type",
            "target_id",
        ),
        {"schema": PROJECTION},
    )


class ContextPackage(Base):
    """`projection.context_packages`: assembled context packages (Design Spec §6.12, §10.6).

    Package bodies may have short retention; audit packages follow retention policy.
    """

    __tablename__ = "context_packages"

    context_package_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    request_hash: Mapped[str] = mapped_column(SHA256, nullable=False)
    query_type: Mapped[str] = mapped_column(Text, nullable=False)
    knowledge_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    world_as_of: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    consistency_mode: Mapped[str] = mapped_column(Text, nullable=False)
    package_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    package_hash: Mapped[str] = mapped_column(SHA256, nullable=False)
    projection_watermarks_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    token_count: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    # Spec ambiguity (Design Spec §6.12): audit packages may have no expiration; nullable.
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        enum_check(
            "ck_context_packages_consistency_mode", "consistency_mode", ConsistencyMode
        ),
        values_check("ck_context_packages_knowledge_seq", "knowledge_seq > 0"),
        values_check("ck_context_packages_token_count", "token_count >= 0"),
        {"schema": PROJECTION},
    )


class PackageItemRef(Base):
    """`projection.package_item_refs`: structured item references (Design Spec §6.12).

    Never substitute JSONB LIKE scans for structured reference lookups.
    """

    __tablename__ = "package_item_refs"

    ref_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    # Intra-projection FK is permitted; if package retention is shorter than provenance
    # requirements, remove item refs first according to retention policy (Design Spec §6.12, §12.3).
    context_package_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "projection.context_packages.context_package_id",
            name="fk_package_item_refs_context_package_id",
        ),
        nullable=False,
    )
    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    target_type: Mapped[str] = mapped_column(Text, nullable=False)
    target_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    target_version_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    item_role: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        # Bidirectional indexes on (target_type, target_id) and (context_package_id)
        # (Design Spec §6.12, §6.15-13).
        Index("ix_package_item_refs_target_type_target_id", "target_type", "target_id"),
        Index("ix_package_item_refs_context_package_id", "context_package_id"),
        {"schema": PROJECTION},
    )


class RetrievalTrace(Base):
    """`projection.retrieval_traces`: retrieval traces (Design Spec §6.12).

    Full query text is not persisted by default.
    """

    __tablename__ = "retrieval_traces"

    trace_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    # Spec ambiguity (Design Spec §6.12, §12.3): traces outlive context package bodies,
    # so no FK is declared to avoid blocking package deletion.
    context_package_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    scope_id: Mapped[uuid.UUID] = mapped_column(Uuid, nullable=False)
    query_hash: Mapped[str] = mapped_column(SHA256, nullable=False)
    recall_plan_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    candidates_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    fusion_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    filter_results_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    expansion_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    budget_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    omissions_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    timings_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    # Includes complete lexical and vector algorithm identities (Design Spec §6.12, §10.5)
    algorithm_versions_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = ({"schema": PROJECTION},)
