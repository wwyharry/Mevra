"""Experience capture commands: Artifact, Episode, and Observation (Design Spec §8.1, §8.2, §6.4).

`capture_artifact` flow (§8.1): permission and media-type validation ->
**outside txn** streaming SHA-256 and temp-file write -> atomic rename (§3.4)
-> canonical transaction (idempotency, same-scope dedup, Artifact /
SourceRevision / event / parse job / watermark) -> parse worker extracts
Segments outside txn (`handlers.ARTIFACT_PARSE`).

Content addressing and cross-scope deduplication (§8.2): physical objects are
shared by hash while scope metadata remains independent; deletion uses
reference counting (refcount = count of Artifact rows sharing `storage_key`);
deduplication must never leak to unauthorized callers whether another scope
stores the same content; duplicate artifacts within a scope never increase
evidence independence automatically.
"""

from __future__ import annotations

import base64
import binascii
from collections.abc import Callable
from typing import Any

from sqlalchemy import func, select

from agent_memory.application.commands import (
    AppEnv,
    CommandContext,
    as_uuid,
    execute_canonical,
)
from agent_memory.application.dto import (
    CaptureArtifactRequest,
    CommandOutcome,
    CreateEpisodeRequest,
    RecordObservationRequest,
)
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import ArtifactType, JobType
from agent_memory.domain.errors import (
    ResourceNotFoundError,
    ScopeForbiddenError,
    ValidationError,
)
from agent_memory.domain.value_objects import sha256_hex
from agent_memory.infrastructure.db.models_core import (
    Actor,
    Artifact,
    ArtifactSegment,
    Episode,
    Observation,
    Source,
    SourceRevision,
)

#: Text parser version (shared with handlers.ARTIFACT_PARSE for §12.1 artifact_parse idempotency)
TEXT_PARSER_VERSION = "text-split-v1"

#: Observation extraction version (deduplicated by input hash + extract version, §12.1)
OBSERVATION_EXTRACT_VERSION = "observation-extract-v1"


def capture_artifact(
    env: AppEnv,
    req: CaptureArtifactRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Capture a raw artifact (Design Spec §8.1, §8.2).

    Outside txn: base64 decode -> content-addressed storage (streaming SHA-256,
    temp write, atomic rename). Same-scope + sha256 deduplication returns the
    existing Artifact; identical content across scopes shares the physical blob.
    """
    # Step 1: schema & media-type validation (outside transaction)
    artifact_type = ArtifactType.safe_parse(req.artifact_type)
    if not req.media_type.strip():
        raise ValidationError("media_type must not be empty")
    _check_media_allowed(env, req.media_type)
    if req.content_base64 is None:
        raise ValidationError("content_base64 is required in M1")
    try:
        content = base64.b64decode(req.content_base64, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise ValidationError("content_base64 is not valid base64") from exc

    # Step 1 (cont.): write to content-addressed store outside txn (§8.1: streaming SHA-256 + atomic rename)
    if env.artifact_store is None:  # pragma: no cover - wiring error
        raise ValidationError("artifact store is not configured")
    # Envelope encryption (§8.2, §15.6 Plan A): when enabled, encrypt payload with per-scope DEK before
    # persisting; storage_key is addressed by ciphertext hash while Artifact.sha256/size_bytes keep plaintext
    # metadata for same-scope deduplication semantics.
    encryption_json: dict[str, Any] | None = None
    plaintext_sha256 = sha256_hex(content)
    if env.encryption_enabled:
        if env.key_provider is None:  # pragma: no cover - wiring error
            raise ValidationError("encryption_enabled requires key_provider")
        if req.expected_sha256 is not None and req.expected_sha256.lower() != plaintext_sha256:
            raise ValidationError(
                "content hash mismatch",
                context={
                    "expected_sha256": req.expected_sha256,
                    "actual_sha256": plaintext_sha256,
                },
            )
        from agent_memory.infrastructure.adapters.key_provider import (
            encrypt_artifact_content,
        )

        file_content, encryption_json = encrypt_artifact_content(
            env.key_provider, req.scope_id, content
        )
        stored = env.artifact_store.put_stream(iter([file_content]))
        artifact_sha256, size_bytes = plaintext_sha256, len(content)
    else:
        stored = env.artifact_store.put_stream(
            iter([content]), expected_sha256=req.expected_sha256
        )
        artifact_sha256, size_bytes = stored.sha256, stored.size_bytes

    payload: dict[str, Any] = {
        "source_id": req.source_id,
        "artifact_type": artifact_type.value,
        "media_type": req.media_type,
        "sha256": artifact_sha256,
        "size_bytes": size_bytes,
        "original_name": req.original_name,
        "captured_at": req.captured_at.isoformat() if req.captured_at else None,
        "expected_sha256": req.expected_sha256,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)  # First link in lock order (§7.1-4)
        _require_source(ctx, req.scope_id, req.source_id)

        # Same-scope + sha256 dedup (§8.1, §8.2): duplicate artifacts do not increase evidence independence
        dup = ctx.session.execute(
            select(Artifact).where(
                Artifact.scope_id == as_uuid(req.scope_id),
                Artifact.sha256 == artifact_sha256,
            )
        ).scalar_one_or_none()
        if dup is not None:
            return {"artifact_id": str(dup.artifact_id), "deduplicated": "true"}

        artifact_id = ctx.env.idgen.new_id()
        seq = ctx.emit(
            event_type=et.ARTIFACT_CAPTURED,
            aggregate_type="artifact",
            aggregate_id=artifact_id,
            payload_json={
                "resource_type": "artifact",
                "resource_id": artifact_id,
                "sha256": artifact_sha256,
                "source_id": req.source_id,
            },
            occurred_at=req.captured_at,
        )
        ctx.session.add(
            Artifact(
                artifact_id=as_uuid(artifact_id),
                scope_id=as_uuid(req.scope_id),
                artifact_type=artifact_type.value,
                media_type=req.media_type,
                sha256=artifact_sha256,
                size_bytes=size_bytes,
                storage_key=stored.storage_key,
                encryption_json=encryption_json,
                original_name=req.original_name,
                captured_at=req.captured_at,
                parser_version=None,
                event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        # Explicit FK ordering: flush Artifact before inserting SourceRevision (FK -> artifacts)
        ctx.session.flush()
        # SourceRevision: (source_id, artifact_id) is unique; duplicate registration fails constraint (§6.3)
        ctx.session.add(
            SourceRevision(
                source_revision_id=as_uuid(ctx.env.idgen.new_id()),
                source_id=as_uuid(req.source_id),
                revision_no=_next_revision_no(ctx, req.source_id),
                artifact_id=as_uuid(artifact_id),
                observed_at=req.captured_at,
                locator_json={"artifact_id": artifact_id, "storage_key": stored.storage_key},
                event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        # Parse job (§8.1, §8.6): same artifact + parser version yields at most one active segment set
        ctx.enqueue_job(
            job_type=JobType.ARTIFACT_PARSE,
            payload={
                "artifact_id": artifact_id,
                "scope_id": req.scope_id,
                "actor_id": req.actor_id,
                "parser_version": TEXT_PARSER_VERSION,
                "event_watermark": seq,
            },
            dedupe_key=f"artifact_parse:{artifact_id}:{TEXT_PARSER_VERSION}",
            created_event_seq=seq,
        )
        return {"artifact_id": artifact_id}

    return execute_canonical(
        env,
        operation="artifact.capture",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


def create_episode(
    env: AppEnv,
    req: CreateEpisodeRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Create a task/session Episode (Design Spec §6.4); `environment_json` holds reuse-relevant versions."""
    if req.ended_at is not None and req.ended_at < req.started_at:
        raise ValidationError("ended_at must not be earlier than started_at")

    payload: dict[str, Any] = {
        "episode_type": req.episode_type,
        "started_at": req.started_at.isoformat(),
        "ended_at": req.ended_at.isoformat() if req.ended_at else None,
        "environment_json": req.environment_json,
        "parent_episode_id": req.parent_episode_id,
    }

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)
        _require_actor(ctx, req.scope_id, req.actor_id)
        if req.parent_episode_id is not None:
            parent = ctx.session.get(Episode, as_uuid(req.parent_episode_id))
            if parent is None:
                raise ResourceNotFoundError(
                    "parent episode not found",
                    context={"episode_id": req.parent_episode_id},
                )
            if str(parent.scope_id) != req.scope_id:
                raise ScopeForbiddenError(
                    "parent episode belongs to another scope",
                    context={"episode_id": req.parent_episode_id},
                )
        episode_id = ctx.env.idgen.new_id()
        seq = ctx.emit(
            event_type=et.EPISODE_CREATED,
            aggregate_type="episode",
            aggregate_id=episode_id,
            payload_json={"resource_type": "episode", "resource_id": episode_id},
            occurred_at=req.started_at,
        )
        ctx.session.add(
            Episode(
                episode_id=as_uuid(episode_id),
                scope_id=as_uuid(req.scope_id),
                episode_type=req.episode_type,
                started_at=req.started_at,
                ended_at=req.ended_at,
                environment_json=dict(req.environment_json),
                agent_actor_id=as_uuid(req.actor_id),
                parent_episode_id=(
                    as_uuid(req.parent_episode_id) if req.parent_episode_id else None
                ),
                event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        return {"episode_id": episode_id}

    return execute_canonical(
        env,
        operation="episode.create",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


def record_observation(
    env: AppEnv,
    req: RecordObservationRequest,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> CommandOutcome:
    """Record a structured Observation (Design Spec §6.4).

    Trust and independence are inherited from the source — structuring never
    upgrades trust or automatically promotes observations into long-term facts
    (§6.4, §8.3). Observations are candidate inputs; long-term facts require
    Claim proposals and evidence links.
    """
    payload: dict[str, Any] = {
        "episode_id": req.episode_id,
        "subject_key": req.subject_key,
        "observation_type": req.observation_type,
        "content_json": req.content_json,
        "observed_at": req.observed_at.isoformat() if req.observed_at else None,
        "source_segment_id": req.source_segment_id,
    }

    # Outside txn: deterministic subject_key normalization (§8.3 M1)
    subject = env.subject_keys.resolve(req.subject_key) if req.subject_key else None

    def body(ctx: CommandContext) -> dict[str, str]:
        ctx.uow.lock_scope(req.scope_id)
        _require_actor(ctx, req.scope_id, req.actor_id)
        if req.episode_id is not None:
            episode = ctx.session.get(Episode, as_uuid(req.episode_id))
            if episode is None:
                raise ResourceNotFoundError(
                    "episode not found", context={"episode_id": req.episode_id}
                )
            if str(episode.scope_id) != req.scope_id:
                raise ScopeForbiddenError("episode belongs to another scope")
        if req.source_segment_id is not None:
            segment = ctx.session.get(ArtifactSegment, as_uuid(req.source_segment_id))
            if segment is None:
                raise ResourceNotFoundError(
                    "segment not found", context={"segment_id": req.source_segment_id}
                )
            if str(segment.scope_id) != req.scope_id:
                raise ScopeForbiddenError("segment belongs to another scope")

        observation_id = ctx.env.idgen.new_id()
        content_json = dict(req.content_json)
        if subject is not None:
            # Preserve unresolved-identity flag on observation (§8.3: uncertain equivalence -> merge proposal)
            content_json.setdefault("subject_key_meta", {})
            content_json["subject_key_meta"] = {
                "subject_key": subject.subject_key,
                "alias_applied": subject.alias_applied,
                "identity_unresolved": subject.identity_unresolved,
                "subject_key_version": subject.subject_key_version,
            }
        seq = ctx.emit(
            event_type=et.OBSERVATION_RECORDED,
            aggregate_type="observation",
            aggregate_id=observation_id,
            payload_json={
                "resource_type": "observation",
                "resource_id": observation_id,
                "source_segment_id": req.source_segment_id,
            },
            occurred_at=req.observed_at,
        )
        ctx.session.add(
            Observation(
                observation_id=as_uuid(observation_id),
                scope_id=as_uuid(req.scope_id),
                episode_id=as_uuid(req.episode_id) if req.episode_id else None,
                subject_key=subject.subject_key if subject else None,
                observation_type=req.observation_type,
                content_json=content_json,
                observed_at=req.observed_at,
                source_segment_id=(
                    as_uuid(req.source_segment_id) if req.source_segment_id else None
                ),
                generated_by_actor_id=as_uuid(req.actor_id),
                event_seq=seq,
                recorded_at=ctx.events.recorded_at,
            )
        )
        return {"observation_id": observation_id}

    return execute_canonical(
        env,
        operation="observation.record",
        request=req,
        request_payload=payload,
        body=body,
        fault_hook=fault_hook,
    )


# --------------------------------------------------------------------------- #
# Internal
# --------------------------------------------------------------------------- #
def _check_media_allowed(env: AppEnv, media_type: str) -> None:
    """Validate `media_type` against `config.artifact.allowed_media_types` (Design Spec §8.1)."""
    allowed = list(env.allowed_media_types)
    if "*/*" in allowed or media_type in allowed:
        return
    raise ValidationError(
        "media_type not allowed", context={"media_type": media_type, "allowed": allowed}
    )


def _require_source(ctx: CommandContext, scope_id: str, source_id: str) -> Source:
    """Ensure source exists and belongs to the command scope (§8.4: no cross-scope access)."""
    source = ctx.session.get(Source, as_uuid(source_id))
    if source is None:
        raise ResourceNotFoundError("source not found", context={"source_id": source_id})
    if str(source.scope_id) != scope_id:
        raise ScopeForbiddenError(
            "source belongs to another scope", context={"source_id": source_id}
        )
    return source


def _require_actor(ctx: CommandContext, scope_id: str, actor_id: str) -> Actor:
    actor = ctx.session.get(Actor, as_uuid(actor_id))
    if actor is None:
        raise ResourceNotFoundError("actor not found", context={"actor_id": actor_id})
    if str(actor.scope_id) != scope_id:
        raise ScopeForbiddenError(
            "actor belongs to another scope", context={"actor_id": actor_id}
        )
    return actor


def _next_revision_no(ctx: CommandContext, source_id: str) -> int:
    """Return next revision number within a source (unique `(source_id, revision_no)` guards concurrency)."""
    current = ctx.session.execute(
        select(func.coalesce(func.max(SourceRevision.revision_no), 0)).where(
            SourceRevision.source_id == as_uuid(source_id)
        )
    ).scalar_one()
    return int(current) + 1


def physical_refcount(ctx_or_session: Any, storage_key: str) -> int:
    """Return reference count for a cross-scope shared physical object (§8.2: governs physical deletion).

    Refcount equals the number of Artifact rows referencing `storage_key`
    (scope metadata remains independent).
    """
    session = getattr(ctx_or_session, "session", ctx_or_session)
    return int(
        session.execute(
            select(func.count()).select_from(Artifact).where(Artifact.storage_key == storage_key)
        ).scalar_one()
    )


def sha256_of_bytes(data: bytes) -> str:
    """Content-hash helper shared by tests and utility scripts (§5.1 lowercase hex SHA-256)."""
    return sha256_hex(data)


__all__ = [
    "OBSERVATION_EXTRACT_VERSION",
    "TEXT_PARSER_VERSION",
    "capture_artifact",
    "create_episode",
    "physical_refcount",
    "record_observation",
    "sha256_of_bytes",
]
