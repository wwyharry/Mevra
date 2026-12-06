"""Worker job handler registration (Design Spec §8.1, §8.3, §8.5, §12.1; `workers/registry` contract).

Registers `JobType` -> handler mappings:

- `ARTIFACT_PARSE` (§8.1): reads and parses text artifacts **outside** any
  transaction -> short transaction writes Segments + `SEGMENT_RECORDED` events
  + enqueues `OBSERVATION_EXTRACT`. Parse failures retain the Artifact and an
  explicit failure status (`JobError` category) for retry without fabricating
  empty text;
- `OBSERVATION_EXTRACT` (§8.3): runs `ModelGateway.extract_structured` **outside**
  any transaction -> application-layer validation (§8.3 six rules) -> short
  transaction writes Observation/Claim candidates + lineage;
- `BELIEF_RECOMPUTE` (§8.5): job wrapper sharing the same logic as
  `recompute_belief`.

Handlers never hold database transactions across model calls (INV-016): read,
compute, and write phases are strictly separated so model invocations never run
inside a transaction. Registration runs via `register_handlers(registry)`
(called by `workers.bootstrap`).
"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from sqlalchemy import func, select

from agent_memory.application.commands import AppEnv, as_uuid
from agent_memory.application.commands.belief import recompute_belief
from agent_memory.application.commands.capture import (
    OBSERVATION_EXTRACT_VERSION,
    TEXT_PARSER_VERSION,
)
from agent_memory.application.dto import RecomputeBeliefRequest
from agent_memory.application.events import EventBuilder
from agent_memory.domain import event_types as et
from agent_memory.domain.enums import ClaimType, ErrorCategory, JobType
from agent_memory.domain.value_objects import content_hash, normalize_text, sha256_hex
from agent_memory.infrastructure.db.models_core import (
    Artifact,
    ArtifactSegment,
    Claim,
    ClaimVersion,
    Observation,
    TransformationLineage,
)
from agent_memory.infrastructure.db.models_ops import Job
from agent_memory.workers.registry import HandlerRegistry, JobContext, JobError

#: Text media prefixes (ARTIFACT_PARSE handles text only; others retain failure state, §8.1)
_TEXT_MEDIA_PREFIXES = ("text/",)
_TEXT_MEDIA_TYPES = frozenset(
    {"application/json", "application/xml", "application/x-ndjson", "application/yaml"}
)

#: Maximum segments per artifact (truncated beyond limit and declared in result, §6.11 truncation discipline)
MAX_SEGMENTS = 500

#: Low-confidence threshold (§8.3 Rule 6: keep unknown rather than auto-completing)
LOW_CONFIDENCE_THRESHOLD = 0.2

#: Schema and prompt versions for observation extraction (§5.5 structured output lineage)
EXTRACT_SCHEMA_VERSION = "observation-extract-v1"
EXTRACT_PROMPT_VERSION = "observation-extract-p1"


def register_handlers(registry: HandlerRegistry) -> None:
    """Register M1 job handlers with `HandlerRegistry` (`workers/registry` contract)."""
    registry.register(JobType.ARTIFACT_PARSE, handle_artifact_parse, job_version=1)
    registry.register(JobType.OBSERVATION_EXTRACT, handle_observation_extract, job_version=1)
    registry.register(JobType.BELIEF_RECOMPUTE, handle_belief_recompute, job_version=1)


# --------------------------------------------------------------------------- #
# ARTIFACT_PARSE (§8.1)
# --------------------------------------------------------------------------- #
def handle_artifact_parse(ctx: JobContext) -> dict[str, Any] | None:
    """Parse a text Artifact into Segments (Design Spec §8.1)."""
    env = _env(ctx)
    artifact_id = ctx.payload.get("artifact_id")
    scope_id = ctx.payload.get("scope_id") or ctx.scope_id
    actor_id = ctx.payload.get("actor_id")
    parser_version = ctx.payload.get("parser_version", TEXT_PARSER_VERSION)
    if not artifact_id or not scope_id:
        raise JobError("artifact_id and scope_id are required", category=ErrorCategory.PERMANENT)

    # --- Txn A: short metadata read (read/compute/write separation, INV-016) ---
    with env.session_factory() as session:
        artifact = session.get(Artifact, as_uuid(artifact_id))
        if artifact is None:
            raise JobError("artifact not found", category=ErrorCategory.PERMANENT)
        storage_key = artifact.storage_key
        media_type = artifact.media_type
        artifact_scope_id = str(artifact.scope_id)
        encryption_json = artifact.encryption_json

    # --- Outside txn: read content and parse (§8.1: never execute scripts; treat as untrusted data) ---
    if not _is_text_media(media_type):
        raise JobError(
            f"no parser for media_type {media_type} "
            "(parse failures preserve explicit failure status, Design Spec §8.1)",
            category=ErrorCategory.PERMANENT,
            detail={"artifact_id": artifact_id, "media_type": media_type},
        )
    if env.artifact_store is None:  # pragma: no cover - wiring error
        raise JobError("artifact store is not configured", category=ErrorCategory.PERMANENT)
    raw = env.artifact_store.open_verified(storage_key)
    if encryption_json:
        # Envelope-encrypted read path (§8.2, §15.6): decrypt via per-scope DEK; fails if DEK destroyed.
        from agent_memory.domain.errors import ContentDeletedError
        from agent_memory.infrastructure.adapters.key_provider import (
            decrypt_artifact_content,
        )

        if env.key_provider is None:
            raise JobError(
                "encrypted artifact requires key_provider",
                category=ErrorCategory.PERMANENT,
                detail={"artifact_id": artifact_id},
            )
        try:
            raw = decrypt_artifact_content(
                env.key_provider, artifact_scope_id, encryption_json, raw
            )
        except ContentDeletedError as exc:
            raise JobError(
                "artifact content is unreadable (DEK destroyed, Design Spec §15.6)",
                category=ErrorCategory.PERMANENT,
                detail={"artifact_id": artifact_id},
            ) from exc
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise JobError(
            "artifact content is not valid UTF-8 text (no empty-body fabrication, Design Spec §8.1)",
            category=ErrorCategory.PERMANENT,
            detail={"artifact_id": artifact_id},
        ) from exc
    segments = _split_segments(text)

    # --- Txn B: short txn writing Segments + events + extraction job (§8.1, §12.1) ---
    def body(session: Any, events: EventBuilder) -> dict[str, str]:
        existing = session.execute(
            select(func.count(ArtifactSegment.segment_id)).where(
                ArtifactSegment.artifact_id == as_uuid(artifact_id)
            )
        ).scalar_one()
        if int(existing) > 0:
            # Idempotency: same artifact + parser version yields at most one active segment set (§12.1)
            return {"artifact_id": artifact_id, "segments": str(existing), "skipped": "parsed"}
        input_texts: list[str] = []
        for ordinal, (segment_text, locator) in enumerate(segments, start=1):
            segment_id = env.idgen.new_id()
            norm_hash = content_hash(normalize_text(segment_text))
            seq = events.add(
                event_type=et.SEGMENT_RECORDED,
                aggregate_type="artifact",
                aggregate_id=artifact_id,
                event_seq=env.ledger.next_event_seq(),
                payload_json={
                    "resource_type": "artifact_segment",
                    "resource_id": segment_id,
                    "artifact_id": artifact_id,
                    "segment_ordinal": ordinal,
                },
            )
            session.add(
                ArtifactSegment(
                    segment_id=as_uuid(segment_id),
                    artifact_id=as_uuid(artifact_id),
                    scope_id=as_uuid(scope_id),
                    segment_ordinal=ordinal,
                    locator_json=locator,
                    content_text=segment_text,
                    content_sha256=norm_hash,
                    normalization_version="segment-norm-v1",
                    observed_at=None,
                    event_seq=seq,
                    recorded_at=events.recorded_at,
                )
            )
            input_texts.append(segment_text)
        artifact_row = session.get(Artifact, as_uuid(artifact_id))
        if artifact_row is not None:
            artifact_row.parser_version = parser_version
        # Extraction job (§12.1 observation_extract): deduplicated by input hash + extract version
        input_hash = sha256_hex("\n\n".join(input_texts))
        _enqueue(
            env,
            session,
            events,
            job_type=JobType.OBSERVATION_EXTRACT,
            payload={
                "artifact_id": artifact_id,
                "scope_id": scope_id,
                "actor_id": actor_id,
                "segment_ids": [],
                "input_hash": input_hash,
                "extract_version": OBSERVATION_EXTRACT_VERSION,
            },
            # Scope isolation (§5.3): identical content in other scopes must not share a global dedupe key
            dedupe_key=(
                f"observation_extract:{scope_id}:{input_hash}:{OBSERVATION_EXTRACT_VERSION}"
            ),
            scope_id=scope_id,
            correlation_id=ctx.correlation_id,
        )
        return {"artifact_id": artifact_id, "segments": str(len(segments))}

    return _worker_write(env, ctx, scope_id, body)


# --------------------------------------------------------------------------- #
# OBSERVATION_EXTRACT (§8.3)
# --------------------------------------------------------------------------- #
def handle_observation_extract(ctx: JobContext) -> dict[str, Any] | None:
    """Extract candidates outside txn -> validate (§8.3 six rules) -> short txn writes Observations/Claims."""
    env = _env(ctx)
    payload = ctx.payload
    artifact_id = payload.get("artifact_id")
    scope_id = payload.get("scope_id") or ctx.scope_id
    actor_id = payload.get("actor_id")
    input_hash = payload.get("input_hash", "")
    extract_version = payload.get("extract_version", OBSERVATION_EXTRACT_VERSION)
    if not artifact_id or not scope_id or not actor_id:
        raise JobError(
            "artifact_id, scope_id and actor_id are required",
            category=ErrorCategory.PERMANENT,
        )

    # --- Txn A: short segment read (§8.6: reload canonical records within authorized scope) ---
    with env.session_factory() as session:
        segments = (
            session.execute(
                select(ArtifactSegment)
                .where(ArtifactSegment.artifact_id == as_uuid(artifact_id))
                .order_by(ArtifactSegment.segment_ordinal)
            )
            .scalars()
            .all()
        )
        # Deduplicate by input hash + extract version (§8.3 Rule 5, §12.1)
        extraction_key = f"{input_hash}:{extract_version}"
        already = session.execute(
            select(Observation.observation_id).where(
                Observation.scope_id == as_uuid(scope_id),
                Observation.content_json["extraction_key"].astext == extraction_key,
            )
        ).first()
        if already is not None:
            return {"skipped": "already_extracted", "extraction_key": extraction_key}
    if not segments:
        return {"observations": 0, "claim_candidates": 0}

    segment_ids = [str(s.segment_id) for s in segments]
    # Provide segment_id anchors so the model binds source_segment_ref accurately (Design Spec §8.3)
    input_text = "\n\n".join(
        f"[segment_id={s.segment_id}]\n{s.content_text or ''}" for s in segments
    )

    # --- Outside txn: model extraction (INV-016: never run inside a DB transaction) ---
    gateway = ctx.model_gateway or env.model_gateway
    if gateway is None:
        raise JobError("model gateway is not configured", category=ErrorCategory.PERMANENT)
    candidates = {
        "segment_ids": segment_ids,
        "source_ids": [],
        "claim_ids": [],
    }
    result = gateway.extract_structured(
        task="observation_extract",
        input_text=input_text,
        schema_version=EXTRACT_SCHEMA_VERSION,
        prompt_version=EXTRACT_PROMPT_VERSION,
        candidates=candidates,
    )
    # Application-layer validation (§8.3 six rules): reject violations; models must not fabricate IDs
    report = _validate_extraction(result.data, candidates=candidates)

    # --- Txn B: short txn writing Observation/Claim candidates + lineage (§5.5, §8.3) ---
    def body(session: Any, events: EventBuilder) -> dict[str, str]:
        lineage_common = {
            "transformation_type": "observation_extract",
            "algorithm_or_model_version": result.model_identity,
            "prompt_version": result.prompt_version,
            "parameters_json": {
                "input_hash": result.input_hash,
                "schema_version": result.output_schema_version,
                "raw_response_ref": result.raw_response_ref,
                "parse_ok": result.parse_ok,
            },
        }
        obs_ids: list[str] = []
        for item in report["accepted_observations"]:
            observation_id = env.idgen.new_id()
            subject = env.subject_keys.resolve(item["subject"]) if item.get("subject") else None
            content_json = {
                **item,
                "extraction_key": extraction_key,
                "model_lineage": {
                    "model_identity": result.model_identity,
                    "prompt_version": result.prompt_version,
                    "input_hash": result.input_hash,
                    "output_schema_version": result.output_schema_version,
                    "raw_response_ref": result.raw_response_ref,
                },
            }
            seq = events.add(
                event_type=et.OBSERVATION_RECORDED,
                aggregate_type="observation",
                aggregate_id=observation_id,
                event_seq=env.ledger.next_event_seq(),
                payload_json={
                    "resource_type": "observation",
                    "resource_id": observation_id,
                    "source_segment_id": item.get("source_segment_ref"),
                },
            )
            session.add(
                Observation(
                    observation_id=as_uuid(observation_id),
                    scope_id=as_uuid(scope_id),
                    episode_id=None,
                    subject_key=subject.subject_key if subject else None,
                    observation_type="extracted",
                    content_json=content_json,
                    observed_at=None,
                    source_segment_id=(
                        as_uuid(item["source_segment_ref"])
                        if item.get("source_segment_ref")
                        else None
                    ),
                    generated_by_actor_id=as_uuid(actor_id),
                    event_seq=seq,
                    recorded_at=events.recorded_at,
                )
            )
            session.add(
                TransformationLineage(
                    lineage_id=as_uuid(env.idgen.new_id()),
                    scope_id=as_uuid(scope_id),
                    output_type="observation",
                    output_id=as_uuid(observation_id),
                    input_type="segment",
                    input_id=as_uuid(item["source_segment_ref"])
                    if item.get("source_segment_ref")
                    else as_uuid(segment_ids[0]),
                    actor_id=as_uuid(actor_id),
                    event_seq=seq,
                    recorded_at=events.recorded_at,
                    **lineage_common,
                )
            )
            obs_ids.append(observation_id)

        claim_ids: list[str] = []
        for cand in report["accepted_claims"]:
            claim_id = env.idgen.new_id()
            claim_version_id = env.idgen.new_id()
            subject = env.subject_keys.resolve(cand["subject"])
            seq_claim = events.add(
                event_type=et.CLAIM_CREATED,
                aggregate_type="claim",
                aggregate_id=claim_id,
                event_seq=env.ledger.next_event_seq(),
                payload_json={"resource_type": "claim", "resource_id": claim_id},
            )
            seq_version = events.add(
                event_type=et.CLAIM_VERSION_APPENDED,
                aggregate_type="claim",
                aggregate_id=claim_id,
                event_seq=env.ledger.next_event_seq(),
                payload_json={
                    "resource_type": "claim_version",
                    "resource_id": claim_version_id,
                    "claim_id": claim_id,
                    "version_no": 1,
                },
            )
            session.add(
                Claim(
                    claim_id=as_uuid(claim_id),
                    scope_id=as_uuid(scope_id),
                    subject_key=subject.subject_key,
                    claim_type=ClaimType.HYPOTHESIS.value,
                    created_by_actor_id=as_uuid(actor_id),
                    created_event_seq=seq_claim,
                    recorded_at=events.recorded_at,
                )
            )
            # Explicit FK ordering: flush Claim before inserting ClaimVersion
            session.flush()
            session.add(
                ClaimVersion(
                    claim_version_id=as_uuid(claim_version_id),
                    claim_id=as_uuid(claim_id),
                    scope_id=as_uuid(scope_id),
                    version_no=1,
                    content_text=cand["content_text"],
                    content_json={
                        **cand.get("content_json", {}),
                        "identity_unresolved": subject.identity_unresolved,
                        "model_derived": True,
                        "extraction_key": extraction_key,
                    },
                    valid_range=_unbounded_range(),
                    language=cand.get("language", "zh"),
                    content_hash=content_hash(normalize_text(cand["content_text"])),
                    change_reason="model_proposed_candidate",
                    based_on_version_id=None,
                    event_seq=seq_version,
                    recorded_at=events.recorded_at,
                )
            )
            session.add(
                TransformationLineage(
                    lineage_id=as_uuid(env.idgen.new_id()),
                    scope_id=as_uuid(scope_id),
                    output_type="claim",
                    output_id=as_uuid(claim_id),
                    input_type="segment",
                    input_id=as_uuid(cand.get("source_segment_ref") or segment_ids[0]),
                    actor_id=as_uuid(actor_id),
                    event_seq=seq_version,
                    recorded_at=events.recorded_at,
                    **lineage_common,
                )
            )
            claim_ids.append(claim_id)
        return {
            "observations": str(len(obs_ids)),
            "claim_candidates": str(len(claim_ids)),
            "rejected": str(len(report["rejected"])),
        }

    return _worker_write(env, ctx, scope_id, body)


# --------------------------------------------------------------------------- #
# BELIEF_RECOMPUTE (§8.5)
# --------------------------------------------------------------------------- #
def handle_belief_recompute(ctx: JobContext) -> dict[str, Any] | None:
    """Job wrapper for belief recomputation (shares `recompute_belief` logic, Design Spec §8.5)."""
    env = _env(ctx)
    claim_id = ctx.payload.get("claim_id")
    scope_id = ctx.payload.get("scope_id") or ctx.scope_id
    actor_id = ctx.payload.get("actor_id")
    if not claim_id or not scope_id or not actor_id:
        raise JobError(
            "claim_id, scope_id and actor_id are required", category=ErrorCategory.PERMANENT
        )
    req = RecomputeBeliefRequest(
        scope_id=scope_id,
        actor_id=actor_id,
        # Job idempotency: re-executing the same job returns the first outcome (§12.1 head + cause event)
        idempotency_key=f"job:{ctx.job_id}",
        correlation_id=str(ctx.correlation_id) if ctx.correlation_id else None,
        claim_id=claim_id,
        knowledge_seq=ctx.payload.get("knowledge_seq"),
    )
    outcome = recompute_belief(env, req)
    return {"outcome": outcome.model_dump(mode="json")}


# --------------------------------------------------------------------------- #
# Validation (§8.3 six rules)
# --------------------------------------------------------------------------- #
def _validate_extraction(
    data: dict[str, Any], *, candidates: dict[str, list[str]]
) -> dict[str, Any]:
    """Validate structured extraction output at the application layer (Design Spec §8.3 six rules).

    Rule 3 violations (IDs outside the system-provided candidate set) reject the
    entire result via `JobError`; Rule 1/2 incomplete candidates go into
    `rejected` (never auto-completed); Rule 6 low-confidence items keep
    `confidence_state = "unknown"`.
    """
    if not isinstance(data, dict):
        raise JobError("extraction result is not an object", category=ErrorCategory.PERMANENT)
    allowed = {k: set(v) for k, v in candidates.items()}

    # Rule 3: model-emitted source_id / claim_id / evidence_link_id must come from candidate sets
    _reject_forged_ids(data.get("observations", []) or [], allowed)
    _reject_forged_ids(data.get("claim_candidates", []) or [], allowed)

    accepted_observations: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    for item in data.get("observations", []) or []:
        if not isinstance(item, dict):
            rejected.append({"reason": "not_an_object"})
            continue
        seg_ref = item.get("source_segment_ref")
        user_unverified = bool(item.get("user_unverified"))
        known_segments = allowed.get("segment_ids", set())
        if not user_unverified and (not seg_ref or seg_ref not in known_segments):
            # Rule 1: each candidate must cite a locatable input segment or be flagged user_unverified
            rejected.append({"reason": "no_locatable_input_segment", "item": item})
            continue
        missing = [
            f
            for f in ("subject", "predicate", "object")
            if not item.get(f) and not item.get("unknown")
        ]
        if missing:
            # Rule 2: subject/predicate/object must not be omitted without basis
            rejected.append({"reason": "missing_semantic_fields", "fields": missing, "item": item})
            continue
        confidence = item.get("confidence")
        item_out = dict(item)
        if confidence is None or float(confidence) < LOW_CONFIDENCE_THRESHOLD:
            # Rule 6: keep low-confidence/undecidable items as unknown without auto-completion
            item_out["confidence_state"] = "unknown"
        accepted_observations.append(item_out)

    accepted_claims: list[dict[str, Any]] = []
    for cand in data.get("claim_candidates", []) or []:
        if not isinstance(cand, dict) or not cand.get("content_text"):
            rejected.append({"reason": "claim_candidate_without_content", "item": cand})
            continue
        seg_ref = cand.get("source_segment_ref")
        if seg_ref and seg_ref not in allowed.get("segment_ids", set()):
            raise JobError(
                "model proposed segment outside candidate set (Design Spec §8.3 Rule 3)",
                category=ErrorCategory.PERMANENT,
                detail={"source_segment_ref": seg_ref},
            )
        confidence = cand.get("confidence")
        if confidence is not None and float(confidence) < LOW_CONFIDENCE_THRESHOLD:
            rejected.append({"reason": "low_confidence_claim_candidate", "item": cand})
            continue
        if not cand.get("subject"):
            rejected.append({"reason": "claim_candidate_without_subject", "item": cand})
            continue
        accepted_claims.append(cand)

    return {
        "accepted_observations": accepted_observations,
        "accepted_claims": accepted_claims,
        "rejected": rejected,
    }


# --------------------------------------------------------------------------- #
# Internal
# --------------------------------------------------------------------------- #
def _reject_forged_ids(items: list[Any], allowed: dict[str, set[str]]) -> None:
    """Rule 3 (§8.3): reject the entire batch on unauthorized IDs; models must not invent IDs."""
    id_fields = {"source_id": "source_ids", "claim_id": "claim_ids", "evidence_link_id": None}
    for item in items:
        if not isinstance(item, dict):
            continue
        for field_name, allowed_key in id_fields.items():
            used = item.get(field_name)
            if used and allowed_key and used not in allowed.get(allowed_key, set()):
                raise JobError(
                    f"model proposed {field_name} outside candidate set (Design Spec §8.3 Rule 3)",
                    category=ErrorCategory.PERMANENT,
                    detail={field_name: used},
                )


def _env(ctx: JobContext) -> AppEnv:
    env = ctx.services.get("app_env")
    if not isinstance(env, AppEnv):
        raise JobError("services['app_env'] is not configured", category=ErrorCategory.PERMANENT)
    return env


def _is_text_media(media_type: str) -> bool:
    mt = media_type.split(";", 1)[0].strip().lower()
    return mt.startswith(_TEXT_MEDIA_PREFIXES) or mt in _TEXT_MEDIA_TYPES


def _split_segments(text: str) -> list[tuple[str, dict[str, Any]]]:
    """Deterministic blank-line text splitting (single segment if none), capped at MAX_SEGMENTS (§12.1)."""
    paragraphs: list[str] = []
    for block in text.split("\n\n"):
        stripped = block.strip()
        if stripped:
            paragraphs.append(stripped)
    if not paragraphs and text.strip():
        paragraphs = [text.strip()]
    result: list[tuple[str, dict[str, Any]]] = []
    for index, para in enumerate(paragraphs[:MAX_SEGMENTS], start=1):
        result.append((para, {"kind": "paragraph", "paragraph_index": index}))
    return result


def _worker_write(
    env: AppEnv,
    ctx: JobContext,
    scope_id: str,
    body: Any,
) -> dict[str, Any]:
    """Short-transaction worker write: allocates sequences via LedgerWriter and updates checkpoint (§7.3)."""
    now = env.clock.now()
    uow = env.new_uow()
    with uow:
        events = EventBuilder(
            idempotency_prefix=f"job:{ctx.job_id}",
            actor_id=str(ctx.payload.get("actor_id") or ""),
            scope_id=scope_id,
            correlation_id=UUID(str(ctx.correlation_id)) if ctx.correlation_id else None,
            recorded_at=now,
        )
        if not events.actor_id:
            raise JobError("actor_id is required in job payload", category=ErrorCategory.PERMANENT)
        result = body(uow.session, events)
        events.flush(uow.session, next_event_id=env.idgen.new_id)
        max_seq = events.max_event_seq
        if max_seq > 0:
            env.ledger.update_checkpoint(max_seq)
        uow.commit()
    env.ledger.notify_wakeup()
    return result


def _enqueue(
    env: AppEnv,
    session: Any,
    events: EventBuilder,
    *,
    job_type: JobType,
    payload: dict[str, Any],
    dedupe_key: str,
    scope_id: str,
    correlation_id: Any,
) -> str:
    """Enqueue a follow-up job inside the worker's short transaction (atomic with Segment writes, §8.6)."""
    job_id = env.idgen.new_id()
    now = env.clock.now()
    session.add(
        Job(
            job_id=as_uuid(job_id),
            scope_id=as_uuid(scope_id),
            job_type=job_type.value,
            job_version=1,
            payload_json=dict(payload),
            status="queued",
            priority=100,
            dedupe_key=dedupe_key,
            available_at=now,
            lease_owner=None,
            lease_expires_at=None,
            heartbeat_at=None,
            fence_token=0,
            max_attempts=5,
            attempt_count=0,
            last_error_code=None,
            correlation_id=UUID(str(correlation_id)) if correlation_id else None,
            created_event_seq=max(events.max_event_seq, 1),
            created_at=now,
            updated_at=now,
        )
    )
    return job_id


def _unbounded_range() -> Any:
    from sqlalchemy.dialects.postgresql import Range

    return Range(None, None, bounds="[)")


__all__ = [
    "EXTRACT_PROMPT_VERSION",
    "EXTRACT_SCHEMA_VERSION",
    "LOW_CONFIDENCE_THRESHOLD",
    "MAX_SEGMENTS",
    "handle_artifact_parse",
    "handle_belief_recompute",
    "handle_observation_extract",
    "register_handlers",
]
