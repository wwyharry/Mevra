"""Ten-step deletion propagation protocol (Design Spec §15.4).

Execution order (Design Spec §15.4):
1. Freeze scope: record selector resolution watermark and block new related work
   (cancel active jobs referencing targets);
2. Impact closure: strictly driven by structured references (`selectors.resolve_selector`
   resolves a deterministic manifest and persists the watermark in
   `ops.deletion_requests.selector_json.resolved`);
3. Disable reads: mark current views `deleting`, invalidate caches, and cancel obsolete jobs;
4. Purge derived copies: physically delete full-text, vector, graph, summary, context
   package, retrieval cache, and shadow copies;
5. Purge canonical payloads: delete Artifact files (with handle-lock retry), clear body
   text and reversible representations, and redact event payloads via the privileged
   `redaction` path (Design Spec §15.5);
6. Preserve minimal audit trail: Tombstone + `ContentDeleted` event (referencing only the
   Tombstone, never retaining plaintext);
7. Recompute surviving objects: re-aggregate remaining evidence; objects whose sole basis
   was deleted are withdrawn (default) or deleted per policy;
8. Dual-channel verification: reference-table checks plus sampled scans across full-text,
   vectors, caches, and files as a fallback;
9. Completion report: per-store status, failures, backup limits (including DEK destruction
   proof), and recomputation watermark;
10. Continuous protection: Tombstones are applied during projection rebuilds and old
    backup restores to prevent resurrection (`deletion.tombstones.tombstone_lookup` /
    `projection.base.load_deletion_state`).

Short transactions and idempotency (Design Spec §15.4): deletion resumes per object across
short transactions; purging an object and updating its `DeletionItem` status are atomic in
the same transaction; `completed` is set only after all required items succeed.
**JSONB body LIKE scans are prohibited**: references are located by exact structured key
equality; `jsonb_path_exists` is used only in verification channel B as a transitional
supplemental check (to be removed once migration completes).

Content clearing semantics: referenced canonical rows retain their skeleton (preserving
foreign-key integrity for frozen `JudgmentSnapshot` audits) while body and reversible
columns are overwritten with constant placeholders (`CLEARED_*`, never content-derived
hashes); derived projection rows and physical files are deleted directly (§15.4 steps 4–5).
"""

from __future__ import annotations

import hashlib
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import String, cast, delete, func, literal_column, or_, select, text, update
from sqlalchemy.orm import Session

from agent_memory.domain import event_types as et
from agent_memory.domain.enums import CommitKind, DeletionType, JobStatus
from agent_memory.domain.errors import InvariantViolationError, ResourceNotFoundError
from agent_memory.deletion.redaction import (
    find_event_seqs_for_targets,
    issue_grant,
    redact_events,
)
from agent_memory.deletion.selectors import ResolvedDeletion
from agent_memory.deletion.tombstones import is_deleted, write_tombstone
from agent_memory.infrastructure.db.models_core import (
    Artifact,
    ArtifactSegment,
    BeliefRevision,
    ClaimVersion,
    Episode,
    EvidenceLink,
    JudgmentBasis,
    JudgmentSnapshot,
    Observation,
    PatternVersion,
    ProcedureVersion,
    Source,
    TransformationLineage,
)
from agent_memory.infrastructure.db.models_ops import DeletionItem, DeletionRequest, Job
from agent_memory.infrastructure.db.models_projection import (
    ContextPackage,
    CurrentBelief,
    Embedding,
    GraphEdge,
    PackageItemRef,
    RetrievalTrace,
    SearchDocument,
    Summary,
)

if TYPE_CHECKING:  # pragma: no cover - typing only
    # Deferred import: deletion <-> application form a package cycle (application.services
    # imports deletion.propagation). Avoid module-level imports of application.
    from agent_memory.application.commands import AppEnv
    from agent_memory.domain.ports import ArtifactStore, KeyProvider, StagingStore


def as_uuid(value: str) -> uuid.UUID:
    """Convert string to UUID (defers importing application.commands to break circular import)."""
    from agent_memory.application.commands import as_uuid as _application_as_uuid

    return _application_as_uuid(value)

# --------------------------------------------------------------------------- #
# Status vocabulary (ops.deletion_requests / ops.deletion_items)
# --------------------------------------------------------------------------- #
REQUEST_STATUS_APPROVED = "approved"
REQUEST_STATUS_RUNNING = "running"
REQUEST_STATUS_COMPLETED = "completed"
REQUEST_STATUS_FAILED = "failed"

ITEM_ACTION_PURGE = "purge"
ITEM_ACTION_RECOMPUTE = "recompute"
ITEM_ACTION_VERIFY = "verify"

ITEM_STATUS_PENDING = "pending"
ITEM_STATUS_DONE = "done"
ITEM_STATUS_FAILED = "failed"

#: Constant placeholders for cleared content (no content-derived hashes; satisfies NOT NULL)
CLEARED_TEXT = ""
CLEARED_JSON: dict[str, Any] = {}
CLEARED_SHA256 = hashlib.sha256(b"").hexdigest()
#: Placeholder for cleared storage_key (content-addressed keys are content hashes and must not remain)
DELETED_STORAGE_KEY = "deleted"

#: Policy for surviving objects whose sole basis was deleted (§15.4 step 7): withdraw (default) or delete
SURVIVOR_WITHDRAW = "withdraw"
SURVIVOR_DELETE = "delete"

#: Sampling cap for verification channel B fallback scan (Design Spec §15.4 step 8)
VERIFY_SAMPLE_LIMIT = 25

#: Structured reference keys in event/job payloads (exact match only; aligns with redaction)
_RESOURCE_KEYS = (
    "resource_id",
    "artifact_id",
    "segment_id",
    "observation_id",
    "claim_id",
    "claim_version_id",
    "evidence_link_id",
    "belief_revision_id",
    "source_id",
    "context_package_id",
)

#: Content-producing job types cancelled during scope freeze to avoid creating new copies
_CONTENT_JOB_TYPES = (
    "artifact_parse",
    "observation_extract",
    "embedding_prepare",
    "projection_catch_up",
    "belief_recompute",
)

_ACTIVE_JOB_STATUSES = (
    JobStatus.QUEUED.value,
    JobStatus.RETRY_WAIT.value,
    JobStatus.LEASED.value,
    JobStatus.RUNNING.value,
)

#: DELETE_CONTENT job type value (must not cancel itself during freeze)
_JOB_TYPE_DELETE_CONTENT = "delete_content"


@dataclass(frozen=True, slots=True)
class RequestSnapshot:
    """Detached snapshot of a deletion request passed across short transactions without holding ORM rows."""

    deletion_request_id: str
    scope_id: str
    requested_by_actor_id: str
    authorization_json: dict[str, Any]
    selector_json: dict[str, Any]
    deletion_policy: str
    status: str
    backup_policy_json: dict[str, Any]
    created_at: datetime


@dataclass(slots=True)
class DeletionContext:
    """Execution context for a deletion propagation run (resumable across attempts)."""

    env: AppEnv
    request: RequestSnapshot
    resolved: ResolvedDeletion
    actor_id: str
    key_provider: KeyProvider | None = None
    artifact_store: ArtifactStore | None = None
    staging_store: StagingStore | None = None
    #: Policy for surviving objects whose sole basis was deleted (`backup_policy_json.survivor_policy`)
    survivor_policy: str = SURVIVOR_WITHDRAW
    report: dict[str, Any] = field(default_factory=dict)
    #: In-process cache mapping artifact_id -> storage_key
    storage_index: dict[str, str] = field(default_factory=dict)


# --------------------------------------------------------------------------- #
# Entry point (shared by DELETE_CONTENT handler and DeletionCommandService)
# --------------------------------------------------------------------------- #
def execute_deletion(
    env: AppEnv,
    *,
    deletion_request_id: str,
    actor_id: str | None = None,
    key_provider: KeyProvider | None = None,
    artifact_store: ArtifactStore | None = None,
    staging_store: StagingStore | None = None,
) -> dict[str, Any]:
    """Execute (or resume) the 10-step propagation for a deletion request; return report (§15.4)."""
    rid = str(as_uuid(deletion_request_id))
    with env.session_factory() as session:
        request = session.get(DeletionRequest, as_uuid(rid))
        if request is None:
            raise ResourceNotFoundError(
                "deletion request not found", context={"deletion_request_id": rid}
            )
        if request.status == REQUEST_STATUS_COMPLETED and request.report_json:
            return dict(request.report_json)  # Idempotent resumption: return existing report
        resolved_raw = dict(request.selector_json or {}).get("resolved")
        if not isinstance(resolved_raw, dict):
            raise InvariantViolationError(
                "deletion request has no resolved manifest (watermark must be persisted; §15.4)",
                context={"deletion_request_id": rid},
            )
        resolved = ResolvedDeletion.from_manifest(resolved_raw, resolved_at=request.created_at)
        request_snapshot = RequestSnapshot(
            deletion_request_id=str(request.deletion_request_id),
            scope_id=str(request.scope_id),
            requested_by_actor_id=str(request.requested_by_actor_id),
            authorization_json=dict(request.authorization_json or {}),
            selector_json=dict(request.selector_json or {}),
            deletion_policy=str(request.deletion_policy),
            status=str(request.status),
            backup_policy_json=dict(request.backup_policy_json or {}),
            created_at=request.created_at,
        )
        survivor_policy = _survivor_policy(request_snapshot)
        exec_actor = actor_id or request_snapshot.requested_by_actor_id

    dc = DeletionContext(
        env=env,
        request=request_snapshot,
        resolved=resolved,
        actor_id=exec_actor,
        key_provider=key_provider,
        artifact_store=artifact_store if artifact_store is not None else env.artifact_store,
        staging_store=staging_store,
        survivor_policy=survivor_policy,
    )
    _set_status(dc, REQUEST_STATUS_RUNNING)
    # Capture encryption state before purging canonical payloads (_purge_canonical_content clears
    # encryption_json).
    dc.report["encryption_state"] = _scope_encryption_state(dc)

    failures: list[dict[str, Any]] = []
    failures.extend(_step_freeze_and_disable(dc))  # Steps 1/3: freeze scope + disable reads
    failures.extend(_step_purge(dc))  # Steps 4/5/6: derived copies, canonical payloads, audit
    failures.extend(_step_recompute(dc))  # Step 7: recompute surviving objects
    failures.extend(_step_redact_judgments(dc))  # Audit minimization: redact judgments with all basis purged

    verify = _step_verify(dc)  # Step 8: dual-channel verification
    return _step_report(dc, failures=failures, verify=verify)  # Steps 9/10


# --------------------------------------------------------------------------- #
# Steps 1/3: freeze scope + disable reads
# --------------------------------------------------------------------------- #
def _step_freeze_and_disable(dc: DeletionContext) -> list[dict[str, Any]]:
    """Freeze scope (record watermark), disable reads, and cancel obsolete jobs (§15.4 steps 1/3)."""
    dc.report["frozen_watermark"] = dc.resolved.resolved_watermark
    dc.report["cancelled_jobs"] = _cancel_related_jobs(dc)
    with dc.env.session_factory() as session:
        dc.report["reads_disabled"] = _disable_reads(session, dc.resolved)
        session.commit()
    return []


def _cancel_related_jobs(dc: DeletionContext) -> list[str]:
    """Cancel active jobs referencing purge targets (exact structured key match, no body scan)."""
    id_texts = [tid for _, tid in dc.resolved.all_target_refs()]
    with dc.env.session_factory() as session:
        stmt = select(Job.job_id).where(Job.status.in_(_ACTIVE_JOB_STATUSES))
        cancelled: list[str] = []
        if id_texts:
            conds = [Job.payload_json[key].astext.in_(id_texts) for key in _RESOURCE_KEYS]
            cancelled.extend(str(r) for r in session.execute(stmt.where(or_(*conds))).scalars())
        # Full-scope deletion: cancel all content-producing jobs (Design Spec §15.4 step 1).
        if dc.resolved.deletion_type == DeletionType.SCOPE.value:
            more = session.execute(
                stmt.where(
                    Job.job_type.in_(_CONTENT_JOB_TYPES),
                    Job.job_type != _JOB_TYPE_DELETE_CONTENT,
                )
            ).scalars()
            cancelled.extend(str(r) for r in more)
        cancelled = sorted(set(cancelled))
        if cancelled:
            session.execute(
                update(Job)
                .where(Job.job_id.in_([as_uuid(j) for j in cancelled]))
                .values(status=JobStatus.CANCELLED.value)
            )
        session.commit()
    return cancelled


def _disable_reads(session: Session, resolved: ResolvedDeletion) -> int:
    """Mark current_beliefs rows `deleting` for targeted/affected claims (§15.4 step 3)."""
    claim_ids = [as_uuid(i) for i in resolved.claim_ids] + [
        as_uuid(i) for i in resolved.recompute_claim_ids
    ]
    if not claim_ids:
        return 0
    result = session.execute(
        update(CurrentBelief)
        .where(CurrentBelief.claim_id.in_(claim_ids))
        .values(availability_status="deleting")
    )
    return int(result.rowcount or 0)


# --------------------------------------------------------------------------- #
# Steps 4/5/6: per-object purge (atomic with DeletionItem status update)
# --------------------------------------------------------------------------- #
def _step_purge(dc: DeletionContext) -> list[dict[str, Any]]:
    """Idempotently purge per DeletionItem (resume pending/failed; skip done)."""
    failures: list[dict[str, Any]] = []
    for item in _ensure_items(dc):
        if item["action"] != ITEM_ACTION_PURGE or item["status"] == ITEM_STATUS_DONE:
            continue
        target_type, target_id = item["target_type"], item["target_token"]
        try:
            _purge_files(dc, target_type, target_id)  # File unlink outside DB tx (handle-lock retry)
            _purge_staging(dc, target_id)  # Clear retrieval/model cache (staging) by key
            _purge_one(dc, target_type, target_id, item["deletion_item_id"])
        except Exception as exc:  # noqa: BLE001 - single object failure must not block remaining items
            _mark_item(dc, item["deletion_item_id"], ITEM_STATUS_FAILED, error=str(exc))
            failures.append(
                {
                    "phase": "purge",
                    "target_type": target_type,
                    "target_id": target_id,
                    "error": f"{type(exc).__name__}: {exc}",
                }
            )
    return failures


def _purge_files(dc: DeletionContext, target_type: str, target_id: str) -> None:
    """Delete physical Artifact files (§15.4 step 5; Design Spec §8.2 ref-counting).

    `LocalArtifactStore.delete` retries via `platform.fs.retry_on_handle_occupied`
    (Design Spec §3.4). Exhausted handle-lock retries must propagate so the DeletionItem
    remains incomplete for resumption — partial deletes caused by Windows file locks must
    never be marked completed (Design Spec §15.7).

    Under content addressing, Artifacts across multiple scopes can share a `storage_key`
    (Design Spec §8.2): before unlinking, count remaining live rows in `core.artifacts` with
    the same key outside the current purge set, and unlink only when the count is zero;
    otherwise clear only metadata for this scope.
    """
    store = dc.artifact_store
    if store is None or target_type != "artifact":
        return
    key = _artifact_storage_key(dc, target_id)
    if not key:
        return
    if _storage_key_has_live_refs(dc, key):
        return  # Another scope/Artifact still references this physical object: metadata only (§8.2)
    store.delete(key)


def _artifact_storage_key(dc: DeletionContext, artifact_id: str) -> str | None:
    """Resolve storage_key for a single Artifact (falls back to DB lookup; None if cleared)."""
    key = _storage_key_index(dc).get(artifact_id)
    if key:
        return key if key != DELETED_STORAGE_KEY else None
    with dc.env.session_factory() as session:
        value = session.execute(
            select(Artifact.storage_key).where(Artifact.artifact_id == as_uuid(artifact_id))
        ).scalar_one_or_none()
    if value is None or value == DELETED_STORAGE_KEY:
        return None
    return str(value)


def _artifact_purge_ids(dc: DeletionContext) -> set[uuid.UUID]:
    """Return Artifact IDs in this request's purge set (excluded from ref-count checks)."""
    return {as_uuid(artifact_id) for artifact_id in dc.resolved.artifact_ids}


def _storage_key_has_live_refs(
    dc: DeletionContext, storage_key: str, *, exclude: set[uuid.UUID] | None = None
) -> bool:
    """Return whether any live Artifact outside the purge set still references `storage_key` (§8.2)."""
    excluded = _artifact_purge_ids(dc) if exclude is None else exclude
    with dc.env.session_factory() as session:
        stmt = select(Artifact.artifact_id).where(Artifact.storage_key == storage_key)
        if excluded:
            stmt = stmt.where(Artifact.artifact_id.not_in(sorted(excluded, key=str)))
        return session.execute(stmt.limit(1)).first() is not None


def _purge_staging(dc: DeletionContext, target_id: str) -> int:
    """Clear retrieval/model cache entries in staging whose key contains target_id (§15.4 step 4)."""
    staging = dc.staging_store
    if staging is None:
        return 0
    removed = 0
    for key in staging.list_keys():
        if f"/{target_id}" in key:
            staging.delete(key)
            removed += 1
    return removed


def _storage_key_index(dc: DeletionContext) -> dict[str, str]:
    """Build artifact_id -> storage_key index from resolved manifest keys via canonical lookup."""
    if dc.storage_index:
        return dc.storage_index
    keys = list(dc.resolved.storage_keys)
    if keys:
        with dc.env.session_factory() as session:
            rows = session.execute(
                select(Artifact.artifact_id, Artifact.storage_key).where(
                    Artifact.storage_key.in_(keys)
                )
            ).all()
        for artifact_id, storage_key in rows:
            dc.storage_index[str(artifact_id)] = str(storage_key)
    return dc.storage_index


def _purge_one(
    dc: DeletionContext, target_type: str, target_id: str, item_id: str | None
) -> None:
    """Purge one object: derived copies, canonical payload, event redaction, Tombstone (§15.4 steps 4–6).

    When `item_id` is provided, the purge and `DeletionItem` status update commit atomically;
    when None, only the purge is performed.
    """
    env = dc.env
    uow = env.new_uow()
    with uow:
        session = uow.session
        _purge_derived_rows(session, dc.resolved, target_type, target_id)
        _purge_canonical_content(session, target_type, target_id)

        # Step 5: redact event payload body/reversible data via privileged path (§15.5)
        grant = issue_grant(str(dc.request.deletion_request_id))
        seqs = find_event_seqs_for_targets(session, [target_id])
        redact_events(session, grant=grant, event_seqs=seqs)

        # Step 6: Tombstone + ContentDeleted (idempotent: skip event if already tombstoned)
        # Deferred import avoids circular dependency until event emission is needed.
        from agent_memory.application.events import EventBuilder

        if not is_deleted(session, target_type=target_type, target_id=target_id):
            events = EventBuilder(
                idempotency_prefix=f"deletion:{dc.request.deletion_request_id}:{target_id}",
                actor_id=dc.actor_id,
                scope_id=str(dc.request.scope_id),
                correlation_id=uuid.UUID(str(dc.request.deletion_request_id)),
                commit_kind=CommitKind.DELETION,
                recorded_at=env.clock.now(),
            )
            seq = env.ledger.next_event_seq()
            tomb = write_tombstone(
                session,
                scope_id=str(dc.request.scope_id),
                target_type=target_type,
                target_id=target_id,
                deletion_type=str(dc.resolved.deletion_type),
                deleted_at=env.clock.now(),
                deletion_request_id=str(dc.request.deletion_request_id),
                event_seq=seq,
            )
            # Event references only the Tombstone and retains no plaintext (§15.4 step 6).
            events.add(
                event_type=et.CONTENT_DELETED,
                aggregate_type=target_type,
                aggregate_id=target_id,
                event_seq=seq,
                payload_json={
                    "target_type": target_type,
                    "target_token": str(tomb.target_token),
                    "tombstone_id": str(tomb.tombstone_id),
                    "deletion_request_id": str(dc.request.deletion_request_id),
                },
            )
            events.flush(session, next_event_id=env.idgen.new_id)
            env.ledger.update_checkpoint(seq)

        if item_id is not None:
            _mark_item_in_session(session, item_id, ITEM_STATUS_DONE)
        uow.commit()
    env.ledger.notify_wakeup()


def _summary_manifest_references(tid: uuid.UUID) -> Any:
    """Match composite summaries whose `source_manifest_json` references `tid` (exact JSONB equality)."""
    return func.jsonb_path_exists(
        Summary.source_manifest_json,
        literal_column("'$.** ? (@ == $id)'::jsonpath"),
        func.jsonb_build_object("id", str(tid)),
    )


def _purge_derived_rows(
    session: Session, resolved: ResolvedDeletion, target_type: str, target_id: str
) -> dict[str, int]:
    """Step 4: physically delete derived copies (search, vectors, graph, summaries, beliefs, packages)."""
    tid = as_uuid(target_id)
    counts: dict[str, int] = {}

    def _run(name: str, stmt: Any) -> None:
        counts[name] = counts.get(name, 0) + int(session.execute(stmt).rowcount or 0)

    _run(
        "search_documents",
        delete(SearchDocument).where(
            (SearchDocument.target_id == tid) | (SearchDocument.target_version_id == tid)
        ),
    )
    _run(
        "embeddings",
        delete(Embedding).where(
            (Embedding.target_id == tid) | (Embedding.target_version_id == tid)
        ),
    )
    _run(
        "graph_edges",
        delete(GraphEdge).where((GraphEdge.from_id == tid) | (GraphEdge.to_id == tid)),
    )
    _run(
        "summaries",
        delete(Summary).where(
            (Summary.target_id == tid)
            | (Summary.target_version_id == tid)
            | _summary_manifest_references(tid)
        ),
    )
    _run(
        "current_beliefs",
        delete(CurrentBelief).where(
            (CurrentBelief.claim_id == tid)
            | (CurrentBelief.claim_version_id == tid)
            | (CurrentBelief.belief_revision_id == tid)
        ),
    )
    # Context packages (from manifest): package, item refs, and retrieval traces (§6.12)
    if target_type == "context_package":
        _run(
            "package_item_refs",
            delete(PackageItemRef).where(PackageItemRef.context_package_id == tid),
        )
        _run(
            "retrieval_traces",
            delete(RetrievalTrace).where(RetrievalTrace.context_package_id == tid),
        )
        _run(
            "context_packages",
            delete(ContextPackage).where(ContextPackage.context_package_id == tid),
        )
    # Item references pointing to this target inside manifest-scoped context packages
    pkg_ids = [as_uuid(p) for p in resolved.context_package_ids]
    if pkg_ids:
        _run(
            "package_item_refs_targets",
            delete(PackageItemRef).where(
                PackageItemRef.target_id == tid,
                PackageItemRef.context_package_id.in_(pkg_ids),
            ),
        )
    # Full-scope deletion: mark shadow copies destroyed and invalidate related evals (§15.4 step 4, §14.5)
    if target_type == "scope":
        counts["shadow_copies"] = _purge_shadow_copies(session, tid)
    return counts


def _purge_shadow_copies(session: Session, scope_id: uuid.UUID) -> int:
    """Purge shadow copies (§14.5): mark destroyed & block eval publishing; SHADOW_DESTROY cleans DB."""
    from agent_memory.evolution.shadow.manager import (
        mark_shadow_destroyed,
        stop_evaluations_for_deletion,
    )
    from agent_memory.infrastructure.db.models_evolution import Proposal, ShadowSnapshot

    rows = session.execute(
        select(ShadowSnapshot.shadow_id)
        .join(Proposal, Proposal.proposal_id == ShadowSnapshot.proposal_id)
        .where(Proposal.scope_id == scope_id)
    ).scalars()
    count = 0
    for shadow_id in rows:
        stop_evaluations_for_deletion(session, shadow_id=str(shadow_id))
        try:
            mark_shadow_destroyed(session, str(shadow_id))
            count += 1
        except ResourceNotFoundError:
            continue
    return count


def _purge_canonical_content(session: Session, target_type: str, target_id: str) -> None:
    """Step 5: clear canonical body/reversible data while keeping row skeletons (§6.8 FK integrity)."""
    tid = as_uuid(target_id)
    # Belief revision chain rationale (§6.6): clear rationale associated with deleted Claim/version.
    _clear_belief_revision_rationale(session, target_type, tid)
    # Transformation lineage parameters (§6.9): clear on both input and output ends to prevent residue.
    _clear_lineage_parameters(session, target_type, tid)
    if target_type == "artifact":
        row = session.get(Artifact, tid)
        if row is not None:
            row.original_name = None
            row.encryption_json = None
            row.storage_key = DELETED_STORAGE_KEY
            row.parser_version = None
    elif target_type == "segment":
        row = session.get(ArtifactSegment, tid)
        if row is not None:
            row.content_text = None
            row.content_sha256 = CLEARED_SHA256
    elif target_type == "observation":
        row = session.get(Observation, tid)
        if row is not None:
            row.content_json = dict(CLEARED_JSON)
    elif target_type == "claim_version":
        row = session.get(ClaimVersion, tid)
        if row is not None:
            row.content_text = CLEARED_TEXT
            row.content_json = dict(CLEARED_JSON)
            row.content_hash = CLEARED_SHA256
    elif target_type == "evidence_link":
        row = session.get(EvidenceLink, tid)
        if row is not None:
            row.rationale_json = dict(CLEARED_JSON)
    elif target_type == "source":
        row = session.get(Source, tid)
        if row is not None:
            row.canonical_locator = None
            row.locator_fingerprint = None
    elif target_type == "pattern_version":
        row = session.get(PatternVersion, tid)
        if row is not None:
            row.statement_json = dict(CLEARED_JSON)
            row.observation_coverage_json = dict(CLEARED_JSON)
            row.claimed_coverage_json = dict(CLEARED_JSON)
            row.unknown_regions_json = dict(CLEARED_JSON)
            row.exceptions_json = dict(CLEARED_JSON)
    elif target_type == "procedure_version":
        row = session.get(ProcedureVersion, tid)
        if row is not None:
            for field_name in (
                "preconditions_json",
                "required_tools_json",
                "steps_json",
                "expected_outcome_json",
                "completion_criteria_json",
                "contraindications_json",
                "failure_handling_json",
                "stop_conditions_json",
                "human_checkpoints_json",
                "permission_ceiling_json",
                "compatible_environment_json",
            ):
                setattr(row, field_name, dict(CLEARED_JSON))
    elif target_type == "belief_revision":
        row = session.get(BeliefRevision, tid)
        if row is not None:
            row.rationale_json = dict(CLEARED_JSON)
    elif target_type == "episode":
        row = session.get(Episode, tid)
        if row is not None:
            row.environment_json = dict(CLEARED_JSON)
    # claim / context_package / scope: no body columns or already physically deleted with derived copies


def _clear_belief_revision_rationale(
    session: Session, target_type: str, tid: uuid.UUID
) -> None:
    """Clear associated `BeliefRevision.rationale_json` (Design Spec §6.6, §15.4 step 5).

    Claim deletion clears all revisions for that claim; ClaimVersion deletion clears
    revisions referencing that version; direct belief_revision deletion clears that row.
    Row skeletons and chain pointers are preserved (Design Spec §6.15-1).
    """
    if target_type == "claim":
        condition = BeliefRevision.claim_id == tid
    elif target_type == "claim_version":
        condition = BeliefRevision.claim_version_id == tid
    elif target_type == "belief_revision":
        condition = BeliefRevision.belief_revision_id == tid
    else:
        return
    session.execute(
        update(BeliefRevision)
        .where(condition)
        .values(rationale_json=dict(CLEARED_JSON))
    )


def _clear_lineage_parameters(session: Session, target_type: str, tid: uuid.UUID) -> None:
    """Clear `TransformationLineage.parameters_json` referencing a deleted target (§6.9).

    Lineage rows and chain pointers remain intact for auditability; only reversible
    parameters/plaintext are cleared.
    """
    session.execute(
        update(TransformationLineage)
        .where(
            or_(
                (TransformationLineage.input_type == target_type)
                & (TransformationLineage.input_id == tid),
                (TransformationLineage.output_type == target_type)
                & (TransformationLineage.output_id == tid),
            )
        )
        .values(parameters_json=dict(CLEARED_JSON))
    )


# --------------------------------------------------------------------------- #
# Step 7: recompute surviving objects
# --------------------------------------------------------------------------- #
def _step_recompute(dc: DeletionContext) -> list[dict[str, Any]]:
    """Re-aggregate evidence for surviving objects; withdraw (default) or delete if sole basis gone."""
    from agent_memory.application.commands.belief import recompute_belief
    from agent_memory.application.dto import RecomputeBeliefRequest

    failures: list[dict[str, Any]] = []
    recomputed: list[str] = []
    withdrawn: list[str] = []
    deleted_survivors: list[str] = []
    for item in _ensure_items(dc):
        if item["action"] != ITEM_ACTION_RECOMPUTE or item["status"] == ITEM_STATUS_DONE:
            continue
        claim_id = item["target_token"]
        try:
            if _live_evidence_count(dc, claim_id) == 0:
                if dc.survivor_policy == SURVIVOR_DELETE:
                    # Policy=delete: purge surviving Claim and all its versions when sole basis is gone
                    # (§15.4 step 7)
                    for version_id in _claim_version_ids(dc, claim_id):
                        _purge_one(dc, "claim_version", version_id, None)
                    _purge_files(dc, "claim", claim_id)
                    _purge_one(dc, "claim", claim_id, None)
                    _mark_item(dc, item["deletion_item_id"], ITEM_STATUS_DONE)
                    deleted_survivors.append(claim_id)
                    continue
                withdrawn.append(claim_id)
            recompute_belief(
                dc.env,
                RecomputeBeliefRequest(
                    scope_id=str(dc.request.scope_id),
                    actor_id=dc.actor_id,
                    idempotency_key=(
                        f"deletion:{dc.request.deletion_request_id}:recompute:{claim_id}"
                    ),
                    correlation_id=str(dc.request.deletion_request_id),
                    claim_id=claim_id,
                ),
            )
            recomputed.append(claim_id)
            _mark_item(dc, item["deletion_item_id"], ITEM_STATUS_DONE)
        except Exception as exc:  # noqa: BLE001 - single object failure must not block remaining items
            _mark_item(dc, item["deletion_item_id"], ITEM_STATUS_FAILED, error=str(exc))
            failures.append(
                {
                    "phase": "recompute",
                    "claim_id": claim_id,
                    "error": f"{type(exc).__name__}: {exc}",
                }
            )
    dc.report["recomputed_claims"] = sorted(recomputed)
    dc.report["withdrawn_claims"] = sorted(withdrawn)
    dc.report["deleted_survivor_claims"] = sorted(deleted_survivors)
    dc.report["recompute_watermark"] = dc.env.ledger.last_committed_event_seq
    return failures


def _claim_version_ids(dc: DeletionContext, claim_id: str) -> list[str]:
    """Return all version IDs of a Claim (full-chain purge under survivor-delete; §6.15-1)."""
    with dc.env.session_factory() as session:
        rows = session.execute(
            select(ClaimVersion.claim_version_id).where(ClaimVersion.claim_id == as_uuid(claim_id))
        ).scalars()
        return [str(r) for r in rows]


def _live_evidence_count(dc: DeletionContext, claim_id: str) -> int:
    """Count remaining live evidence links for a surviving Claim (excluding tombstoned segments;
    §8.4/§15.4).
    """
    with dc.env.session_factory() as session:
        versions = session.execute(
            select(ClaimVersion.claim_version_id).where(ClaimVersion.claim_id == as_uuid(claim_id))
        ).scalars().all()
        if not versions:
            return 0
        links = session.execute(
            select(EvidenceLink.segment_id).where(
                EvidenceLink.claim_version_id.in_(list(versions))
            )
        ).scalars().all()
        if not links:
            return 0
        # Segments with cleared text count as deleted (consistent with belief.collect_evidence_items).
        deleted = {
            str(r)
            for r in session.execute(
                select(ArtifactSegment.segment_id).where(
                    ArtifactSegment.segment_id.in_(list(links)),
                    ArtifactSegment.content_text.is_(None),
                )
            ).scalars()
        }
        return sum(1 for seg in links if str(seg) not in deleted)


# --------------------------------------------------------------------------- #
# Audit minimization: redact JudgmentSnapshots whose entire basis was purged (§15.4 step 6, §6.8)
# --------------------------------------------------------------------------- #
def _step_redact_judgments(dc: DeletionContext) -> list[dict[str, Any]]:
    """Keep JudgmentSnapshots intact; redact statement only when every basis entry is purged."""
    judgment_ids = [as_uuid(j) for j in dc.resolved.judgment_ids]
    dc.report["judgments_redacted"] = 0
    if not judgment_ids:
        return []
    purged = {
        tid
        for ttype, tid in dc.resolved.all_target_refs()
        if ttype in ("claim_version", "evidence_link", "claim")
    }
    purged |= set(dc.resolved.claim_version_ids)
    purged |= set(dc.resolved.evidence_link_ids)
    purged |= set(dc.resolved.belief_revision_ids)
    redacted = 0
    with dc.env.session_factory() as session:
        for judgment_id in judgment_ids:
            basis_rows = session.execute(
                select(JudgmentBasis).where(JudgmentBasis.judgment_id == judgment_id)
            ).scalars().all()
            basis_targets = {
                str(x)
                for row in basis_rows
                for x in (row.claim_version_id, row.evidence_link_id, row.belief_revision_id)
                if x is not None
            }
            if basis_targets and not basis_targets <= purged:
                continue  # Surviving basis remains: keep judgment untouched
            snap = session.get(JudgmentSnapshot, judgment_id)
            if snap is None:
                continue
            snap.statement_json = {
                "redacted": True,
                "deletion_request_id": str(dc.request.deletion_request_id),
                "reason": "basis_purged",
            }
            redacted += 1
        session.commit()
    dc.report["judgments_redacted"] = redacted
    return []


# --------------------------------------------------------------------------- #
# Step 8: dual-channel verification
# --------------------------------------------------------------------------- #
def verify_residues(
    env: AppEnv,
    *,
    deletion_request_id: str,
    artifact_store: ArtifactStore | None = None,
    staging_store: StagingStore | None = None,
) -> dict[str, Any]:
    """Standalone residue scan (§12.6): run dual-channel checks against manifest without mutating state."""
    rid = str(as_uuid(deletion_request_id))
    with env.session_factory() as session:
        request = session.get(DeletionRequest, as_uuid(rid))
        if request is None:
            raise ResourceNotFoundError(
                "deletion request not found", context={"deletion_request_id": rid}
            )
        resolved_raw = dict(request.selector_json or {}).get("resolved")
        if not isinstance(resolved_raw, dict):
            raise InvariantViolationError(
                "deletion request has no resolved manifest",
                context={"deletion_request_id": rid},
            )
        resolved = ResolvedDeletion.from_manifest(resolved_raw, resolved_at=request.created_at)
        snapshot = RequestSnapshot(
            deletion_request_id=rid,
            scope_id=str(request.scope_id),
            requested_by_actor_id=str(request.requested_by_actor_id),
            authorization_json={},
            selector_json={},
            deletion_policy="",
            status=str(request.status),
            backup_policy_json={},
            created_at=request.created_at,
        )
    dc = DeletionContext(
        env=env,
        request=snapshot,
        resolved=resolved,
        actor_id=snapshot.requested_by_actor_id,
        artifact_store=artifact_store if artifact_store is not None else env.artifact_store,
        staging_store=staging_store,
    )
    return _step_verify(dc)


def _step_verify(dc: DeletionContext) -> dict[str, Any]:
    """Reference-table verification plus sampled fallback scan across text/vector/cache/files (§15.4 step
    8).
    """
    targets = dc.resolved.all_target_refs()
    channel_a = _verify_reference_tables(dc, targets)
    channel_b = _verify_sampled_scan(dc, targets)
    ok = not channel_a["residues"] and not channel_b["residues"]
    return {"channel_reference": channel_a, "channel_sampling": channel_b, "ok": ok}


def _verify_reference_tables(
    dc: DeletionContext, targets: tuple[tuple[str, str], ...]
) -> dict[str, Any]:
    """Channel A: structured reference-table verification (exact joins for zero-residue check)."""
    residues: list[dict[str, Any]] = []
    with dc.env.session_factory() as session:
        for target_type, target_id in targets:
            tid = as_uuid(target_id)
            for name, cond in (
                (
                    "search_documents",
                    (SearchDocument.target_id == tid)
                    | (SearchDocument.target_version_id == tid),
                ),
                (
                    "embeddings",
                    (Embedding.target_id == tid) | (Embedding.target_version_id == tid),
                ),
                ("graph_edges", (GraphEdge.from_id == tid) | (GraphEdge.to_id == tid)),
                ("summaries", (Summary.target_id == tid) | (Summary.target_version_id == tid)),
                ("summaries_source_manifest", _summary_manifest_references(tid)),
                ("package_item_refs", PackageItemRef.target_id == tid),
                # Current belief view (§6.12): no readable rows may remain for deleted
                # claims/versions/revisions
                (
                    "current_beliefs",
                    (CurrentBelief.claim_id == tid)
                    | (CurrentBelief.claim_version_id == tid)
                    | (CurrentBelief.belief_revision_id == tid),
                ),
                # Inherited source_segment pointers (§6.12): derived copies must not reference deleted
                # segments
                ("search_documents_source_segment", SearchDocument.source_segment_id == tid),
                ("embeddings_source_segment", Embedding.source_segment_id == tid),
            ):
                row = session.execute(_select_any(name, cond)).first()
                if row is not None:
                    residues.append(
                        {"channel": "reference", "store": name, "target_id": target_id}
                    )
            residue = _verify_canonical_cleared(session, target_type, target_id)
            if residue:
                residues.append(residue)
        # Separately scan writes after freeze watermark (§15.4 step 1): any new reference is a residue
        residues.extend(_verify_post_freeze_writes(session, dc, targets))
    return {"checked_targets": len(targets), "residues": residues}


def _verify_post_freeze_writes(
    session: Session, dc: DeletionContext, targets: tuple[tuple[str, str], ...]
) -> list[dict[str, Any]]:
    """Re-scan references written after the freeze watermark (Design Spec §15.4 step 1).

    Normal execution freezes scope and cancels content-producing jobs; this fallback checks
    rows with `last_event_seq > frozen_watermark` (for package item refs, which lack an
    event sequence, checks `created_at > resolved_at`).
    """
    watermark = int(dc.resolved.resolved_watermark)
    residues: list[dict[str, Any]] = []
    for _target_type, target_id in targets:
        tid = as_uuid(target_id)
        checks = (
            (
                "search_documents",
                (SearchDocument.target_id == tid)
                | (SearchDocument.target_version_id == tid),
                SearchDocument.last_event_seq,
            ),
            (
                "embeddings",
                (Embedding.target_id == tid) | (Embedding.target_version_id == tid),
                Embedding.last_event_seq,
            ),
            ("graph_edges", (GraphEdge.from_id == tid) | (GraphEdge.to_id == tid),
             GraphEdge.last_event_seq),
            (
                "summaries",
                (Summary.target_id == tid)
                | (Summary.target_version_id == tid)
                | _summary_manifest_references(tid),
                Summary.last_event_seq,
            ),
            (
                "current_beliefs",
                (CurrentBelief.claim_id == tid)
                | (CurrentBelief.claim_version_id == tid)
                | (CurrentBelief.belief_revision_id == tid),
                CurrentBelief.last_event_seq,
            ),
        )
        for name, cond, seq_col in checks:
            row = session.execute(
                select(seq_col).where(cond, seq_col > watermark).limit(1)
            ).first()
            if row is not None:
                residues.append(
                    {
                        "channel": "reference",
                        "store": f"post_freeze:{name}",
                        "target_id": target_id,
                        "last_event_seq": int(row[0]),
                    }
                )
        stale_ref = session.execute(
            select(PackageItemRef.ref_id)
            .where(
                PackageItemRef.target_id == tid,
                PackageItemRef.created_at > dc.resolved.resolved_at,
            )
            .limit(1)
        ).first()
        if stale_ref is not None:
            residues.append(
                {
                    "channel": "reference",
                    "store": "post_freeze:package_item_refs",
                    "target_id": target_id,
                }
            )
    return residues


def _select_any(name: str, cond: Any) -> Any:
    """Build an existence query for a named store using a structured predicate."""
    model = {
        "search_documents": SearchDocument,
        "embeddings": Embedding,
        "graph_edges": GraphEdge,
        "summaries": Summary,
        "summaries_source_manifest": Summary,
        "package_item_refs": PackageItemRef,
        "current_beliefs": CurrentBelief,
        "search_documents_source_segment": SearchDocument,
        "embeddings_source_segment": Embedding,
    }[name]
    return select(model).where(cond).limit(1)


def _verify_canonical_cleared(
    session: Session, target_type: str, target_id: str
) -> dict[str, Any] | None:
    """Verify canonical body fields are overwritten with constant placeholders (no content hashes)."""
    tid = as_uuid(target_id)
    if target_type == "claim_version":
        row = session.get(ClaimVersion, tid)
        if row is not None and (
            (row.content_text or "") != CLEARED_TEXT or row.content_hash != CLEARED_SHA256
        ):
            return {"channel": "reference", "store": "claim_versions", "target_id": target_id}
    elif target_type == "segment":
        row = session.get(ArtifactSegment, tid)
        if row is not None and (
            row.content_text is not None or row.content_sha256 != CLEARED_SHA256
        ):
            return {"channel": "reference", "store": "artifact_segments", "target_id": target_id}
    elif target_type == "observation":
        row = session.get(Observation, tid)
        if row is not None and dict(row.content_json or {}) != CLEARED_JSON:
            return {"channel": "reference", "store": "observations", "target_id": target_id}
    elif target_type == "artifact":
        row = session.get(Artifact, tid)
        if row is not None and (
            row.original_name is not None or row.storage_key != DELETED_STORAGE_KEY
        ):
            return {"channel": "reference", "store": "artifacts", "target_id": target_id}
    elif target_type == "pattern_version":
        row = session.get(PatternVersion, tid)
        if row is not None and dict(row.statement_json or {}) != CLEARED_JSON:
            return {"channel": "reference", "store": "pattern_versions", "target_id": target_id}
    elif target_type == "procedure_version":
        row = session.get(ProcedureVersion, tid)
        if row is not None and dict(row.steps_json or {}) != CLEARED_JSON:
            return {"channel": "reference", "store": "procedure_versions", "target_id": target_id}
    elif target_type == "evidence_link":
        row = session.get(EvidenceLink, tid)
        if row is not None and dict(row.rationale_json or {}) != CLEARED_JSON:
            return {"channel": "reference", "store": "evidence_links", "target_id": target_id}
    elif target_type == "source":
        row = session.get(Source, tid)
        if row is not None and (
            row.canonical_locator is not None or row.locator_fingerprint is not None
        ):
            return {"channel": "reference", "store": "sources", "target_id": target_id}
    elif target_type == "episode":
        row = session.get(Episode, tid)
        if row is not None and dict(row.environment_json or {}) != CLEARED_JSON:
            return {"channel": "reference", "store": "episodes", "target_id": target_id}
    # Verify belief revision rationale has been cleared (Design Spec §6.6)
    if target_type == "claim":
        revision_condition = BeliefRevision.claim_id == tid
    elif target_type == "claim_version":
        revision_condition = BeliefRevision.claim_version_id == tid
    elif target_type == "belief_revision":
        revision_condition = BeliefRevision.belief_revision_id == tid
    else:
        revision_condition = None
    if revision_condition is not None:
        values = session.execute(
            select(BeliefRevision.rationale_json).where(revision_condition)
        ).scalars()
        for value in values:
            if dict(value or {}) != CLEARED_JSON:
                return {
                    "channel": "reference",
                    "store": "belief_revisions",
                    "target_id": target_id,
                }
    return None


def _verify_sampled_scan(
    dc: DeletionContext, targets: tuple[tuple[str, str], ...]
) -> dict[str, Any]:
    """Channel B: sampled fallback scan (files, staging keys, search/vectors, jsonb_path_exists)."""
    residues: list[dict[str, Any]] = []
    sample = targets[:VERIFY_SAMPLE_LIMIT]
    sample_ids = [tid for _, tid in sample]
    id_texts = [str(i) for i in sample_ids]

    # File scan: storage keys in the manifest must no longer exist (unless still referenced)
    store = dc.artifact_store
    if store is not None:
        index = _storage_key_index(dc)
        keys = {index.get(t) for _, t in sample if t in index} | set(dc.resolved.storage_keys)
        for key in sorted(k for k in keys if k):
            # Content-addressed cross-scope sharing (§8.2): physical object retained while live refs exist
            if store.exists(key) and not _storage_key_has_live_refs(dc, key):
                residues.append({"channel": "sampling", "store": "artifact_file", "key": key})

    # Cache scan: any staging key containing a target ID is a residue (key lookup, not body scan)
    staging = dc.staging_store
    if staging is not None and id_texts:
        for key in staging.list_keys():
            if any(f"/{tid}" in key for tid in id_texts):
                residues.append({"channel": "sampling", "store": "staging", "key": key})

    if id_texts:
        with dc.env.session_factory() as session:
            # Sampled search/vector scan (structured ID equality to catch concurrent writes)
            for name, col in (
                ("search_documents", SearchDocument.target_id),
                ("embeddings", Embedding.target_id),
            ):
                found = session.execute(
                    select(cast(col, String)).where(cast(col, String).in_(id_texts)).limit(1)
                ).first()
                if found is not None:
                    residues.append(
                        {"channel": "sampling", "store": name, "target_id": str(found)}
                    )
            # Transitional supplemental check (§15.4): jsonb_path_exists fallback over JSONB payloads,
            # to be removed once structured references have full coverage; never uses LIKE body scans.
            for tid_text in id_texts[:5]:
                path = f'$.** ? (@ == "{tid_text}")'
                row = session.execute(
                    text(
                        "SELECT observation_id FROM core.observations "
                        "WHERE jsonb_path_exists(content_json, CAST(:p AS jsonpath)) "
                        "LIMIT 1"
                    ),
                    {"p": path},
                ).first()
                if row is not None:
                    residues.append(
                        {
                            "channel": "sampling",
                            "store": "observations_jsonb",
                            "target_id": tid_text,
                        }
                    )
                row = session.execute(
                    text(
                        "SELECT context_package_id FROM projection.context_packages "
                        "WHERE jsonb_path_exists(package_json, CAST(:p AS jsonpath)) "
                        "LIMIT 1"
                    ),
                    {"p": path},
                ).first()
                if row is not None:
                    residues.append(
                        {
                            "channel": "sampling",
                            "store": "context_packages_jsonb",
                            "target_id": tid_text,
                        }
                    )
                row = session.execute(
                    text(
                        "SELECT summary_id FROM projection.summaries "
                        "WHERE jsonb_path_exists(source_manifest_json, CAST(:p AS jsonpath)) "
                        "LIMIT 1"
                    ),
                    {"p": path},
                ).first()
                if row is not None:
                    residues.append(
                        {
                            "channel": "sampling",
                            "store": "summaries_source_manifest",
                            "target_id": tid_text,
                        }
                    )
            # Surviving derived-text paraphrase check: search docs/summaries must not retain deleted IDs,
            # and search docs must not still reference deleted source segments (fallback check).
            id_set = set(id_texts)
            doc_rows = session.execute(
                select(
                    SearchDocument.search_document_id,
                    SearchDocument.content_text,
                    SearchDocument.source_segment_id,
                ).limit(VERIFY_SAMPLE_LIMIT * 8)
            ).all()
            for doc_id, content, source_segment_id in doc_rows:
                if source_segment_id is not None and str(source_segment_id) in id_set:
                    residues.append(
                        {
                            "channel": "sampling",
                            "store": "search_documents_source_segment",
                            "target_id": str(source_segment_id),
                        }
                    )
                elif content and any(t in content for t in id_texts):
                    residues.append(
                        {
                            "channel": "sampling",
                            "store": "search_documents_text",
                            "target_id": str(doc_id),
                        }
                    )
            summary_rows = session.execute(
                select(Summary.summary_id, Summary.summary_text).limit(VERIFY_SAMPLE_LIMIT * 8)
            ).all()
            for summary_id, summary_text in summary_rows:
                if summary_text and any(t in summary_text for t in id_texts):
                    residues.append(
                        {
                            "channel": "sampling",
                            "store": "summaries_text",
                            "target_id": str(summary_id),
                        }
                    )
    return {"sampled_targets": len(sample), "residues": residues}


# --------------------------------------------------------------------------- #
# Steps 9/10: completion report + continuous protection
# --------------------------------------------------------------------------- #
def _step_report(
    dc: DeletionContext, *, failures: list[dict[str, Any]], verify: dict[str, Any]
) -> dict[str, Any]:
    """Build completion report (§15.4 step 9): mark completed only after all required items succeed."""
    items = _ensure_items(dc)
    dek_proof = _destroy_dek_if_requested(dc)
    all_ok = not failures and bool(verify.get("ok"))
    # Close verification items (mandatory): completion requires zero residues on both channels (§15.4
    # steps 8–9)
    for item in items:
        if item["action"] != ITEM_ACTION_VERIFY:
            continue
        _mark_item(
            dc,
            item["deletion_item_id"],
            ITEM_STATUS_DONE if all_ok else ITEM_STATUS_FAILED,
            error=None if all_ok else "verification reported residues or failures",
        )
        item["status"] = ITEM_STATUS_DONE if all_ok else ITEM_STATUS_FAILED
    item_summary: dict[str, int] = {}
    pending = 0
    for item in items:
        key = f"{item['action']}:{item['status']}"
        item_summary[key] = item_summary.get(key, 0) + 1
        if item["status"] == ITEM_STATUS_PENDING:
            pending += 1

    report: dict[str, Any] = {
        **dc.report,
        "deletion_request_id": str(dc.request.deletion_request_id),
        "deletion_type": dc.resolved.deletion_type,
        "item_summary": item_summary,
        "failures": failures,
        "verification": verify,
        "backup_limits": _backup_limits(dc, dek_proof),
        "tombstone_protection": (
            "Projection rebuilds and old backup restores apply core.tombstones to prevent "
            "resurrection (Design Spec §15.4 step 10; wired via "
            "projection.base.load_deletion_state and backup.restore)"
        ),
    }
    report["completed"] = all_ok and pending == 0
    with dc.env.session_factory() as session:
        row = session.get(DeletionRequest, as_uuid(str(dc.request.deletion_request_id)))
        if row is not None:
            row.report_json = report
            row.status = REQUEST_STATUS_COMPLETED if report["completed"] else REQUEST_STATUS_FAILED
            row.completed_at = dc.env.clock.now() if report["completed"] else None
        session.commit()
    return report


def _destroy_dek_if_requested(dc: DeletionContext) -> dict[str, Any] | None:
    """Crypto-shredding (Design Spec §15.6): destroy DEK and record proof for scope/crypto_shred deletes."""
    policy = dict(dc.request.backup_policy_json or {})
    wants = (
        dc.resolved.deletion_type == DeletionType.SCOPE.value or bool(policy.get("crypto_shred"))
    )
    if not wants or dc.key_provider is None:
        return None
    # Non-scope delete: refuse destroying a shared DEK if other encrypted Artifacts remain in scope
    # (§8.2, §15.6)
    if dc.resolved.deletion_type != DeletionType.SCOPE.value:
        purge_ids = sorted(_artifact_purge_ids(dc), key=str)
        with dc.env.session_factory() as session:
            stmt = select(Artifact.artifact_id).where(
                Artifact.scope_id == as_uuid(dc.request.scope_id),
                Artifact.encryption_json.is_not(None),
                Artifact.storage_key != DELETED_STORAGE_KEY,
            )
            if purge_ids:
                stmt = stmt.where(Artifact.artifact_id.not_in(purge_ids))
            remaining = session.execute(stmt.limit(1)).first()
        if remaining is not None:
            return {
                "scope_id": str(dc.request.scope_id),
                "dek_destroyed": False,
                "proof_id": None,
                "reason": "other encrypted content remains in scope; refusing to destroy shared DEK",
            }
    try:
        proof_id = dc.key_provider.destroy_dek(str(dc.request.scope_id))
        return {
            "proof_id": proof_id,
            "scope_id": str(dc.request.scope_id),
            "dek_destroyed": True,
        }
    except ResourceNotFoundError:
        # No active DEK (never encrypted or already destroyed): report honestly rather than claiming success
        return {
            "scope_id": str(dc.request.scope_id),
            "dek_destroyed": False,
            "proof_id": None,
            "reason": "no_active_dek (envelope encryption not enabled)",
        }


def _scope_encryption_state(dc: DeletionContext) -> dict[str, Any]:
    """Inspect Artifact encryption distribution within a scope for truthful §15.6 reporting.

    Collected before canonical payloads are cleared: `encrypted_artifacts` counts rows with
    `encryption_json`, `plaintext_artifacts` counts unencrypted rows; backups may be reported
    unreadable only when `all_encrypted` holds.
    """
    with dc.env.session_factory() as session:
        values = session.execute(
            select(Artifact.encryption_json).where(
                Artifact.scope_id == as_uuid(dc.request.scope_id),
                Artifact.storage_key != DELETED_STORAGE_KEY,
            )
        ).scalars().all()
    encrypted = sum(1 for value in values if value is not None)
    plaintext = sum(1 for value in values if value is None)
    return {
        "encrypted_artifacts": encrypted,
        "plaintext_artifacts": plaintext,
        "content_encrypted": encrypted > 0,
        "all_encrypted": encrypted > 0 and plaintext == 0,
    }


def _backup_limits(dc: DeletionContext, dek_proof: dict[str, Any] | None) -> dict[str, Any]:
    """Report backup limits honestly (Design Spec §15.6: online zero residue vs. unreadable backups).

    Never overstate guarantees: backups may be declared unreadable only when content was
    actually envelope-encrypted AND the DEK has been destroyed; otherwise explicitly state
    that backups retain a plaintext copy until retention expiry.
    """
    policy = dict(dc.request.backup_policy_json or {})
    state = dict(dc.report.get("encryption_state") or {})
    all_encrypted = bool(state.get("all_encrypted"))
    partial = int(state.get("encrypted_artifacts", 0)) > 0 and int(
        state.get("plaintext_artifacts", 0)
    ) > 0
    dek_destroyed = bool(dek_proof and dek_proof.get("dek_destroyed"))
    if dek_destroyed and all_encrypted:
        return {
            "online_zero_residue": True,
            "backups_unreadable": True,
            "content_encrypted": True,
            "dek_destroy_proof": dek_proof,
            "note": (
                "DEK destroyed: backups remain physically present during the retention window "
                "but encrypted content is unreadable (Design Spec §15.6)"
            ),
        }
    if dek_destroyed and partial:
        note = (
            "Scope content is partially encrypted: DEK destruction renders encrypted copies "
            "unreadable, but a plaintext copy remains in backups and will be purged per "
            f"retention policy (backup_retention_days={policy.get('backup_retention_days', 'config')})"
        )
    elif dek_destroyed:
        note = (
            "DEK destroyed, but envelope encryption was not enabled for this scope: backups "
            "retain a plaintext copy and will be purged per retention policy "
            f"(backup_retention_days={policy.get('backup_retention_days', 'config')})"
        )
    else:
        note = (
            "DEK not destroyed or envelope encryption not enabled: backups retain a plaintext "
            "copy and will be purged per retention policy "
            f"(backup_retention_days={policy.get('backup_retention_days', 'config')})"
        )
    return {
        "online_zero_residue": True,
        "backups_unreadable": False,
        "content_encrypted": all_encrypted,
        "dek_destroy_proof": dek_proof,
        "note": note,
    }


# --------------------------------------------------------------------------- #
# DeletionItem idempotent progress (Design Spec §15.4: crash resumption)
# --------------------------------------------------------------------------- #
def _ensure_items(dc: DeletionContext) -> list[dict[str, Any]]:
    """Materialize DeletionItem rows from the manifest (idempotent; recreates missing on resume)."""
    return ensure_items(
        dc.env,
        deletion_request_id=str(dc.request.deletion_request_id),
        resolved=dc.resolved,
        storage_index=_storage_key_index(dc),
    )


def ensure_items(
    env: AppEnv,
    *,
    deletion_request_id: str,
    resolved: ResolvedDeletion,
    storage_index: dict[str, str] | None = None,
    session: Session | None = None,
) -> list[dict[str, Any]]:
    """Persist the deterministic manifest as DeletionItem rows (shared by registration and resume; §15.4).

    When `session` is provided, inserts inside the caller's transaction (atomic with the request
    row); otherwise opens its own short transaction for resumption backfills.
    """
    storage_index = storage_index or {}
    wanted: list[tuple[str, str, str, str | None]] = []
    for target_type, target_id in resolved.all_target_refs():
        wanted.append((ITEM_ACTION_PURGE, target_type, target_id, storage_index.get(target_id)))
    for claim_id in resolved.recompute_claim_ids:
        wanted.append((ITEM_ACTION_RECOMPUTE, "claim", claim_id, None))
    wanted.append((ITEM_ACTION_VERIFY, "verify", deletion_request_id, None))

    if session is not None:
        return _ensure_items_in_session(env, session, deletion_request_id, wanted)
    with env.session_factory() as own:
        result = _ensure_items_in_session(env, own, deletion_request_id, wanted)
        own.commit()
    return result


def _ensure_items_in_session(
    env: AppEnv,
    session: Session,
    deletion_request_id: str,
    wanted: list[tuple[str, str, str, str | None]],
) -> list[dict[str, Any]]:
    existing: dict[tuple[str, str], dict[str, Any]] = {}
    rows = session.execute(
        select(DeletionItem).where(
            DeletionItem.deletion_request_id == as_uuid(deletion_request_id)
        )
    ).scalars().all()
    for row in rows:
        existing[(row.action, row.target_token)] = {
            "deletion_item_id": str(row.deletion_item_id),
            "action": row.action,
            "target_type": row.target_type,
            "target_token": row.target_token,
            "status": row.status,
        }
    for action, target_type, target_id, storage_location in wanted:
        if (action, target_id) in existing:
            continue
        item_id = uuid.UUID(env.idgen.new_id())
        session.add(
            DeletionItem(
                deletion_item_id=item_id,
                deletion_request_id=as_uuid(deletion_request_id),
                target_type=target_type,
                target_token=target_id,
                storage_location=storage_location,
                action=action,
                status=ITEM_STATUS_PENDING,
                error_json=None,
                processed_at=None,
            )
        )
        existing[(action, target_id)] = {
            "deletion_item_id": str(item_id),
            "action": action,
            "target_type": target_type,
            "target_token": target_id,
            "status": ITEM_STATUS_PENDING,
        }
    return sorted(existing.values(), key=lambda d: (d["action"], d["target_token"]))


def _mark_item(
    dc: DeletionContext, item_id: str, status: str, *, error: str | None = None
) -> None:
    with dc.env.session_factory() as session:
        _mark_item_in_session(session, item_id, status, error=error)
        session.commit()


def _mark_item_in_session(
    session: Session, item_id: str, status: str, *, error: str | None = None
) -> None:
    row = session.get(DeletionItem, as_uuid(item_id))
    if row is None:
        return
    row.status = status
    row.processed_at = datetime.now(UTC)
    if error is not None:
        row.error_json = {"error": error[:2000]}


def _set_status(dc: DeletionContext, status: str) -> None:
    with dc.env.session_factory() as session:
        row = session.get(DeletionRequest, as_uuid(str(dc.request.deletion_request_id)))
        if row is not None:
            row.status = status
        session.commit()


def _survivor_policy(request: RequestSnapshot) -> str:
    policy = dict(request.backup_policy_json or {})
    value = str(policy.get("survivor_policy", SURVIVOR_WITHDRAW))
    return SURVIVOR_DELETE if value == SURVIVOR_DELETE else SURVIVOR_WITHDRAW


__all__ = [
    "CLEARED_SHA256",
    "CLEARED_TEXT",
    "ITEM_ACTION_PURGE",
    "ITEM_ACTION_RECOMPUTE",
    "ITEM_ACTION_VERIFY",
    "ITEM_STATUS_DONE",
    "ITEM_STATUS_FAILED",
    "ITEM_STATUS_PENDING",
    "REQUEST_STATUS_APPROVED",
    "REQUEST_STATUS_COMPLETED",
    "REQUEST_STATUS_FAILED",
    "REQUEST_STATUS_RUNNING",
    "SURVIVOR_DELETE",
    "SURVIVOR_WITHDRAW",
    "DeletionContext",
    "RequestSnapshot",
    "ensure_items",
    "execute_deletion",
    "verify_residues",
]
