"""Port definitions (Design Spec §4.4).

Ports define semantics in `application`/`domain`, while `infrastructure`/`projection`/`retrieval`/
`evolution`/`workers` provide adapter implementations. `domain` never depends on outer layers;
this module contains only abstract protocols and transfer value objects without importing
SQLAlchemy, HTTP libraries, or model SDKs.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Iterator, Protocol, Sequence, runtime_checkable

from agent_memory.domain.algorithm_identity import (
    LexicalAlgorithmIdentity,
    VectorAlgorithmIdentity,
)
from agent_memory.domain.enums import JobStatus, JobType


# --------------------------------------------------------------------------- #
# Clock and identifiers
# --------------------------------------------------------------------------- #
@runtime_checkable
class Clock(Protocol):
    """UTC clock; tests inject a deterministic Clock rather than monkeypatching system time (Design Spec
    §3.7).
    """

    def now(self) -> datetime:
        """Return the current tz-aware UTC timestamp."""
        ...


@runtime_checkable
class IdGenerator(Protocol):
    """UUIDv7 and random tokens (Design Spec §5.1). Time ordering is for index locality only, never
    business time.
    """

    def new_id(self) -> str:
        """Generate a UUIDv7 string."""
        ...

    def new_token(self, nbytes: int = 32) -> str:
        """Generate a random URL-safe base64 token."""
        ...


# --------------------------------------------------------------------------- #
# Unit of work and ledger
# --------------------------------------------------------------------------- #
@runtime_checkable
class UnitOfWork(Protocol):
    """Short transaction exposing canonical repositories (Design Spec §4.4, §7.1).

    Implementations must ensure no LLM, embedding, network, or external tool calls occur inside
    the transaction (INV-016 guardrail).
    """

    def __enter__(self) -> UnitOfWork: ...

    def __exit__(self, *exc: object) -> None: ...

    @property
    def in_transaction(self) -> bool: ...

    def commit(self) -> None: ...

    def rollback(self) -> None: ...

    @property
    def session(self) -> Any:
        """Underlying SQLAlchemy Session (for adapter internals; business code accesses repositories)."""
        ...


@dataclass(frozen=True, slots=True)
class CommandResult:
    """Unified return payload for synchronous canonical commands (Design Spec §5.6)."""

    command_id: str
    resource_ids: dict[str, str]
    event_seq: int
    idempotency_key: str
    status: str = "committed"
    projection_wait_token: str = ""


@runtime_checkable
class LedgerWriter(Protocol):
    """Canonical command committer: allocates events, commits commands, and advances watermarks (Design
    Spec §4.4).

    Single-writer exclusivity is enforced cross-process via PostgreSQL advisory lock (ADR-004);
    processes that fail to acquire the lock run read-only.
    """

    @property
    def is_writer(self) -> bool: ...

    @property
    def last_committed_event_seq(self) -> int: ...

    def ensure_lock_alive(self) -> None:
        """Verify the lock connection is alive before every canonical commit; reject writes immediately
        if lost.
        """
        ...

    def next_event_seq(self) -> int:
        """Allocate the next event sequence number (gaps allowed; serially allocated by the single writer)."""
        ...

    def update_checkpoint(self, last_committed_event_seq: int) -> None: ...


# --------------------------------------------------------------------------- #
# Storage
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class StoredObject:
    storage_key: str
    sha256: str
    size_bytes: int


@runtime_checkable
class ArtifactStore(Protocol):
    """Content-addressed raw artifact store (ADR-006).

    Standard flow (Design Spec §3.4): same-volume temp file -> streaming write with SHA-256 ->
    fsync -> atomic `os.replace` -> reader verifies digest before registering.
    Storage keys are never arbitrary server paths and must not be accepted from API clients.
    """

    def put_stream(self, data: Iterator[bytes], *, expected_sha256: str | None = None) -> StoredObject:
        ...

    def put_bytes(self, data: bytes) -> StoredObject: ...

    def open_verified(self, storage_key: str) -> bytes:
        """Read and verify content digest; context management ensures handles close promptly (Windows
        file-handle constraint).
        """
        ...

    def exists(self, storage_key: str) -> bool: ...

    def delete(self, storage_key: str) -> None:
        """Delete physical object (caller decides when reference count hits zero). Busy handles must be
        retried and reported.
        """
        ...


@dataclass(frozen=True, slots=True)
class StagingEntry:
    """Recoverable intermediate model/projection artifact tagged with watermark, input hash, and
    algorithm identity.
    """

    key: str
    payload: bytes
    watermark: int
    input_hash: str
    algorithm_identity: str


@runtime_checkable
class StagingStore(Protocol):
    def put(self, entry: StagingEntry) -> None: ...

    def get(self, key: str) -> StagingEntry | None: ...

    def delete(self, key: str) -> None: ...

    def list_keys(self, *, prefix: str = "") -> Sequence[str]: ...


# --------------------------------------------------------------------------- #
# Models and embeddings
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class ModelResult:
    """Structured LLM output plus lineage metadata (Design Spec §5.5)."""

    data: dict[str, Any]
    model_identity: str
    prompt_version: str
    input_hash: str
    output_schema_version: str
    generated_at: datetime
    raw_response_ref: str | None
    parse_ok: bool
    usage: dict[str, int] = field(default_factory=dict)


@runtime_checkable
class ModelGateway(Protocol):
    """Structured extraction, evaluation, and summarization with timeout and usage tracking.

    Model calls must never occur inside a database transaction (Design Spec §2.3). Production mode
    refuses to start without credentials; explicit dev mode uses `DeterministicModelGateway` and
    tags outputs with `model_identity="deterministic_stub"` (INV-017).
    """

    @property
    def model_identity(self) -> str: ...

    def extract_structured(
        self,
        *,
        task: str,
        input_text: str,
        schema_version: str,
        prompt_version: str,
        candidates: dict[str, Sequence[str]] | None = None,
    ) -> ModelResult: ...

    def summarize(
        self,
        *,
        input_text: str,
        prompt_version: str,
        max_tokens: int,
    ) -> ModelResult: ...


@dataclass(frozen=True, slots=True)
class EmbeddingResult:
    vector: tuple[float, ...]
    embedding_model: str
    model_revision: str
    dimensions: int
    normalization_version: str

    def algorithm_identity(self) -> VectorAlgorithmIdentity:
        return VectorAlgorithmIdentity(
            embedding_model=self.embedding_model,
            model_revision=self.model_revision,
            dimensions=self.dimensions,
            normalization_version=self.normalization_version,
        )


@runtime_checkable
class EmbeddingGateway(Protocol):
    """Embedding vectors, model identity, dimensions, and normalization info (Design Spec §4.4).

    The default adapter uses real embeddings (local ONNX or API); `local_hash` is dev-mode only
    and stamps outputs with stub lineage. Startup smoke test must verify semantically similar texts
    with disjoint surface tokens are recalled, else mark unavailable (INV-023).
    """

    @property
    def is_stub(self) -> bool: ...

    def embed(self, texts: Sequence[str]) -> Sequence[EmbeddingResult]: ...

    def identity(self) -> VectorAlgorithmIdentity: ...


@runtime_checkable
class LexicalEngine(Protocol):
    """Lexical retrieval backend (default: jieba + `to_tsvector('simple')` + GIN + `ts_rank_cd`).

    Algorithm identity is computed dynamically from the active backend config (Design Spec §10.5).
    """

    def tokenizer_version(self) -> str: ...

    def normalize(self, text: str) -> str: ...

    def tokenize(self, text: str) -> Sequence[str]: ...

    def algorithm_identity(self) -> LexicalAlgorithmIdentity: ...


# --------------------------------------------------------------------------- #
# Encryption keys
# --------------------------------------------------------------------------- #
@runtime_checkable
class KeyProvider(Protocol):
    """DEK/KEK provisioning, rotation, and destruction receipts (Design Spec §15.6).

    Deletion = destroy DEK + purge online copies + Tombstone (crypto-shredding).
    """

    def get_or_create_dek(self, scope_id: str) -> bytes: ...

    def wrap_dek(self, scope_id: str, dek: bytes) -> bytes: ...

    def unwrap_dek(self, scope_id: str, wrapped: bytes) -> bytes: ...

    def destroy_dek(self, scope_id: str) -> str:
        """Destroy the DEK and return a destruction receipt identifier."""
        ...

    def dek_destroyed(self, scope_id: str) -> bool: ...


# --------------------------------------------------------------------------- #
# Job queue
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class JobSpec:
    job_type: JobType
    job_version: int
    payload: dict[str, Any]
    scope_id: str | None = None
    priority: int = 100
    dedupe_key: str | None = None
    available_at: datetime | None = None
    max_attempts: int = 5
    correlation_id: str | None = None
    created_event_seq: int | None = None


@dataclass(frozen=True, slots=True)
class JobRecord:
    job_id: str
    job_type: JobType
    job_version: int
    payload: dict[str, Any]
    status: JobStatus
    scope_id: str | None
    priority: int
    fence_token: int
    attempt_count: int
    max_attempts: int
    lease_owner: str | None
    lease_expires_at: datetime | None
    correlation_id: str | None


@dataclass(frozen=True, slots=True)
class LeaseHandle:
    job_id: str
    attempt_id: str
    fence_token: int
    worker_id: str


@runtime_checkable
class JobQueue(Protocol):
    """Durable job queue backed by database job tables as the source of truth (ADR-005).

    Worker claim protocol (Design Spec §12.2): `FOR UPDATE SKIP LOCKED`; increment `attempt_count`
    and `fence_token`; completions must match both `attempt_id` and `fence_token` (§12.3).
    """

    def enqueue(self, spec: JobSpec) -> str: ...

    def claim(
        self,
        *,
        worker_id: str,
        job_types: Sequence[JobType],
        lease_seconds: int,
        limit: int = 1,
    ) -> Sequence[LeaseHandle]: ...

    def heartbeat(self, handle: LeaseHandle, *, extend_seconds: int) -> bool:
        """Heartbeat must match `job_id + worker_id + fence_token`; stop committing results on failure."""
        ...

    def complete(self, handle: LeaseHandle, *, result: dict[str, Any] | None = None) -> bool:
        """Write results only when fencing passes; expired workers update 0 rows (`STALE_LEASE`)."""
        ...

    def fail(
        self,
        handle: LeaseHandle,
        *,
        error_code: str,
        error_detail: dict[str, Any],
        retryable: bool,
        backoff_seconds: int | None = None,
    ) -> bool: ...

    def get(self, job_id: str) -> JobRecord | None: ...


# --------------------------------------------------------------------------- #
# Shadows and policies
# --------------------------------------------------------------------------- #
@runtime_checkable
class ShadowManager(Protocol):
    """Create isolated shadow environments, import manifests, replay, and destroy (Design Spec §14).

    Three isolation modes: `s1_instance` / `s2_database` / `s3_schema`. Historical as-of shadows
    must always be built via event replay; cloning the latest DB and masking future rows via query
    filters is forbidden.
    """

    def create_shadow(self, mode: str, manifest: dict[str, Any]) -> str: ...

    def destroy_shadow(self, shadow_id: str) -> dict[str, Any]:
        """Destroy a shadow; never report destroyed if cleanup fails. Returns an execution report."""
        ...

    def list_shadows(self) -> Sequence[dict[str, Any]]: ...


@runtime_checkable
class PolicyEngine(Protocol):
    """Deterministic policy checks for scopes, risk, pinned content, and approvals (Design Spec §4.4)."""

    def check_scope_permission(
        self, *, scope_id: str, actor_id: str, action: str
    ) -> bool: ...

    def is_pinned(self, *, target_type: str, target_id: str) -> bool: ...

    def risk_approval_required(self, risk_level: str) -> bool: ...


# --------------------------------------------------------------------------- #
# Lexical/vector recall channel port (implemented by retrieval, fed by projection)
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class RecallCandidate:
    target_type: str
    target_id: str
    target_version_id: str | None
    channel: str  # "lexical" | "vector" | "canonical"
    score: float
    rank: int
    scope_id: str
    algorithm_identity: str


@runtime_checkable
class RecallChannel(Protocol):
    """Single-channel candidate recall (Design Spec §10.2 stage 3). Push scope, availability, and time
    filters into the index query where possible.
    """

    name: str

    def recall(
        self,
        *,
        query: str,
        scope_id: str,
        limit: int,
        knowledge_seq: int | None,
        world_as_of: datetime | None,
    ) -> Sequence[RecallCandidate]: ...


__all__ = [
    "Clock",
    "IdGenerator",
    "UnitOfWork",
    "LedgerWriter",
    "CommandResult",
    "StoredObject",
    "ArtifactStore",
    "StagingEntry",
    "StagingStore",
    "ModelResult",
    "ModelGateway",
    "EmbeddingResult",
    "EmbeddingGateway",
    "LexicalEngine",
    "KeyProvider",
    "JobSpec",
    "JobRecord",
    "LeaseHandle",
    "JobQueue",
    "ShadowManager",
    "PolicyEngine",
    "RecallCandidate",
    "RecallChannel",
]
