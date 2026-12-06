"""High-level Python facade for AgentMemory (developers & local MCP integration).

Condenses the canonical command/query surface into six ergonomic primitives while
preserving every protocol invariant (idempotency keys, explicit trust zones,
provenance anchoring, and data-vs-instruction boundaries):

- `remember()` : Capture source text with provenance & trust zone, optionally creating a Claim.
- `recall()`   : Retrieve a governed `ContextPackage` (belief state, provenance, conflicts, unknowns).
- `correct()`  : Append a corrective `ClaimVersion` and recompute deterministic belief state.
- `pin()`      : Pin critical claims against automated weakening.
- `forget()`   : Submit an authorized deletion request (Tombstone propagation / optional crypto-shred).
- `audit()`    : Inspect full version chain, provenance, and current 3D belief state of a claim.

Supports two execution modes:
1. HTTP mode (recommended for local MCP & apps): `AgentMemoryClient.from_http("http://127.0.0.1:8760")`
2. In-process service mode (embedded apps & unit tests): `AgentMemoryClient.from_services(...)`
"""

from __future__ import annotations

import base64
import hashlib
import ipaddress
import urllib.parse
import uuid
from datetime import datetime
from typing import Any

import httpx

from agent_memory.application.dto import (
    AppendClaimVersionRequest,
    AsyncCommandOutcome,
    CaptureArtifactRequest,
    CommandOutcome,
    ContextPackage,
    CreateClaimRequest,
    CreateScopeRequest,
    DeletionCommandServiceProto,
    DeletionSelector,
    MemoryCommandServiceProto,
    MemoryQueryServiceProto,
    PinTargetRequest,
    RecallBudget,
    RecallRequest,
    RecomputeBeliefRequest,
    RegisterActorRequest,
    RegisterSourceRequest,
    RequestDeletionRequest,
    RetrievalQueryServiceProto,
)
from agent_memory.domain.enums import ClaimType, ConsistencyMode, TrustZone
from agent_memory.domain.errors import CapabilityUnavailableError, DomainError, ValidationError

#: Namespace UUID used to derive deterministic default Scope/Actor UUIDs per workspace.
_NAMESPACE = uuid.UUID("7f3b5c4e-9d1a-4b82-8e2f-0c1d2e3f4a5b")

#: System bootstrap actor UUID seeded idempotently by `agent-memory db init`.
BOOTSTRAP_ACTOR_ID = "00000000-0000-7000-8000-000000000002"


def _deterministic_uuid(kind: str, key: str) -> str:
    return str(uuid.uuid5(_NAMESPACE, f"agent-memory:{kind}:{key}"))


def _detect_language(text: str) -> str:
    for ch in text:
        if "\u4e00" <= ch <= "\u9fff":
            return "zh"
    return "en"


def _make_idempotency_key(prefix: str, *parts: str) -> str:
    digest = hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:24]
    return f"{prefix}:{digest}"


def _is_loopback_url(base_url: str) -> bool:
    """Return True when base_url targets a loopback host so system proxies are bypassed."""
    host = (urllib.parse.urlparse(base_url).hostname or "").strip().lower()
    if host in {"localhost", "127.0.0.1", "::1"}:
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class _HttpBackend:
    """Lightweight httpx transport adapter targeting the loopback `agent-memory serve` API."""

    def __init__(
        self,
        base_url: str,
        *,
        timeout: float = 30.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._client = httpx.Client(
            base_url=base_url.rstrip("/"),
            timeout=httpx.Timeout(timeout),
            transport=transport,
            trust_env=not _is_loopback_url(base_url),
        )

    def close(self) -> None:
        self._client.close()

    def _post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            resp = self._client.post(path, json=payload)
        except httpx.HTTPError as exc:
            raise CapabilityUnavailableError(
                f"Unable to reach Mevra server ({self._client.base_url}): {exc}. "
                "Start the local server with `mevra serve` or "
                "`docker compose -f deploy/compose.yaml --profile full up -d`."
            ) from exc
        if resp.status_code >= 400:
            detail = self._extract_error(resp)
            raise ValidationError(
                f"AgentMemory API request failed (HTTP {resp.status_code}): {detail}",
                context={"path": path, "status": resp.status_code},
            )
        return dict(resp.json())

    def _get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        try:
            resp = self._client.get(path, params=params)
        except httpx.HTTPError as exc:
            raise CapabilityUnavailableError(
                f"Unable to reach AgentMemory server ({self._client.base_url}): {exc}"
            ) from exc
        if resp.status_code >= 400:
            detail = self._extract_error(resp)
            raise ValidationError(
                f"AgentMemory API query failed (HTTP {resp.status_code}): {detail}",
                context={"path": path, "status": resp.status_code},
            )
        return resp.json()

    @staticmethod
    def _extract_error(resp: httpx.Response) -> str:
        try:
            body = resp.json()
            if isinstance(body, dict):
                return str(body.get("detail") or body.get("title") or body)
        except Exception:
            pass
        return resp.text[:300]

    def create_scope(self, req: CreateScopeRequest) -> CommandOutcome:
        return CommandOutcome.model_validate(self._post("/capture/scopes", req.model_dump(mode="json")))

    def register_actor(self, req: RegisterActorRequest) -> CommandOutcome:
        return CommandOutcome.model_validate(self._post("/capture/actors", req.model_dump(mode="json")))

    def register_source(self, req: RegisterSourceRequest) -> CommandOutcome:
        return CommandOutcome.model_validate(self._post("/capture/sources", req.model_dump(mode="json")))

    def capture_artifact(self, req: CaptureArtifactRequest) -> CommandOutcome:
        return CommandOutcome.model_validate(
            self._post("/capture/artifacts", req.model_dump(mode="json"))
        )

    def create_claim(self, req: CreateClaimRequest) -> CommandOutcome:
        return CommandOutcome.model_validate(self._post("/memory/claims", req.model_dump(mode="json")))

    def append_claim_version(self, req: AppendClaimVersionRequest) -> CommandOutcome:
        return CommandOutcome.model_validate(
            self._post("/memory/claim-versions", req.model_dump(mode="json"))
        )

    def recompute_belief(self, req: RecomputeBeliefRequest) -> CommandOutcome:
        return CommandOutcome.model_validate(
            self._post("/memory/beliefs/recompute", req.model_dump(mode="json"))
        )

    def pin_target(self, req: PinTargetRequest) -> CommandOutcome:
        return CommandOutcome.model_validate(self._post("/memory/pins", req.model_dump(mode="json")))

    def get_claim(self, claim_id: str) -> dict[str, Any]:
        return dict(self._get(f"/memory/claims/{claim_id}"))

    def get_current_belief(self, claim_id: str) -> dict[str, Any]:
        return dict(self._get(f"/memory/beliefs/{claim_id}"))

    def list_claims(self, scope_id: str, *, subject_key: str | None = None) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"scope_id": scope_id}
        if subject_key is not None:
            params["subject_key"] = subject_key
        return list(self._get("/memory/claims", params=params))

    def recall(self, req: RecallRequest) -> ContextPackage:
        return ContextPackage.model_validate(self._post("/recall", req.model_dump(mode="json")))

    def request_deletion(self, req: RequestDeletionRequest) -> AsyncCommandOutcome:
        return AsyncCommandOutcome.model_validate(
            self._post("/deletion/requests", req.model_dump(mode="json"))
        )


class AgentMemoryClient:
    """Ergonomic facade over AgentMemory's canonical governed memory services."""

    def __init__(
        self,
        *,
        workspace: str = "default",
        actor_name: str = "local-user",
        scope_id: str | None = None,
        actor_id: str | None = None,
        bootstrap_actor_id: str = BOOTSTRAP_ACTOR_ID,
        http_backend: _HttpBackend | None = None,
        memory_command: MemoryCommandServiceProto | None = None,
        memory_query: MemoryQueryServiceProto | None = None,
        retrieval: RetrievalQueryServiceProto | None = None,
        deletion: DeletionCommandServiceProto | None = None,
    ) -> None:
        self._workspace = workspace.strip() or "default"
        self._actor_name = actor_name.strip() or "local-user"
        self._scope_id = scope_id or _deterministic_uuid("scope", self._workspace)
        self._actor_id = actor_id or _deterministic_uuid("actor", f"{self._workspace}:{self._actor_name}")
        self._bootstrap_actor_id = bootstrap_actor_id
        self._http = http_backend
        self._memory_command = memory_command
        self._memory_query = memory_query
        self._retrieval = retrieval
        self._deletion = deletion
        self._bootstrapped = False
        self._source_cache: dict[tuple[str, str, str], str] = {}
        self._last_event_seq: int | None = None

    @classmethod
    def from_http(
        cls,
        base_url: str = "http://127.0.0.1:8760",
        *,
        workspace: str = "default",
        actor_name: str = "local-user",
        scope_id: str | None = None,
        actor_id: str | None = None,
        timeout: float = 30.0,
        transport: httpx.BaseTransport | None = None,
    ) -> AgentMemoryClient:
        """Connect to a local loopback `agent-memory serve` HTTP instance."""
        backend = _HttpBackend(base_url, timeout=timeout, transport=transport)
        return cls(
            workspace=workspace,
            actor_name=actor_name,
            scope_id=scope_id,
            actor_id=actor_id,
            http_backend=backend,
        )

    @classmethod
    def from_services(
        cls,
        *,
        memory_command: MemoryCommandServiceProto,
        memory_query: MemoryQueryServiceProto | None = None,
        retrieval: RetrievalQueryServiceProto | None = None,
        deletion: DeletionCommandServiceProto | None = None,
        workspace: str = "default",
        actor_name: str = "local-user",
        scope_id: str | None = None,
        actor_id: str | None = None,
    ) -> AgentMemoryClient:
        """Bind directly to in-process application service implementations."""
        return cls(
            workspace=workspace,
            actor_name=actor_name,
            scope_id=scope_id,
            actor_id=actor_id,
            memory_command=memory_command,
            memory_query=memory_query,
            retrieval=retrieval,
            deletion=deletion,
        )

    @property
    def scope_id(self) -> str:
        return self._scope_id

    @property
    def actor_id(self) -> str:
        return self._actor_id

    def close(self) -> None:
        if self._http is not None:
            self._http.close()

    def __enter__(self) -> AgentMemoryClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def ensure_workspace(self) -> dict[str, str]:
        """Idempotently provision the Scope and default Actor for this workspace."""
        if self._bootstrapped:
            return {"scope_id": self._scope_id, "actor_id": self._actor_id}

        scope_req = CreateScopeRequest(
            scope_id=self._scope_id,
            actor_id=self._bootstrap_actor_id,
            idempotency_key=f"facade:scope:{self._scope_id}",
            scope_type="project",
            name=self._workspace,
            policy_json={"managed_by": "facade"},
        )
        try:
            self._cmd_create_scope(scope_req)
        except DomainError as exc:
            if "already exists" not in str(exc).lower():
                raise

        actor_req = RegisterActorRequest(
            scope_id=self._scope_id,
            actor_id=self._bootstrap_actor_id,
            idempotency_key=f"facade:actor:{self._scope_id}:{self._actor_name}",
            actor_type="user",
            display_name=self._actor_name,
            external_key=f"facade:{self._actor_name}",
        )
        actor_outcome = self._cmd_register_actor(actor_req)
        if "actor_id" in actor_outcome.resource_ids:
            self._actor_id = actor_outcome.resource_ids["actor_id"]
        self._bootstrapped = True
        return {"scope_id": self._scope_id, "actor_id": self._actor_id}

    def _ensure_source(self, source_type: str, source_name: str, trust_zone: str) -> str:
        TrustZone.safe_parse(trust_zone)
        cache_key = (source_type, source_name, trust_zone)
        if cache_key in self._source_cache:
            return self._source_cache[cache_key]
        req = RegisterSourceRequest(
            scope_id=self._scope_id,
            actor_id=self._actor_id,
            idempotency_key=_make_idempotency_key(
                "facade:source", self._scope_id, source_type, source_name, trust_zone
            ),
            source_type=source_type,
            canonical_locator=f"facade://{source_type}/{source_name}",
            initial_trust_zone=trust_zone,
        )
        outcome = self._cmd_register_source(req)
        source_id = outcome.resource_ids.get("source_id", "")
        if source_id:
            self._source_cache[cache_key] = source_id
        return source_id

    def remember(
        self,
        content: str,
        *,
        subject: str | None = None,
        trust_zone: str = "user_confirmed",
        source_type: str = "user",
        source_name: str = "default",
        claim_type: str = "fact",
        language: str = "auto",
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Store text as a provenance-tracked Artifact and optionally register an atomic Claim."""
        text = content.strip()
        if not text:
            raise ValidationError("content must not be empty")
        self.ensure_workspace()
        source_id = self._ensure_source(source_type, source_name, trust_zone)
        lang = _detect_language(text) if language == "auto" else language
        base_key = idempotency_key or _make_idempotency_key(
            "facade:remember", self._scope_id, source_id, text, subject or ""
        )

        encoded = base64.b64encode(text.encode("utf-8")).decode("ascii")
        art_outcome = self._cmd_capture_artifact(
            CaptureArtifactRequest(
                scope_id=self._scope_id,
                actor_id=self._actor_id,
                idempotency_key=f"{base_key}:artifact",
                source_id=source_id,
                artifact_type="user_input" if source_type == "user" else "message",
                media_type="text/plain; charset=utf-8",
                content_base64=encoded,
                original_name=f"{source_name}.txt",
            )
        )
        result: dict[str, Any] = {
            "scope_id": self._scope_id,
            "source_id": source_id,
            "trust_zone": trust_zone,
            "artifact_id": art_outcome.resource_ids.get("artifact_id"),
            "event_seq": art_outcome.event_seq,
            "status": art_outcome.status,
        }

        if subject and subject.strip():
            parsed_type = ClaimType.safe_parse(claim_type)
            claim_outcome = self._cmd_create_claim(
                CreateClaimRequest(
                    scope_id=self._scope_id,
                    actor_id=self._actor_id,
                    idempotency_key=f"{base_key}:claim",
                    subject_key=subject.strip(),
                    claim_type=parsed_type,
                    content_text=text,
                    language=lang,
                    change_reason=f"remember:{trust_zone}",
                )
            )
            result["claim_id"] = claim_outcome.resource_ids.get("claim_id")
            result["claim_version_id"] = claim_outcome.resource_ids.get("claim_version_id")
            result["event_seq"] = claim_outcome.event_seq
        if isinstance(result.get("event_seq"), int):
            self._last_event_seq = result["event_seq"]
        return result

    def recall(
        self,
        query: str,
        *,
        max_tokens: int = 4_000,
        max_items: int = 12,
        knowledge_as_of: datetime | None = None,
        world_as_of: datetime | None = None,
        include_counterevidence: bool = True,
        consistency_mode: ConsistencyMode | None = None,
        minimum_event_seq: int | None = None,
        wait_for_writes: bool | None = None,
    ) -> ContextPackage:
        """Retrieve a governed `ContextPackage` with provenance, conflicts, and data-only policy."""
        if not query.strip():
            raise ValidationError("query must not be empty")
        self.ensure_workspace()
        should_wait = (
            wait_for_writes
            if wait_for_writes is not None
            else (self._http is not None and self._last_event_seq is not None)
        )
        effective_mode = consistency_mode
        effective_min_seq = minimum_event_seq
        if effective_mode is None:
            if should_wait and (effective_min_seq is not None or self._last_event_seq is not None):
                effective_mode = ConsistencyMode.READ_YOUR_WRITES
                if effective_min_seq is None:
                    effective_min_seq = self._last_event_seq
            else:
                effective_mode = ConsistencyMode.CONSISTENT_SNAPSHOT
        req = RecallRequest(
            scope_id=self._scope_id,
            query=query.strip(),
            knowledge_as_of=knowledge_as_of,
            world_as_of=world_as_of,
            consistency_mode=effective_mode,
            minimum_event_seq=effective_min_seq,
            include_counterevidence=include_counterevidence,
            budget=RecallBudget(max_tokens=max_tokens, max_context_items=max_items),
        )
        if self._http is not None:
            return self._http.recall(req)
        if self._retrieval is None:
            raise CapabilityUnavailableError("retrieval service is not configured")
        return self._retrieval.recall(req)

    def correct(
        self,
        claim_id: str,
        new_content: str,
        *,
        reason: str = "user_correction",
        language: str = "auto",
        expected_version_no: int | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Append a corrective version to an existing claim and recompute its belief state."""
        text = new_content.strip()
        if not text:
            raise ValidationError("new_content must not be empty")
        self.ensure_workspace()
        lang = _detect_language(text) if language == "auto" else language
        base_key = idempotency_key or _make_idempotency_key(
            "facade:correct", self._scope_id, claim_id, text, reason
        )
        ver_outcome = self._cmd_append_claim_version(
            AppendClaimVersionRequest(
                scope_id=self._scope_id,
                actor_id=self._actor_id,
                idempotency_key=f"{base_key}:version",
                claim_id=claim_id,
                expected_version_no=expected_version_no,
                content_text=text,
                language=lang,
                change_reason=reason,
            )
        )
        belief_outcome = self._cmd_recompute_belief(
            RecomputeBeliefRequest(
                scope_id=self._scope_id,
                actor_id=self._actor_id,
                idempotency_key=f"{base_key}:belief",
                claim_id=claim_id,
            )
        )
        if isinstance(belief_outcome.event_seq, int):
            self._last_event_seq = belief_outcome.event_seq
        return {
            "claim_id": claim_id,
            "claim_version_id": ver_outcome.resource_ids.get("claim_version_id"),
            "belief_revision_id": belief_outcome.resource_ids.get("belief_revision_id"),
            "event_seq": belief_outcome.event_seq,
            "status": belief_outcome.status,
        }

    def pin(
        self,
        target_id: str,
        *,
        target_type: str = "claim",
        reason: str = "user_pinned",
        idempotency_key: str | None = None,
    ) -> CommandOutcome:
        """Pin a claim or pattern to prevent automated weakening."""
        self.ensure_workspace()
        key = idempotency_key or _make_idempotency_key(
            "facade:pin", self._scope_id, target_type, target_id, reason
        )
        return self._cmd_pin_target(
            PinTargetRequest(
                scope_id=self._scope_id,
                actor_id=self._actor_id,
                idempotency_key=key,
                target_type=target_type,
                target_id=target_id,
                pin_status="pinned",
                reason=reason,
            )
        )

    def forget(
        self,
        target_id: str,
        *,
        target_type: str = "artifact",
        reason: str = "user_requested_deletion",
        crypto_shred: bool = False,
        idempotency_key: str | None = None,
    ) -> AsyncCommandOutcome:
        """Submit an authorized deletion request (Tombstone propagation / optional crypto-shred)."""
        self.ensure_workspace()
        key = idempotency_key or _make_idempotency_key(
            "facade:forget", self._scope_id, target_type, target_id, reason
        )
        req = RequestDeletionRequest(
            scope_id=self._scope_id,
            actor_id=self._actor_id,
            idempotency_key=key,
            selector=DeletionSelector(target_type=target_type, target_id=target_id),
            deletion_type=target_type,
            backup_policy_json={"crypto_shred": crypto_shred},
            authorization_json={
                "user_authorized": True,
                "authorized_by": self._actor_id,
                "statement": reason,
            },
        )
        if self._http is not None:
            return self._http.request_deletion(req)
        if self._deletion is None:
            raise CapabilityUnavailableError("deletion service is not configured")
        return self._deletion.request_deletion(req)

    def audit(self, claim_id: str) -> dict[str, Any]:
        """Inspect a claim's full version history, provenance, and 3D belief state."""
        if self._http is not None:
            claim = self._http.get_claim(claim_id)
            belief = self._http.get_current_belief(claim_id)
            return {"claim": claim, "belief": belief}
        if self._memory_query is None:
            raise CapabilityUnavailableError("memory_query service is not configured")
        return {
            "claim": self._memory_query.get_claim(claim_id),
            "belief": self._memory_query.get_current_belief(claim_id),
        }

    def list_claims(self, *, subject_key: str | None = None) -> list[dict[str, Any]]:
        """List claims within the current workspace scope."""
        self.ensure_workspace()
        if self._http is not None:
            return self._http.list_claims(self._scope_id, subject_key=subject_key)
        if self._memory_query is None:
            raise CapabilityUnavailableError("memory_query service is not configured")
        return self._memory_query.list_claims(self._scope_id, subject_key=subject_key)

    def _cmd_create_scope(self, req: CreateScopeRequest) -> CommandOutcome:
        if self._http is not None:
            return self._http.create_scope(req)
        assert self._memory_command is not None
        return self._memory_command.create_scope(req)

    def _cmd_register_actor(self, req: RegisterActorRequest) -> CommandOutcome:
        if self._http is not None:
            return self._http.register_actor(req)
        assert self._memory_command is not None
        return self._memory_command.register_actor(req)

    def _cmd_register_source(self, req: RegisterSourceRequest) -> CommandOutcome:
        if self._http is not None:
            return self._http.register_source(req)
        assert self._memory_command is not None
        return self._memory_command.register_source(req)

    def _cmd_capture_artifact(self, req: CaptureArtifactRequest) -> CommandOutcome:
        if self._http is not None:
            return self._http.capture_artifact(req)
        assert self._memory_command is not None
        return self._memory_command.capture_artifact(req)

    def _cmd_create_claim(self, req: CreateClaimRequest) -> CommandOutcome:
        if self._http is not None:
            return self._http.create_claim(req)
        assert self._memory_command is not None
        return self._memory_command.create_claim(req)

    def _cmd_append_claim_version(self, req: AppendClaimVersionRequest) -> CommandOutcome:
        if self._http is not None:
            return self._http.append_claim_version(req)
        assert self._memory_command is not None
        return self._memory_command.append_claim_version(req)

    def _cmd_recompute_belief(self, req: RecomputeBeliefRequest) -> CommandOutcome:
        if self._http is not None:
            return self._http.recompute_belief(req)
        assert self._memory_command is not None
        return self._memory_command.recompute_belief(req)

    def _cmd_pin_target(self, req: PinTargetRequest) -> CommandOutcome:
        if self._http is not None:
            return self._http.pin_target(req)
        assert self._memory_command is not None
        return self._memory_command.pin_target(req)


MevraClient = AgentMemoryClient

__all__ = ["BOOTSTRAP_ACTOR_ID", "AgentMemoryClient", "MevraClient"]
