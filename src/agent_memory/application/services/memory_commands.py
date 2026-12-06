"""MemoryCommandService: composite implementation of dto.MemoryCommandServiceProto (Design Spec §4.3, §7.1).

All commands execute through the unified canonical transaction skeleton
(commands.execute_canonical): schema validation -> idempotency -> short canonical commit (§7.1
11-step sequence) -> CommandOutcome (including event_seq and projection_wait_token, §5.6).
"""

from __future__ import annotations

from collections.abc import Callable

from agent_memory.application.commands import AppEnv
from agent_memory.application.commands.belief import recompute_belief
from agent_memory.application.commands.capture import (
    capture_artifact,
    create_episode,
    record_observation,
)
from agent_memory.application.commands.claims import append_claim_version, create_claim
from agent_memory.application.commands.evidence import add_evidence_link
from agent_memory.application.commands.pins import pin_target
from agent_memory.application.commands.scopes import create_scope, register_actor
from agent_memory.application.commands.sources import quarantine_source, register_source
from agent_memory.application.dto import (
    AddEvidenceLinkRequest,
    AppendClaimVersionRequest,
    CaptureArtifactRequest,
    CommandOutcome,
    CreateClaimRequest,
    CreateEpisodeRequest,
    CreateScopeRequest,
    PinTargetRequest,
    QuarantineSourceRequest,
    RecomputeBeliefRequest,
    RecordObservationRequest,
    RegisterActorRequest,
    RegisterSourceRequest,
)


class MemoryCommandService:
    """Synchronous canonical command service (sole api/cli command entry point, §21.2).

    `fault_hook` is strictly for fault-injection tests (tests/recovery); always None in production.
    """

    def __init__(
        self,
        env: AppEnv,
        *,
        fault_hook: Callable[[str], None] | None = None,
    ) -> None:
        self._env = env
        self._fault_hook = fault_hook

    def create_scope(self, req: CreateScopeRequest) -> CommandOutcome:
        return create_scope(self._env, req, fault_hook=self._fault_hook)

    def register_actor(self, req: RegisterActorRequest) -> CommandOutcome:
        return register_actor(self._env, req, fault_hook=self._fault_hook)

    def register_source(self, req: RegisterSourceRequest) -> CommandOutcome:
        return register_source(self._env, req, fault_hook=self._fault_hook)

    def capture_artifact(self, req: CaptureArtifactRequest) -> CommandOutcome:
        return capture_artifact(self._env, req, fault_hook=self._fault_hook)

    def create_episode(self, req: CreateEpisodeRequest) -> CommandOutcome:
        return create_episode(self._env, req, fault_hook=self._fault_hook)

    def record_observation(self, req: RecordObservationRequest) -> CommandOutcome:
        return record_observation(self._env, req, fault_hook=self._fault_hook)

    def create_claim(self, req: CreateClaimRequest) -> CommandOutcome:
        return create_claim(self._env, req, fault_hook=self._fault_hook)

    def append_claim_version(self, req: AppendClaimVersionRequest) -> CommandOutcome:
        return append_claim_version(self._env, req, fault_hook=self._fault_hook)

    def add_evidence_link(self, req: AddEvidenceLinkRequest) -> CommandOutcome:
        return add_evidence_link(self._env, req, fault_hook=self._fault_hook)

    def recompute_belief(self, req: RecomputeBeliefRequest) -> CommandOutcome:
        return recompute_belief(self._env, req, fault_hook=self._fault_hook)

    def quarantine_source(self, req: QuarantineSourceRequest) -> CommandOutcome:
        return quarantine_source(self._env, req, fault_hook=self._fault_hook)

    def pin_target(self, req: PinTargetRequest) -> CommandOutcome:
        return pin_target(self._env, req, fault_hook=self._fault_hook)


__all__ = ["MemoryCommandService"]
