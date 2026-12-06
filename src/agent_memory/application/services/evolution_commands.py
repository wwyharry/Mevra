"""EvolutionCommandService: implementation of dto.EvolutionCommandServiceProto (Design Spec §4.3, Ch. 13).

Implements the dto protocol: propose / decide / commit / request_reversal / get_proposal.
Canonical commands execute via the idempotent transaction skeleton `execute_canonical` (§7.1).

Both the service class and factory live in application/services (api/container resolution
contract); `build_evolution_command_service(container)` takes `agent_memory.api.container.
ServiceContainer` and is wired via services/__init__.py.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from agent_memory.application.commands import AppEnv
from agent_memory.application.dto import (
    ApproveProposalRequest,
    CommandOutcome,
    CommandRequest,
    ProposeEvolutionRequest,
    RequestReversalRequest,
)
from agent_memory.evolution.approvals import decide
from agent_memory.evolution.commit import commit_evolution
from agent_memory.evolution.proposals import load_operations, load_proposal, propose_evolution
from agent_memory.evolution.reversal import request_reversal

if TYPE_CHECKING:  # pragma: no cover -- typing only
    from agent_memory.api.container import ServiceContainer


class EvolutionCommandService:
    """Evolution control-plane command service (sole api/cli command entry point, §21.2)."""

    def __init__(
        self,
        env: AppEnv,
        *,
        fault_hook: Any = None,
    ) -> None:
        self._env = env
        self._fault_hook = fault_hook

    def propose(self, req: ProposeEvolutionRequest) -> CommandOutcome:
        return propose_evolution(self._env, req, fault_hook=self._fault_hook)

    def decide(self, req: ApproveProposalRequest) -> CommandOutcome:
        return decide(self._env, req, fault_hook=self._fault_hook)

    def commit(self, proposal_id: str, req: CommandRequest) -> CommandOutcome:
        """Commit a candidate; reversal compensation proposals route to commit_reversal (§13.13 step 5)."""
        if self._is_reversal_proposal(proposal_id):
            from agent_memory.evolution.commit import commit_reversal

            return commit_reversal(
                self._env, req, proposal_id=proposal_id, fault_hook=self._fault_hook
            )
        return commit_evolution(
            self._env, req, proposal_id=proposal_id, fault_hook=self._fault_hook
        )

    def _is_reversal_proposal(self, proposal_id: str) -> bool:
        import uuid as _uuid

        from sqlalchemy import select

        from agent_memory.infrastructure.db.models_evolution import Reversal

        session = self._env.session_factory()
        try:
            row = session.execute(
                select(Reversal).where(
                    Reversal.reversal_proposal_id == _uuid.UUID(proposal_id)
                )
            ).scalars().first()
            return row is not None
        finally:
            session.close()

    def request_reversal(self, req: RequestReversalRequest) -> CommandOutcome:
        return request_reversal(self._env, req, fault_hook=self._fault_hook)

    def get_proposal(self, proposal_id: str) -> dict[str, Any]:
        """Proposal details (read-only console view): proposal, operations, approvals, and runs."""
        session = self._env.session_factory()
        try:
            proposal = load_proposal(session, proposal_id)
            operations = load_operations(session, proposal_id)
            return {
                "proposal_id": str(proposal.proposal_id),
                "scope_id": str(proposal.scope_id),
                "status": proposal.status,
                "risk_level": proposal.risk_level,
                "baseline_seq": proposal.baseline_seq,
                "candidate_hash": proposal.candidate_hash,
                "dedupe_key": proposal.dedupe_key,
                "trigger_json": proposal.trigger_json,
                "target_summary_json": proposal.target_summary_json,
                "rejection_criteria_json": proposal.rejection_criteria_json,
                "operations": [
                    {
                        "operation_id": str(row.operation_id),
                        "ordinal": row.ordinal,
                        "operator": row.operator,
                        "target_type": row.target_type,
                        "target_id": str(row.target_id),
                        "expected_head_json": row.expected_head_json,
                        "operation_payload_json": row.operation_payload_json,
                        "operation_hash": row.operation_hash,
                        "compensation_hint_json": row.compensation_hint_json,
                    }
                    for row in operations
                ],
            }
        finally:
            session.close()


def build_evolution_command_service(container: ServiceContainer) -> EvolutionCommandService:
    """Container factory (api/container `_SERVICE_SPECS["evolution"]` contract)."""
    return EvolutionCommandService(_env_from_container(container))


def _env_from_container(container: ServiceContainer) -> AppEnv:
    """Assemble AppEnv from ServiceContainer (missing components fail factory -> degrade cleanly)."""
    from agent_memory.application.idempotency import request_hash  # noqa: F401 -- contract check
    from agent_memory.application.ledger import SqlLedgerWriter
    from agent_memory.application.subject_key import SubjectKeyService
    from agent_memory.application.uow import UnitOfWorkFactory
    from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker

    ledger = container.ledger_writer
    if not isinstance(ledger, SqlLedgerWriter):
        raise RuntimeError("SqlLedgerWriter unavailable; evolution service cannot be built")
    marker = ThreadTxnMarker()
    return AppEnv(
        session_factory=container.session_factory,
        ledger=ledger,
        idgen=container.idgen,
        clock=container.clock,
        subject_keys=SubjectKeyService(),
        uows=UnitOfWorkFactory(
            container.session_factory, ledger, marker=marker, clock=container.clock
        ),
        marker=marker,
        artifact_store=container.artifact_store,
        key_provider=_container_key_provider(container),
        encryption_enabled=bool(container.config.security.encryption_enabled),
        model_gateway=_container_model_gateway(container),
    )


def _container_key_provider(container: ServiceContainer) -> Any:
    """Return KeyProvider if key storage is available; otherwise None (degraded in capability matrix)."""
    try:
        return container.key_provider
    except Exception:  # noqa: BLE001 -- unavailable key backend does not block deterministic commands
        return None


def _container_model_gateway(container: ServiceContainer) -> Any:
    """Return ModelGateway if configured; otherwise None so deterministic commands still work.

    Never falls back to a silent stub (INV-017): model-dependent paths see None and fail honestly
    while deterministic canonical capture, beliefs, pins, and evolution commands remain available.
    """
    try:
        return container.model_gateway
    except Exception:  # noqa: BLE001 -- missing LLM API key must not block deterministic commands
        return None


__all__ = ["EvolutionCommandService", "build_evolution_command_service"]
