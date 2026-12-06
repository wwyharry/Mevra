"""JudgmentCommandService: implementation of dto.JudgmentCommandServiceProto (Design Spec §4.3, §7.1).

All commands execute through the unified canonical transaction skeleton
(commands.execute_canonical): schema validation -> idempotency -> short canonical commit (§7.1
11-step sequence) -> CommandOutcome. Model/adapter evaluation runs outside transactions (INV-016).

`build_judgment_command_service(container)` is the api.container service resolution factory (where
container is agent_memory.api.container.ServiceContainer), wired via
application/services/__init__.py.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from agent_memory.application.commands import AppEnv
from agent_memory.application.dto import (
    AttributeOutcomeRequest,
    CommandOutcome,
    RecordOutcomeRequest,
    RegisterJudgmentRequest,
    RegisterVerificationPlanRequest,
)
from agent_memory.application.subject_key import SubjectKeyService
from agent_memory.application.uow import UnitOfWorkFactory
from agent_memory.domain.errors import CapabilityUnavailableError
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.judgment.attribution import (
    DEFAULT_POLICY as DEFAULT_ATTRIBUTION_POLICY,
    AttributionPolicy,
    attribute_outcome,
)
from agent_memory.judgment.calibration import (
    DEFAULT_POLICY as DEFAULT_CALIBRATION_POLICY,
    CalibrationPolicy,
)
from agent_memory.judgment.outcomes import record_outcome
from agent_memory.judgment.snapshot import register_judgment
from agent_memory.judgment.verification import register_verification_plan

if TYPE_CHECKING:  # pragma: no cover -- typing only
    from agent_memory.api.container import ServiceContainer


class JudgmentCommandService:
    """Synchronous canonical command service for judgments and verification (sole api/cli entry, §21.2)."""

    def __init__(
        self,
        env: AppEnv,
        *,
        fault_hook: Callable[[str], None] | None = None,
        attribution_policy: AttributionPolicy = DEFAULT_ATTRIBUTION_POLICY,
        calibration_policy: CalibrationPolicy = DEFAULT_CALIBRATION_POLICY,
    ) -> None:
        self._env = env
        self._fault_hook = fault_hook
        self._attribution_policy = attribution_policy
        self._calibration_policy = calibration_policy

    def register_judgment(self, req: RegisterJudgmentRequest) -> CommandOutcome:
        return register_judgment(self._env, req, fault_hook=self._fault_hook)

    def register_verification_plan(
        self, req: RegisterVerificationPlanRequest
    ) -> CommandOutcome:
        return register_verification_plan(self._env, req, fault_hook=self._fault_hook)

    def record_outcome(self, req: RecordOutcomeRequest) -> CommandOutcome:
        return record_outcome(
            self._env,
            req,
            fault_hook=self._fault_hook,
            calibration_policy=self._calibration_policy,
        )

    def attribute_outcome(self, req: AttributeOutcomeRequest) -> CommandOutcome:
        return attribute_outcome(
            self._env,
            req,
            fault_hook=self._fault_hook,
            policy=self._attribution_policy,
        )


def build_judgment_command_service(container: ServiceContainer) -> JudgmentCommandService:
    """api.container service resolution factory: assemble AppEnv and construct the service."""
    env = _app_env_from_container(container)
    return JudgmentCommandService(env)


# --------------------------------------------------------------------------- #
# Internal
# --------------------------------------------------------------------------- #
def _app_env_from_container(container: Any) -> AppEnv:
    """Assemble AppEnv from ServiceContainer (in-process shared writer/marker).

    Fails honestly when the canonical writer is missing or cannot acquire the advisory lock
    (degraded in the capability matrix, §0.4).
    """
    cached = getattr(container, "_judgment_app_env", None)
    if isinstance(cached, AppEnv):
        return cached
    ledger = container.ledger_writer
    own_ledger = False
    if ledger is None:
        # Fallback when no shared build_ledger_writer is wired: build a local SqlLedgerWriter
        from agent_memory.application.ledger import SqlLedgerWriter

        writer = SqlLedgerWriter(
            container.config.database.dsn,
            advisory_key=container.config.database.writer_advisory_key,
            clock=container.clock,
        )
        if not writer.start():
            writer.close()
            raise CapabilityUnavailableError(
                "judgment service requires the ledger writer role (Design Spec §3.5 single writer)"
            )
        ledger = writer
        own_ledger = True
    marker = getattr(container, "_judgment_txn_marker", None)
    if not isinstance(marker, ThreadTxnMarker):
        marker = ThreadTxnMarker()
        setattr(container, "_judgment_txn_marker", marker)
    try:
        model_gateway = container.model_gateway
    except Exception:  # Unavailable model gateway does not block deterministic commands (§11.3)
        model_gateway = None
    env = AppEnv(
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
        model_gateway=model_gateway,
        allowed_media_types=tuple(container.config.artifact.allowed_media_types),
    )
    setattr(container, "_judgment_app_env", env)
    if own_ledger:
        setattr(container, "_judgment_own_ledger", ledger)
    return env


__all__ = [
    "JudgmentCommandService",
    "build_judgment_command_service",
]
