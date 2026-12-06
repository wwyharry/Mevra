"""Worker bootstrap and runtime assembly (Design Spec §12, §4.4, §0.4 capability honesty, §17.3).

Responsibilities:
- `build_registry()`: dynamically imports each handler module (e.g.
  `agent_memory.application.handlers:register_handlers`,
  `agent_memory.projection.handlers:register_handlers`) via `importlib` without crashing on
  missing modules, recording the outcome honestly in the capability matrix;
- `build_worker()`: assembles runner dependencies (engine, session factory, queue, gateways,
  clock, idgen) and injects application services into `JobContext.services`.

Model gateways are wrapped with `wrap_with_txn_guard` before entering `JobContext` (INV-016):
invoking a model, embedding, or network client inside an open DB transaction raises immediately
(Design Spec §7.1, §9.1).
"""

from __future__ import annotations

import importlib
import logging
import os
import socket
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from agent_memory.config import AppConfig, load_config
from agent_memory.domain.enums import JobType
from agent_memory.domain.ports import Clock, IdGenerator, ModelGateway
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.adapters.idgen import IdGenerator as _IdGenerator
from agent_memory.infrastructure.adapters.model_gateway import build_model_gateway
from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore
from agent_memory.infrastructure.db.job_queue import PostgresJobQueue
from agent_memory.infrastructure.db.session import build_engine, build_session_factory
from agent_memory.observability.capability import CapabilityRegistry, CapabilityStatus
from agent_memory.workers.registry import HandlerRegistry
from agent_memory.workers.retry import PoisonPolicy, RetryPolicy
from agent_memory.workers.runner import WorkerRunner

logger = logging.getLogger("agent_memory.workers.bootstrap")

#: Business handler modules (contract in `workers/registry.py`); missing modules do not crash startup
HANDLER_MODULES: tuple[str, ...] = (
    "agent_memory.application.handlers",
    "agent_memory.projection.handlers",
    "agent_memory.judgment.handlers",
    "agent_memory.evolution.handlers",
    "agent_memory.deletion.handlers",
    "agent_memory.infrastructure.backup.handlers",
)


def build_registry(*, capabilities: CapabilityRegistry | None = None) -> HandlerRegistry:
    """Build `HandlerRegistry` by invoking `register_handlers` on each business module (Design Spec §12).

    Missing or unimportable modules do not crash startup (common during parallel development)
    and are recorded honestly in the capability matrix (Design Spec §0.4):
    - Registration succeeded -> `unverified` (lists active JobTypes; claiming `verified` requires
      all three evidence gates);
    - Module missing or import failed -> `unavailable` with an explicit degradation path.
    """
    registry = HandlerRegistry()
    caps = capabilities if capabilities is not None else CapabilityRegistry()
    for module_name in HANDLER_MODULES:
        cap_name = f"handlers:{module_name}"
        try:
            module = importlib.import_module(module_name)
        except ImportError as exc:
            caps.register(
                cap_name,
                CapabilityStatus.UNAVAILABLE,
                basis=f"module missing or unimportable: {exc}",
                degradation_path=(
                    "corresponding job types will not run; implement the module and restart to register "
                    "(Design Spec §0.4)"
                ),
            )
            logger.info("handler_module_missing module=%s error=%s", module_name, exc)
            continue
        registrar = getattr(module, "register_handlers", None)
        if not callable(registrar):
            caps.register(
                cap_name,
                CapabilityStatus.UNAVAILABLE,
                basis="module exists but does not expose register_handlers(registry)",
                degradation_path=(
                    "corresponding jobs will not run; expose register_handlers and restart to register "
                    "(Design Spec §0.4)"
                ),
            )
            logger.info("handler_registrar_missing module=%s", module_name)
            continue
        registrar(registry)
        caps.register(
            cap_name,
            CapabilityStatus.UNVERIFIED,
            basis=f"registered job types: {[t.value for t in registry.registered_types()]}",
        )
        logger.info("handler_module_registered module=%s", module_name)
    return registry


@dataclass(slots=True)
class WorkerRuntime:
    """Runner runtime bundle: shutdown follows Design Spec §3.6 (stop runner -> release -> dispose pool)."""

    config: AppConfig
    engine: Engine
    session_factory: sessionmaker[Session]
    queue: PostgresJobQueue
    registry: HandlerRegistry
    runner: WorkerRunner
    clock: Clock
    idgen: IdGenerator
    txn_marker: ThreadTxnMarker
    capabilities: CapabilityRegistry
    owned_ledger: Any = None

    def close(self) -> None:
        """Gracefully shut down the runner and dispose of the DB connection pool (§3.6, §12.7)."""
        self.runner.shutdown()
        if self.owned_ledger is not None and hasattr(self.owned_ledger, "close"):
            try:
                self.owned_ledger.close()
            except Exception:  # noqa: BLE001
                logger.warning("owned_ledger_close_failed", exc_info=True)
        self.engine.dispose()


def _build_business_services(
    *,
    cfg: AppConfig,
    dsn: str,
    session_factory: sessionmaker[Session],
    staging_store: LocalStagingStore,
    marker: ThreadTxnMarker,
    model_gateway: ModelGateway | None,
    idgen: IdGenerator,
    clock: Clock,
    capabilities: CapabilityRegistry,
    ledger_writer: Any = None,
) -> dict[str, Any]:
    """Assemble services required by business handlers (`app_env`, `projection_services`, etc.).

    - `SqlLedgerWriter`: degrades to read-only if the advisory lock cannot be acquired (ADR-004),
      so write handlers fail explicitly rather than silently dual-writing;
    - Projectors bind to the current serving version, initializing `{name}-b0001` when none
      exists yet (initial v1 build; subsequent blue-green rebuilds switch serving versions).
    """
    from agent_memory.application.commands import AppEnv
    from agent_memory.application.ledger import SqlLedgerWriter
    from agent_memory.application.subject_key import SubjectKeyService
    from agent_memory.application.uow import UnitOfWorkFactory
    from agent_memory.infrastructure.adapters.artifact_store import LocalArtifactStore
    from agent_memory.observability.capability import CapabilityStatus

    resolved_data_root = cfg.resolved_data_root()
    artifact_store = LocalArtifactStore(resolved_data_root / "artifacts")

    # Key management (deletion / crypto-shredding); degrade explicitly if unavailable (Design Spec §0.4)
    key_provider: Any = None
    try:
        backend = cfg.security.key_provider_backend
        if backend == "keyring":
            from agent_memory.infrastructure.adapters.key_provider import KeyringKeyProvider

            key_provider = KeyringKeyProvider(resolved_data_root)
        elif backend == "env":
            from agent_memory.infrastructure.adapters.key_provider import EnvKeyProvider

            key_provider = EnvKeyProvider(resolved_data_root)
        else:
            from agent_memory.infrastructure.adapters.key_provider import (
                FileEnvelopeKeyProvider,
            )

            key_provider = FileEnvelopeKeyProvider(resolved_data_root)
    except Exception as exc:  # noqa: BLE001 - surface degradation explicitly
        capabilities.register(
            "key_provider",
            CapabilityStatus.DEGRADED,
            basis=f"key provider unavailable: {exc}",
            degradation_path=(
                "deletion and crypto-shredding jobs will fail; configure keyring or env backend and restart"
            ),
        )
        logger.warning("key_provider_unavailable error=%r", exc)

    # Ledger Writer: reuse shared in-process writer (ADR-0001) or acquire PG advisory lock (ADR-0004)
    if ledger_writer is not None:
        ledger = ledger_writer
    else:
        ledger = SqlLedgerWriter(dsn, advisory_key=cfg.database.writer_advisory_key, clock=clock)
        writer_ok = ledger.start()
        if not writer_ok:
            capabilities.register(
                "ledger_writer",
                CapabilityStatus.DEGRADED,
                basis="advisory lock held by another process (ADR-004 single writer); running read-only",
                degradation_path=(
                    "write handlers will fail explicitly; only one process may hold the writer role"
                ),
            )
            logger.warning("ledger_writer_readonly advisory lock held elsewhere")

    app_env = AppEnv(
        session_factory=session_factory,
        ledger=ledger,
        idgen=idgen,
        clock=clock,
        subject_keys=SubjectKeyService(),
        uows=UnitOfWorkFactory(session_factory, ledger, marker=marker, clock=clock),
        marker=marker,
        artifact_store=artifact_store,
        key_provider=key_provider,
        encryption_enabled=cfg.security.encryption_enabled,
        model_gateway=model_gateway,
    )

    # Projection services: bind projectors to current serving versions (Design Spec §9.1 / §9.3)
    projection_services = _build_projection_services(
        cfg=cfg,
        session_factory=session_factory,
        staging_store=staging_store,
        marker=marker,
        model_gateway=model_gateway,
    )

    # Evolution services: shadow manager (Design Spec §14.1; local v1 shares admin DSN with business DSN)
    evolution_services = None
    try:
        from agent_memory.evolution.handlers import EvolutionServices
        from agent_memory.evolution.shadow.manager import ShadowManager

        shadow_manager = ShadowManager(
            admin_dsn=dsn,
            role_dsn=dsn,
            shadow_ttl_seconds=cfg.evolution.shadow_default_ttl_seconds,
            shadow_base_dir=cfg.resolved_data_root() / "shadows",
        )
        evolution_services = EvolutionServices(
            session_factory=session_factory, env=app_env, shadow_manager=shadow_manager
        )
    except Exception as exc:  # noqa: BLE001 - evolution jobs will fail explicitly
        logger.warning("evolution_services_unavailable error=%r", exc)

    services: dict[str, Any] = {
        "app_env": app_env,
        "key_provider": key_provider,
        "artifact_store": artifact_store,
        "data_root": resolved_data_root,
        "ledger_writer": ledger,
        "projection_services": projection_services,
    }
    if evolution_services is not None:
        services["evolution_services"] = evolution_services
    return services


def _build_projection_services(
    *,
    cfg: AppConfig,
    session_factory: sessionmaker[Session],
    staging_store: LocalStagingStore,
    marker: ThreadTxnMarker,
    model_gateway: ModelGateway | None,
) -> Any:
    """Construct `ProjectionServices` with projectors bound to current serving projection versions."""
    import uuid as _uuid

    from agent_memory.domain.event_types import EVENT_SCHEMA_VERSION
    from agent_memory.projection.checkpoint import (
        CHECKPOINT_STATUS_SERVING,
        ProjectionCheckpointStore,
    )
    from agent_memory.projection.handlers import ProjectionServices

    checkpoints = ProjectionCheckpointStore()
    projectors: dict[str, Any] = {}

    def _serving_or_init(make) -> None:
        """Resolve serving version (or init `{name}-b0001`), build projector, and ensure checkpoint."""
        name = None
        version = None
        projector = None
        session = session_factory()
        try:
            # Probe the projection name with a placeholder version, then rebind to the real serving version
            probe = make("probe")
            name = probe.identity().projection_name
            version = checkpoints.serving_version(session, name)
            if version is None:
                version = f"{name}-b0001"
                projector = make(version)
                checkpoints.ensure(
                    session,
                    name,
                    version,
                    algorithm_identity=projector.identity().to_json(),
                    source_schema_version=str(EVENT_SCHEMA_VERSION),
                    build_id=_uuid.uuid4(),
                    status=CHECKPOINT_STATUS_SERVING,
                    last_event_seq=0,
                )
                session.commit()
            else:
                projector = make(version)
        finally:
            session.close()
        assert name is not None and projector is not None
        projectors[name] = projector

    def _make_current_belief(version: str):
        from agent_memory.projection.current_belief import CurrentBeliefProjector

        return CurrentBeliefProjector(staging=staging_store, projection_version=version)

    def _make_lexical(version: str):
        from agent_memory.projection.lexical import SearchDocumentProjector

        return SearchDocumentProjector(staging=staging_store, projection_version=version)

    def _make_graph(version: str):
        from agent_memory.projection.graph import GraphEdgeProjector

        return GraphEdgeProjector(staging=staging_store, projection_version=version)

    _serving_or_init(_make_current_belief)
    _serving_or_init(_make_lexical)
    _serving_or_init(_make_graph)

    # Embeddings: register only when gateway is available (degrade explicitly otherwise; §0.4)
    try:
        from agent_memory.infrastructure.adapters.embedding_gateway import (
            build_embedding_gateway,
        )
        from agent_memory.projection.embeddings import EmbeddingProjector

        embedding_gateway = build_embedding_gateway(cfg.models)

        def _make_embeddings(version: str, gw=embedding_gateway):
            return EmbeddingProjector(
                staging=staging_store, projection_version=version, gateway=gw
            )

        _serving_or_init(_make_embeddings)
    except Exception as exc:  # noqa: BLE001
        logger.warning("embedding_projector_unavailable error=%r", exc)

    # Summaries: register only when model gateway is available (stub outputs carry lineage markers)
    if model_gateway is not None:
        try:
            from agent_memory.projection.summaries import SummaryProjector

            def _make_summaries(version: str, gw=model_gateway):
                return SummaryProjector(
                    staging=staging_store, projection_version=version, model_gateway=gw
                )

            _serving_or_init(_make_summaries)
        except Exception as exc:  # noqa: BLE001
            logger.warning("summary_projector_unavailable error=%r", exc)

    return ProjectionServices(
        session_factory=session_factory,
        checkpoints=checkpoints,
        staging=staging_store,
        projectors=projectors,
        marker=marker,
        batch_size=cfg.projection.batch_size,
    )


def build_worker(
    config: AppConfig | None = None,
    *,
    dsn: str | None = None,
    worker_id: str | None = None,
    registry: HandlerRegistry | None = None,
    clock: Clock | None = None,
    model_gateway: ModelGateway | None = None,
    ledger_writer: Any = None,
    poll_interval_seconds: float | None = None,
    extra_services: Mapping[str, Any] | None = None,
    job_types: Sequence[JobType] | None = None,
) -> WorkerRuntime:
    """Assemble the worker runtime (Design Spec §12, §4.4).

    - When `model_gateway` is omitted, it is built from config; construction failures (such as
      missing API keys) are never hidden—they are recorded as degraded in the capability matrix
      and the worker starts without a gateway (model-dependent handlers fail with permanent errors);
    - `extra_services`: additional application services injected into `JobContext.services`.
    """
    cfg = config if config is not None else load_config()
    cfg.validate_startup()
    caps = CapabilityRegistry()
    resolved_clock: Clock = clock if clock is not None else SystemClock()
    idgen: IdGenerator = _IdGenerator(resolved_clock)
    engine = build_engine(
        dsn if dsn is not None else cfg.database.dsn,
        pool_size=cfg.database.pool_size,
        max_overflow=cfg.database.max_overflow,
    )
    session_factory = build_session_factory(engine)
    reg = registry if registry is not None else build_registry(capabilities=caps)
    queue = PostgresJobQueue(
        engine,
        clock=resolved_clock,
        idgen=idgen,
        retry_policy=RetryPolicy(
            base_seconds=float(cfg.jobs.backoff_base_seconds),
            cap_seconds=float(cfg.jobs.backoff_cap_seconds),
        ),
        poison_policy=PoisonPolicy(),
    )
    marker = ThreadTxnMarker()
    gateway = model_gateway
    if gateway is None:
        try:
            gateway = build_model_gateway(cfg.models)
        except Exception as exc:  # Gateway failure must not block non-model jobs; stay visible
            caps.register(
                "model_gateway",
                CapabilityStatus.DEGRADED,
                basis=f"model gateway initialization failed: {exc}",
                degradation_path=(
                    "model-dependent handlers will fail; configure credentials "
                    "or deterministic_stub and restart"
                ),
            )
            logger.warning("model_gateway_unavailable error=%s", exc)
            gateway = None
    staging_store = LocalStagingStore(cfg.resolved_data_root())
    business_services = _build_business_services(
        cfg=cfg,
        dsn=dsn if dsn is not None else cfg.database.dsn,
        session_factory=session_factory,
        staging_store=staging_store,
        marker=marker,
        model_gateway=gateway,
        idgen=idgen,
        clock=resolved_clock,
        capabilities=caps,
        ledger_writer=ledger_writer,
    )
    services: dict[str, Any] = {
        "config": cfg,
        "engine": engine,
        "session_factory": session_factory,
        "queue": queue,
        "clock": resolved_clock,
        "idgen": idgen,
        "staging_store": staging_store,
        "txn_marker": marker,
        "capabilities": caps,
        **business_services,
    }
    if extra_services:
        services.update(extra_services)
    resolved_worker_id = worker_id or f"worker-{socket.gethostname()}-{os.getpid()}"
    runner = WorkerRunner(
        queue=queue,
        registry=reg,
        worker_id=resolved_worker_id,
        clock=resolved_clock,
        model_gateway=gateway,
        txn_marker=marker,
        services=services,
        job_types=job_types,
        lease_seconds=cfg.jobs.lease_seconds,
        heartbeat_seconds=float(cfg.jobs.heartbeat_seconds),
        poll_interval_seconds=(
            poll_interval_seconds
            if poll_interval_seconds is not None
            else cfg.jobs.poll_interval_seconds
        ),
        claim_batch=max(1, cfg.jobs.concurrency_per_type),
    )
    return WorkerRuntime(
        config=cfg,
        engine=engine,
        session_factory=session_factory,
        queue=queue,
        registry=reg,
        runner=runner,
        clock=resolved_clock,
        idgen=idgen,
        txn_marker=marker,
        capabilities=caps,
        owned_ledger=None if ledger_writer is not None else business_services.get("ledger_writer"),
    )


def registered_job_types(registry: HandlerRegistry) -> tuple[JobType, ...]:
    """Return registered job types (for capability matrix and diagnostics)."""
    return tuple(registry.registered_types())
