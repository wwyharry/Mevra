"""Dependency container (Design Spec §4.3/§4.4 module responsibilities & ports/adapters, §5.6 degradation).

`build_services()` lazily assembles DTO protocol services (Design Spec §21.2: api/cli call
only application services). `MemoryCommandService` etc. are imported from
`agent_memory.application.services`; when that module is missing or a service fails to load,
the corresponding routes return 503 `CAPABILITY_UNAVAILABLE` problem details and the
capability matrix synchronously marks it `unavailable` rather than pretending availability
(Design Spec §0.4).

The container also lazily wires config, engine, LedgerWriter, gateways, and ArtifactStore
(Design Spec §4.4): constructing the container touches neither the database nor the network.
"""

from __future__ import annotations

import importlib
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from agent_memory.application.dto import (
    AdminServiceProto,
    DeletionCommandServiceProto,
    EvolutionCommandServiceProto,
    JudgmentCommandServiceProto,
    MemoryCommandServiceProto,
    MemoryQueryServiceProto,
    RetrievalQueryServiceProto,
)
from agent_memory.config import AppConfig
from agent_memory.infrastructure.adapters.artifact_store import LocalArtifactStore
from agent_memory.infrastructure.adapters.clock import SystemClock
from agent_memory.infrastructure.adapters.embedding_gateway import build_embedding_gateway
from agent_memory.infrastructure.adapters.idgen import IdGenerator
from agent_memory.infrastructure.adapters.key_provider import (
    EnvKeyProvider,
    FileEnvelopeKeyProvider,
    KeyringKeyProvider,
)
from agent_memory.infrastructure.adapters.lexical_engine import JiebaLexicalEngine
from agent_memory.infrastructure.adapters.model_gateway import build_model_gateway
from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore
from agent_memory.infrastructure.db.session import build_engine, build_session_factory
from agent_memory.observability.capability import (
    CapabilityRegistry,
    CapabilityStatus,
    default_capabilities,
    registry_from_capabilities,
)
from agent_memory.platform.process import StopSignal

if TYPE_CHECKING:  # pragma: no cover -- typing only
    from sqlalchemy.engine import Engine
    from sqlalchemy.orm import Session, sessionmaker

    from agent_memory.api.startup import DbProbe, StartupReport
    from agent_memory.domain.ports import (
        ArtifactStore,
        Clock,
        EmbeddingGateway,
        KeyProvider,
        LedgerWriter,
        LexicalEngine,
        ModelGateway,
        StagingStore,
    )
    from agent_memory.domain.ports import (
        IdGenerator as IdGeneratorProto,
    )

_LOGGER = logging.getLogger("agent_memory.api.container")

#: Service key -> (class name, factory name) in agent_memory.application.services
_SERVICE_SPECS: dict[str, tuple[str, str]] = {
    "memory_command": ("MemoryCommandService", "build_memory_command_service"),
    "memory_query": ("MemoryQueryService", "build_memory_query_service"),
    "retrieval": ("RetrievalQueryService", "build_retrieval_query_service"),
    "judgment": ("JudgmentCommandService", "build_judgment_command_service"),
    "evolution": ("EvolutionCommandService", "build_evolution_command_service"),
    "deletion": ("DeletionCommandService", "build_deletion_command_service"),
    "admin": ("AdminService", "build_admin_service"),
}

#: Service key -> capability matrix entry (marked unavailable if missing, Design Spec §0.4/§17.3)
_SERVICE_CAPABILITIES: dict[str, str] = {
    "memory_command": "API Service: Capture & Memory Commands",
    "memory_query": "API Service: Memory Queries",
    "retrieval": "API Service: Retrieval (POST /recall)",
    "judgment": "API Service: Judgment & Verification",
    "evolution": "API Service: Evolution Proposals",
    "deletion": "API Service: Authorized Deletion",
    "admin": "API Service: Admin Consistency Views",
}

_SERVICE_DEGRADED_PATH = (
    "Implementation missing or failed to load: routes return 503 CAPABILITY_UNAVAILABLE "
    "(Design Spec §5.6); fall back to verified capabilities"
)
_SERVICE_LOADED_BASIS = (
    "Application service loaded; cannot be marked verified until all three §0.4 criteria are met"
)


@dataclass(frozen=True)
class Services:
    """DTO protocol service bundle (Design Spec §5.6/§21.2). None = unavailable (503 degradation)."""

    memory_command: MemoryCommandServiceProto | None = None
    memory_query: MemoryQueryServiceProto | None = None
    retrieval: RetrievalQueryServiceProto | None = None
    judgment: JudgmentCommandServiceProto | None = None
    evolution: EvolutionCommandServiceProto | None = None
    deletion: DeletionCommandServiceProto | None = None
    admin: AdminServiceProto | None = None


class ServiceContainer:
    """Dependency container: lazily wires infrastructure adapters and DTO protocol services."""

    def __init__(
        self,
        config: AppConfig,
        *,
        engine: Engine | None = None,
        probe: DbProbe | None = None,
        service_overrides: dict[str, Any] | None = None,
        capability_registry: CapabilityRegistry | None = None,
    ) -> None:
        self.config = config
        self.capability_registry = capability_registry or _registry_with_defaults()
        #: Cross-platform stop signal (Design Spec §3.6): triggered by `agent-memory stop` endpoint/DB flag
        self.stop_signal = StopSignal()
        #: Startup check report (written by serve/worker; read by health checks, Design Spec §18.4)
        self.startup_report: StartupReport | None = None
        self._engine: Engine | None = engine
        self._probe: DbProbe | None = probe
        self._session_factory: sessionmaker[Session] | None = None
        self._overrides = dict(service_overrides or {})
        self._service_cache: dict[str, Any] = {}
        self._infra_cache: dict[str, Any] = {}

    # ------------------------------------------------------------------ #
    # Infrastructure (lazy)
    # ------------------------------------------------------------------ #

    @property
    def data_root(self) -> Path:
        return self.config.resolved_data_root()

    @property
    def engine(self) -> Engine:
        if self._engine is None:
            self._engine = build_engine(
                self.config.database.dsn,
                pool_size=self.config.database.pool_size,
                max_overflow=self.config.database.max_overflow,
            )
        return self._engine

    @property
    def session_factory(self) -> sessionmaker[Session]:
        if self._session_factory is None:
            self._session_factory = build_session_factory(self.engine)
        return self._session_factory

    @property
    def probe(self) -> DbProbe:
        if self._probe is None:
            from agent_memory.api.startup import SqlAlchemyDbProbe

            self._probe = SqlAlchemyDbProbe(self.engine)
        return self._probe

    @property
    def clock(self) -> Clock:
        return self._infra("clock", lambda: SystemClock())

    @property
    def idgen(self) -> IdGeneratorProto:
        return self._infra("idgen", lambda: IdGenerator(self.clock))

    @property
    def artifact_store(self) -> ArtifactStore:
        return self._infra(
            "artifact_store",
            lambda: LocalArtifactStore(self.data_root / "artifacts"),
        )

    @property
    def staging_store(self) -> StagingStore:
        return self._infra("staging_store", lambda: LocalStagingStore(self.data_root))

    @property
    def key_provider(self) -> KeyProvider:
        def _build() -> KeyProvider:
            backend = self.config.security.key_provider_backend
            if backend == "env":
                return EnvKeyProvider(self.data_root)
            if backend == "keyring":
                return KeyringKeyProvider(self.data_root)
            # Hosted backends like kms are not yet implemented (Design Spec §16.4):
            # fall back to local file envelope encryption
            _LOGGER.warning(
                "key provider backend %r is not implemented; falling back to local file envelope encryption",
                backend,
            )
            return FileEnvelopeKeyProvider(self.data_root)

        return self._infra("key_provider", _build)

    @property
    def model_gateway(self) -> ModelGateway:
        return self._infra("model_gateway", lambda: build_model_gateway(self.config.models))

    @property
    def embedding_gateway(self) -> EmbeddingGateway:
        return self._infra("embedding_gateway", lambda: build_embedding_gateway(self.config.models))

    @property
    def lexical_engine(self) -> LexicalEngine:
        return self._infra("lexical_engine", lambda: JiebaLexicalEngine())

    @property
    def ledger_writer(self) -> LedgerWriter | None:
        """Canonical ledger writer (Design Spec §3.5): provided by application layer (cached)."""
        if "ledger_writer" not in self._infra_cache:
            self._infra_cache["ledger_writer"] = self._resolve_ledger_writer()
        return self._infra_cache["ledger_writer"]

    def _infra(self, key: str, factory: Any) -> Any:
        if key not in self._infra_cache:
            self._infra_cache[key] = factory()
        return self._infra_cache[key]

    # ------------------------------------------------------------------ #
    # DTO protocol services (lazy resolution + capability matrix sync)
    # ------------------------------------------------------------------ #

    def service(self, key: str) -> Any | None:
        """Lazily resolve a DTO protocol service; returns None if missing/failed (routes degrade to 503)."""
        if key not in _SERVICE_SPECS:
            raise KeyError(f"Unknown service key: {key!r}")
        if key in self._overrides:
            self._mark_service_capability(key, self._overrides[key])
            return self._overrides[key]
        if key not in self._service_cache:
            self._service_cache[key] = self._resolve_service(key)
            self._mark_service_capability(key, self._service_cache[key])
        return self._service_cache[key]

    def build_services(self) -> Services:
        """Lazily assemble all DTO protocol services (Design Spec §5.6/§21.2)."""
        return Services(
            memory_command=self.service("memory_command"),
            memory_query=self.service("memory_query"),
            retrieval=self.service("retrieval"),
            judgment=self.service("judgment"),
            evolution=self.service("evolution"),
            deletion=self.service("deletion"),
            admin=self.service("admin"),
        )

    def _resolve_service(self, key: str) -> Any | None:
        class_name, factory_name = _SERVICE_SPECS[key]
        module = self._import_services_module()
        if module is None:
            return None
        factory = getattr(module, factory_name, None)
        if callable(factory):
            try:
                return factory(self)
            except Exception as exc:  # Factory failed -> mark capability unavailable and degrade honestly
                _LOGGER.warning("service factory %s failed: %r", factory_name, exc)
                return None
        service_cls = getattr(module, class_name, None)
        if service_cls is None:
            return None
        try:
            return service_cls(self)  # Convention: accept container injection
        except TypeError:
            try:
                return service_cls()
            except Exception as exc:
                _LOGGER.warning("service %s init failed: %r", class_name, exc)
                return None
        except Exception as exc:
            _LOGGER.warning("service %s init failed: %r", class_name, exc)
            return None

    def _import_services_module(self) -> Any | None:
        try:
            return importlib.import_module("agent_memory.application.services")
        except ImportError:
            return None

    def _resolve_ledger_writer(self) -> LedgerWriter | None:
        for module_name in ("agent_memory.application.services", "agent_memory.application.ledger"):
            try:
                module = importlib.import_module(module_name)
            except ImportError:
                continue
            factory = getattr(module, "build_ledger_writer", None)
            if callable(factory):
                try:
                    return factory(self)
                except Exception as exc:
                    _LOGGER.warning("ledger writer factory failed: %r", exc)
                    return None
            writer_cls = getattr(module, "LedgerWriter", None)
            if writer_cls is not None:
                try:
                    return writer_cls(self)
                except Exception as exc:
                    _LOGGER.warning("ledger writer init failed: %r", exc)
                    return None
        return None

    def _mark_service_capability(self, key: str, service: Any | None) -> None:
        """Synchronize capability matrix status (Design Spec §0.4: never fake availability)."""
        name = _SERVICE_CAPABILITIES[key]
        try:
            if service is None:
                self.capability_registry.register(
                    name,
                    CapabilityStatus.UNAVAILABLE,
                    basis=(
                        "Application service module missing or failed to load "
                        "(agent_memory.application.services)"
                    ),
                    degradation_path=_SERVICE_DEGRADED_PATH,
                )
            else:
                self.capability_registry.register(
                    name,
                    CapabilityStatus.UNVERIFIED,
                    basis=_SERVICE_LOADED_BASIS,
                )
        except Exception:  # Capability registration failures must not break the request path
            _LOGGER.warning("capability registration failed for %s", name)

    # ------------------------------------------------------------------ #

    def close(self) -> None:
        """Release connection pools and canonical writer lock connections (Design Spec §3.6)."""
        writer = self._infra_cache.pop("ledger_writer", None)
        if writer is not None and hasattr(writer, "close"):
            try:
                writer.close()
            except Exception:
                _LOGGER.warning("ledger writer close failed", exc_info=True)
        if self._engine is not None:
            self._engine.dispose()


def _registry_with_defaults() -> CapabilityRegistry:
    return registry_from_capabilities(default_capabilities())
