"""Configuration management (Design Spec §17.2).

Precedence: local environment secrets -> managed config files -> application defaults.
Validates types and outputs a redacted summary of effective settings. Model names must
not be set to bare `latest`.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from agent_memory.platform.paths import resolve_data_root


class DatabaseConfig(BaseModel):
    dsn: str = "postgresql://agent_memory:agent_memory_dev@127.0.0.1:5432/agent_memory_dev"
    pool_size: int = 5
    max_overflow: int = 5
    statement_timeout_ms: int = 10_000
    writer_advisory_key: int = 8_720_043_101  # Fixed advisory lock key (ADR-004)
    require_pgvector: bool = False
    min_major_version: int = 16


class ArtifactConfig(BaseModel):
    max_file_bytes: int = 512 * 1024 * 1024
    allowed_media_types: list[str] = Field(default_factory=lambda: ["*/*"])
    orphan_grace_seconds: int = 3600


class APIConfig(BaseModel):
    host: str = "127.0.0.1"  # Loopback-only by default (local-first)
    port: int = 8760
    max_request_bytes: int = 32 * 1024 * 1024
    read_wait_ms: int = 2_000  # Default read-your-writes wait budget
    default_max_context_items: int = 24
    default_max_tokens: int = 12_000


class ModelsConfig(BaseModel):
    """Model adapter config. Refuses startup without keys in prod (INV-017); dev mode allows stub."""

    mode: str = "dev"  # "prod" | "dev"
    adapter: str = "openai_compat"  # "openai_compat" | "anthropic" | "deterministic_stub"
    model_name: str = "gpt-4.1-mini-2025-04-14"  # Must not be bare "latest"
    api_base: str | None = None
    api_key_env: str = "AGENT_MEMORY_MODEL_API_KEY"
    timeout_seconds: int = 60
    max_retries: int = 2
    daily_token_budget: int = 2_000_000

    #: "auto" (default): use local ONNX model if present -> API if API key is set ->
    #: explicit stub in dev mode; prod refuses startup without a real adapter (ADR-012, INV-017).
    embedding_adapter: str = "auto"  # "auto" | "onnx" | "openai_compat" | "deterministic_stub"
    embedding_model: str = "text-embedding-3-small-2025-01-15"
    embedding_revision: str = "v1"
    embedding_dimensions: int = 1536
    embedding_normalization_version: str = "l2-v1"
    #: Local ONNX model directory (config.json + tokenizer.json + onnx/model_quantized.onnx);
    #: falls back to AGENT_MEMORY_ONNX_MODEL_DIR and repo models/<default>/ when unset
    embedding_onnx_dir: str | None = None
    #: ONNX model identity name (embedding_model algorithm identity); defaults to directory name when unset
    embedding_onnx_model_name: str | None = None

    @field_validator("model_name", "embedding_model")
    @classmethod
    def _not_latest(cls, v: str) -> str:
        if v.strip().lower() == "latest":
            raise ValueError("Model name must not be bare 'latest' (Design Spec §17.2)")
        return v


class ProjectionConfig(BaseModel):
    batch_size: int = 100
    rebuild_concurrency: int = 2
    switch_observation_seconds: int = 3600
    lexical_candidates: int = 80
    vector_candidates: int = 80


class RetrievalConfig(BaseModel):
    rrf_k: int = 60
    lexical_weight: float = 1.0
    vector_weight: float = 1.0
    fusion_candidates_cap: int = 120
    max_candidates: int = 120
    max_context_items: int = 24
    max_tokens: int = 12_000
    max_graph_depth: int = 2
    max_graph_nodes: int = 200
    max_latency_ms: int = 1_500


class JobsConfig(BaseModel):
    lease_seconds: int = 60
    heartbeat_seconds: int = 20  # <= one-third of lease duration (Design Spec Appendix B)
    max_attempts: int = 5
    backoff_base_seconds: int = 2
    backoff_cap_seconds: int = 300
    poll_interval_seconds: float = 1.0
    concurrency_per_type: int = 2

    def validate_heartbeat(self) -> None:
        if self.heartbeat_seconds * 3 > self.lease_seconds:
            raise ValueError(
                "Heartbeat interval must not exceed one-third of lease duration (Design Spec §12.3)"
            )


class EvolutionConfig(BaseModel):
    shadow_concurrency: int = 1
    shadow_storage_limit_bytes: int = 5 * 1024 * 1024 * 1024
    shadow_default_ttl_seconds: int = 7 * 24 * 3600
    daily_proposal_budget_per_scope: int = 50
    daily_shadow_eval_budget_per_scope: int = 10
    max_impact_nodes: int = 500
    max_impact_depth: int = 4


class RetentionConfig(BaseModel):
    trace_retention_days: int = 30
    context_package_retention_days: int = 7
    idempotency_retention_days: int = 14
    job_attempt_retention_days: int = 30
    staging_retention_days: int = 7
    shadow_retention_days: int = 7
    export_retention_days: int = 30
    backup_retention_days: int = 90


class ObservabilityConfig(BaseModel):
    log_level: str = "INFO"
    log_content_disabled: bool = True  # Content logging disabled (Design Spec §18.1)
    metrics_enabled: bool = True


class SecurityConfig(BaseModel):
    encryption_enabled: bool = False
    dek_granularity: str = "scope"  # "scope" | "artifact"; granularity finalized in M4 ADR
    key_provider_backend: str = "keyring"  # "keyring" | "env" (test) | "kms" (service)
    kek_env_var: str = "AGENT_MEMORY_KEK"


class PlatformConfig(BaseModel):
    console_utf8: bool = True


class AppConfig(BaseSettings):
    """Top-level application configuration. Env prefix is `AGENT_MEMORY_`, nested via `__`
    (e.g. `AGENT_MEMORY__DATABASE__DSN`)."""

    model_config = SettingsConfigDict(
        env_prefix="AGENT_MEMORY_",
        env_nested_delimiter="__",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database: DatabaseConfig = Field(default_factory=DatabaseConfig)
    artifact: ArtifactConfig = Field(default_factory=ArtifactConfig)
    api: APIConfig = Field(default_factory=APIConfig)
    models: ModelsConfig = Field(default_factory=ModelsConfig)
    projection: ProjectionConfig = Field(default_factory=ProjectionConfig)
    retrieval: RetrievalConfig = Field(default_factory=RetrievalConfig)
    jobs: JobsConfig = Field(default_factory=JobsConfig)
    evolution: EvolutionConfig = Field(default_factory=EvolutionConfig)
    retention: RetentionConfig = Field(default_factory=RetentionConfig)
    observability: ObservabilityConfig = Field(default_factory=ObservabilityConfig)
    security: SecurityConfig = Field(default_factory=SecurityConfig)
    platform: PlatformConfig = Field(default_factory=PlatformConfig)

    data_root: Path | None = None

    def resolved_data_root(self) -> Path:
        if self.data_root is not None:
            root = self.data_root
        else:
            root = resolve_data_root()
        root.mkdir(parents=True, exist_ok=True)
        return root

    def validate_startup(self) -> None:
        """Incompatible configuration must reject startup rather than silently degrading
        (Design Spec §17.3-12)."""
        self.jobs.validate_heartbeat()
        if self.models.mode == "prod" and self.models.adapter == "deterministic_stub":
            raise ValueError("deterministic_stub model adapter is forbidden in prod mode (INV-017)")
        if self.models.mode == "prod" and self.models.embedding_adapter == "deterministic_stub":
            raise ValueError("local_hash/stub embedding adapter is forbidden in prod mode (ADR-012)")

    def redacted_summary(self) -> dict[str, Any]:
        """Redacted summary of effective configuration (contains no secrets)."""
        data = self.model_dump(mode="json")
        data["database"]["dsn"] = _redact_dsn(self.database.dsn)
        data["models"]["api_key_env"] = self.models.api_key_env  # Env var name only
        return data


def _redact_dsn(dsn: str) -> str:
    if "@" in dsn and "://" in dsn:
        scheme, rest = dsn.split("://", 1)
        creds, host = rest.rsplit("@", 1)
        user = creds.split(":", 1)[0]
        return f"{scheme}://{user}:***@{host}"
    return dsn


def load_config() -> AppConfig:
    cfg = AppConfig()
    cfg.validate_startup()
    return cfg
