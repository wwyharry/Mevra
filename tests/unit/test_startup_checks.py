"""Unit tests for startup checks (Design Spec §17.3 twelve checks, §0.4 capability honesty).

Uses FakeDbProbe and temporary directories to verify that:
- Blocking failures -> `refuse_startup()` returns True;
- Non-blocking failures -> capabilities are marked `unavailable`/`degraded` with explicit
  degradation paths.
Runs without a live database or unfinished implementations of other modules.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from agent_memory.api.startup import (
    CheckResult,
    StartupContext,
    StartupReport,
    run_startup_checks,
)
from agent_memory.config import AppConfig, JobsConfig, ModelsConfig, ObservabilityConfig
from agent_memory.domain.algorithm_identity import (
    LexicalAlgorithmIdentity,
    VectorAlgorithmIdentity,
)
from agent_memory.domain.ports import EmbeddingResult
from agent_memory.infrastructure.adapters.embedding_gateway import SMOKE_SAMPLES
from agent_memory.observability.capability import (
    CapabilityRegistry,
    CapabilityStatus,
    default_capabilities,
    registry_from_capabilities,
)

LEXICAL_IDENTITY = LexicalAlgorithmIdentity.default_gin("jieba-test-v1")
VECTOR_IDENTITY = VectorAlgorithmIdentity(
    embedding_model="fake-embed",
    model_revision="v1",
    dimensions=20,
    normalization_version="l2-v1",
)


class FakeDbProbe:
    """Fake DbProbe implementation with injectable fields."""

    def __init__(self, **overrides: Any) -> None:
        self.version = "19.0"
        self.extensions: set[str] = {"plpgsql"}
        self.head: str | None = "0001"
        self.lock_ok = True
        self.write_ok = True
        self.checkpoints: list[dict[str, Any]] = []
        self.stats: dict[str, int] = {"expired_leases": 0, "dead_jobs": 0}
        self.job_stats_error: Exception | None = None
        for key, value in overrides.items():
            setattr(self, key, value)

    def server_version(self) -> str:
        return self.version

    def available_extensions(self) -> set[str]:
        return set(self.extensions)

    def migration_head(self) -> str | None:
        return self.head

    def try_advisory_lock(self, key: int) -> bool:
        return self.lock_ok

    def release_advisory_lock(self, key: int) -> bool:
        return True

    def has_write_privilege(self) -> bool:
        return self.write_ok

    def projection_checkpoints(self) -> list[dict[str, Any]]:
        return list(self.checkpoints)

    def job_stats(self) -> dict[str, int]:
        if self.job_stats_error is not None:
            raise self.job_stats_error
        return dict(self.stats)

    def ledger_readable(self) -> bool:
        return True

    def canonical_watermark(self) -> int:
        return 0


class FakeLexicalEngine:
    """Fake LexicalEngine with injectable tokens (used to test CJK smoke-check failures)."""

    def __init__(self, tokens: list[str] | None = None) -> None:
        # Tokens matching `_LEXICAL_SMOKE_EXPECTED` for the CJK `jieba` tokenizer smoke test
        self.tokens = tokens if tokens is not None else ["记忆", "检索", "中文", "自检"]

    def tokenizer_version(self) -> str:
        return "jieba-test-v1"

    def normalize(self, text: str) -> str:
        return text.lower()

    def tokenize(self, text: str) -> list[str]:
        return list(self.tokens)

    def to_tsvector_text(self, text: str) -> str:
        return " ".join(self.tokens)

    def build_tsquery(self, text: str) -> str:
        return " & ".join(self.tokens)

    def algorithm_identity(self) -> LexicalAlgorithmIdentity:
        return LEXICAL_IDENTITY


class FakeEmbeddingGateway:
    """Fake EmbeddingGateway assigning cluster vectors for smoke samples (pass or fail).

    `semantic=True`: query and similar share a direction while unrelated is orthogonal -> pass;
    `semantic=False`: all texts share the same direction -> ordering fails -> fail.
    """

    def __init__(self, *, semantic: bool = True, stub: bool = False) -> None:
        self.semantic = semantic
        self.stub = stub
        self._clusters: dict[str, int] = {}
        for i, (query, similar, unrelated) in enumerate(SMOKE_SAMPLES):
            self._clusters[query] = i
            self._clusters[similar] = i
            self._clusters[unrelated] = i + 10

    @property
    def is_stub(self) -> bool:
        return self.stub

    def embed(self, texts: Any) -> list[EmbeddingResult]:
        results: list[EmbeddingResult] = []
        for text in texts:
            cluster = 0 if not self.semantic else self._clusters.get(str(text), 20)
            vector = [0.0] * 20
            vector[cluster % 20] = 1.0
            results.append(
                EmbeddingResult(
                    vector=tuple(vector),
                    embedding_model=VECTOR_IDENTITY.embedding_model,
                    model_revision=VECTOR_IDENTITY.model_revision,
                    dimensions=20,
                    normalization_version=VECTOR_IDENTITY.normalization_version,
                )
            )
        return results

    def identity(self) -> VectorAlgorithmIdentity:
        return VECTOR_IDENTITY


class FakeModelGateway:
    """Fake ModelGateway whose minimal call can succeed or raise."""

    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail

    @property
    def model_identity(self) -> str:
        return "fake-model-v1"

    def extract_structured(self, **kwargs: Any) -> Any:
        raise NotImplementedError

    def summarize(self, **kwargs: Any) -> Any:
        if self.fail:
            raise RuntimeError("model unreachable")
        return {"ok": True}


def make_ctx(
    tmp_path: Path,
    *,
    probe: Any = None,
    config: AppConfig | None = None,
    **kwargs: Any,
) -> StartupContext:
    cfg = config or AppConfig(data_root=tmp_path)
    return StartupContext(
        config=cfg,
        probe=probe if probe is not None else FakeDbProbe(),
        data_root=tmp_path,
        lexical=kwargs.pop("lexical", FakeLexicalEngine()),
        embedding=kwargs.pop("embedding", FakeEmbeddingGateway()),
        model_gateway=kwargs.pop("model_gateway", FakeModelGateway()),
        model_api_key_present=kwargs.pop("model_api_key_present", True),
        **kwargs,
    )


def result_by_name(report: StartupReport, prefix: str) -> CheckResult:
    for r in report.results:
        if r.name.startswith(prefix):
            return r
    raise AssertionError(f"Check not found with prefix: {prefix}")


def registry() -> CapabilityRegistry:
    return registry_from_capabilities(default_capabilities())


# --------------------------------------------------------------------------- #
# Blocking failures -> refuse startup (Design Spec §17.3-12)
# --------------------------------------------------------------------------- #


def test_pg_version_too_old_refuses_startup(tmp_path: Path) -> None:
    ctx = make_ctx(tmp_path, probe=FakeDbProbe(version="14.2"))
    report = run_startup_checks(ctx)
    assert report.refuse_startup()
    assert not result_by_name(report, "PostgreSQL").ok


def test_missing_required_extension_refuses_startup(tmp_path: Path) -> None:
    config = AppConfig(data_root=tmp_path)
    config.database.require_pgvector = True
    ctx = make_ctx(tmp_path, probe=FakeDbProbe(extensions={"plpgsql"}), config=config)
    report = run_startup_checks(ctx)
    assert report.refuse_startup()
    check = result_by_name(report, "PostgreSQL")
    assert not check.ok and check.capability is not None


def test_migration_head_mismatch_refuses_startup(tmp_path: Path) -> None:
    ctx = make_ctx(tmp_path, probe=FakeDbProbe(head="9999-future"))
    report = run_startup_checks(ctx)
    assert report.refuse_startup()
    assert not result_by_name(report, "Schema migration head").ok


def test_migration_head_missing_refuses_startup(tmp_path: Path) -> None:
    ctx = make_ctx(tmp_path, probe=FakeDbProbe(head=None))
    report = run_startup_checks(ctx)
    assert report.refuse_startup()


def test_artifact_root_unwritable_refuses_startup(tmp_path: Path) -> None:
    # Occupying artifacts/tmp with a regular file forces the smoke write to fail
    layout_dir = tmp_path / "artifacts"
    layout_dir.mkdir(parents=True, exist_ok=True)
    (layout_dir / "tmp").write_text("not a dir", encoding="utf-8")
    ctx = make_ctx(tmp_path)
    report = run_startup_checks(ctx)
    assert report.refuse_startup()
    assert not result_by_name(report, "Artifact").ok


def test_projection_identity_mismatch_refuses_startup(tmp_path: Path) -> None:
    checkpoints = [
        {
            "projection_name": "lexical",
            "projection_version": "p1",
            "algorithm_identity_json": {"identity": "lexical:gin:v9:simple:rank=ts_rank_cd"},
            "status": "active",
        }
    ]
    ctx = make_ctx(tmp_path, probe=FakeDbProbe(checkpoints=checkpoints))
    report = run_startup_checks(ctx)
    assert report.refuse_startup()
    check = result_by_name(report, "Projection algorithm identity")
    assert not check.ok
    assert "ALGORITHM_IDENTITY_MISMATCH" in check.detail


def test_lexical_self_check_failure_refuses_startup(tmp_path: Path) -> None:
    ctx = make_ctx(tmp_path, lexical=FakeLexicalEngine(tokens=["cut", "tokens"]))
    report = run_startup_checks(ctx)
    assert report.refuse_startup()
    assert not result_by_name(report, "Lexical retrieval").ok


def test_non_loopback_listen_refuses_startup(tmp_path: Path) -> None:
    config = AppConfig(data_root=tmp_path)
    config.api.host = "0.0.0.0"
    report = run_startup_checks(make_ctx(tmp_path, config=config))
    assert report.refuse_startup()
    assert not result_by_name(report, "Default loopback binding").ok


def test_content_logging_enabled_refuses_startup(tmp_path: Path) -> None:
    config = AppConfig(data_root=tmp_path)
    config.observability = ObservabilityConfig(log_content_disabled=False)
    report = run_startup_checks(make_ctx(tmp_path, config=config))
    assert report.refuse_startup()
    assert not result_by_name(report, "Default loopback binding").ok


def test_incompatible_config_refuses_startup(tmp_path: Path) -> None:
    config = AppConfig(data_root=tmp_path)
    config.jobs = JobsConfig(lease_seconds=60, heartbeat_seconds=50)  # > 1/3 of lease (Design Spec §12.3)
    report = run_startup_checks(make_ctx(tmp_path, config=config))
    assert report.refuse_startup()
    assert not result_by_name(report, "Configuration compatibility").ok


def test_prod_model_missing_key_refuses_startup(tmp_path: Path) -> None:
    config = AppConfig(data_root=tmp_path)
    config.models = ModelsConfig(mode="prod", adapter="openai_compat")
    ctx = make_ctx(tmp_path, config=config, model_api_key_present=False)
    report = run_startup_checks(ctx)
    assert report.refuse_startup()
    check = result_by_name(report, "ModelGateway")
    assert not check.ok
    assert "INV-017" in check.detail


def test_prod_model_minimal_call_failure_refuses_startup(tmp_path: Path) -> None:
    config = AppConfig(data_root=tmp_path)
    config.models = ModelsConfig(mode="prod", adapter="openai_compat")
    ctx = make_ctx(
        tmp_path,
        config=config,
        model_gateway=FakeModelGateway(fail=True),
        model_api_key_present=True,
    )
    report = run_startup_checks(ctx)
    assert report.refuse_startup()
    assert not result_by_name(report, "ModelGateway").ok


# --------------------------------------------------------------------------- #
# Non-blocking failures -> mark unavailable/degraded + degradation path (§0.4)
# --------------------------------------------------------------------------- #


def test_advisory_lock_failure_marks_unavailable_not_refuse(tmp_path: Path) -> None:
    ctx = make_ctx(tmp_path, probe=FakeDbProbe(lock_ok=False))
    report = run_startup_checks(ctx)
    assert not report.refuse_startup()
    check = result_by_name(report, "Advisory lock")
    assert not check.ok and not check.blocking
    reg = registry()
    report.publish(reg)
    cap = reg.get("Canonical event ledger and single writer (advisory lock)")
    assert cap.status is CapabilityStatus.UNAVAILABLE
    assert cap.degradation_path


def test_write_role_failure_marks_unavailable(tmp_path: Path) -> None:
    ctx = make_ctx(tmp_path, probe=FakeDbProbe(write_ok=False))
    report = run_startup_checks(ctx)
    assert not report.refuse_startup()
    assert not result_by_name(report, "Advisory lock").ok


def test_embedding_smoke_failure_marks_unavailable(tmp_path: Path) -> None:
    ctx = make_ctx(tmp_path, embedding=FakeEmbeddingGateway(semantic=False))
    report = run_startup_checks(ctx)
    assert not report.refuse_startup()
    check = result_by_name(report, "Embedding")
    assert not check.ok and not check.blocking
    reg = registry()
    report.publish(reg)
    cap = reg.get("Semantic vector retrieval (real Embedding + pgvector)")
    assert cap.status is CapabilityStatus.UNAVAILABLE
    assert "lexical" in cap.degradation_path.lower()  # Degradation path is explicitly visible


def test_job_stats_failure_marks_degraded(tmp_path: Path) -> None:
    probe = FakeDbProbe(job_stats_error=RuntimeError("ops.jobs unreadable"))
    report = run_startup_checks(make_ctx(tmp_path, probe=probe))
    assert not report.refuse_startup()
    check = result_by_name(report, "Expired leases")
    assert not check.ok and not check.blocking
    reg = registry()
    report.publish(reg)
    cap = reg.get("Job leases, heartbeats, and zombie commit recovery")
    assert cap.status is CapabilityStatus.DEGRADED
    assert cap.degradation_path


def test_backup_directory_failure_marks_unavailable(tmp_path: Path) -> None:
    # Occupying backups with a regular file makes the directory inaccessible
    (tmp_path / "backups").write_text("not a dir", encoding="utf-8")
    report = run_startup_checks(make_ctx(tmp_path))
    assert not report.refuse_startup()
    check = result_by_name(report, "Backup directory")
    assert not check.ok and not check.blocking
    reg = registry()
    report.publish(reg)
    cap = reg.get("Backup and restore (BackupManifest)")
    assert cap.status is CapabilityStatus.UNAVAILABLE


def test_dev_stub_model_marked_visible_not_refuse(tmp_path: Path) -> None:
    config = AppConfig(data_root=tmp_path)
    config.models = ModelsConfig(mode="dev", adapter="deterministic_stub")
    ctx = make_ctx(tmp_path, config=config, model_api_key_present=False)
    report = run_startup_checks(ctx)
    assert not report.refuse_startup()
    check = result_by_name(report, "ModelGateway")
    assert check.ok
    assert "stub" in check.detail  # Explicit dev stub marker (Design Spec §17.3-8)
    reg = registry()
    report.publish(reg)
    cap = reg.get("Model generation (ModelGateway)")
    assert cap.status is CapabilityStatus.UNVERIFIED
    assert "stub" in cap.basis


# --------------------------------------------------------------------------- #
# Happy path: all checks pass + published as unverified (§0.4: never verified without evidence)
# --------------------------------------------------------------------------- #


def test_all_checks_pass_registers_unverified(tmp_path: Path) -> None:
    probe = FakeDbProbe(
        extensions={"plpgsql", "pgvector"},
        checkpoints=[
            {
                "projection_name": "lexical",
                "projection_version": "p1",
                "algorithm_identity_json": {"identity": LEXICAL_IDENTITY.render()},
                "status": "active",
            },
            {
                "projection_name": "vector",
                "projection_version": "p1",
                "algorithm_identity_json": {"identity": VECTOR_IDENTITY.render()},
                "status": "active",
            },
        ],
    )
    report = run_startup_checks(make_ctx(tmp_path, probe=probe))
    assert not report.refuse_startup()
    assert all(r.ok for r in report.results), [r.name for r in report.results if not r.ok]

    reg = registry()
    report.publish(reg)
    for item in reg.all():
        if item.name in (
            "Default lexical retrieval (jieba + simple + GIN)",
            "Semantic vector retrieval (real Embedding + pgvector)",
            "Canonical event ledger and single writer (advisory lock)",
        ):
            assert item.status is CapabilityStatus.UNVERIFIED  # §0.4: never verified without evidence


def test_embedding_gateway_error_marks_unavailable(tmp_path: Path) -> None:
    ctx = make_ctx(tmp_path)
    ctx.embedding = None
    ctx.embedding_error = "Embedding gateway construction failed: missing key"
    report = run_startup_checks(ctx)
    assert not report.refuse_startup()
    check = result_by_name(report, "Embedding")
    assert not check.ok
    assert "missing key" in check.detail


def test_check_exception_marks_blocking_failure(tmp_path: Path) -> None:
    """Unexpected exception in a check -> recorded honestly as a blocking failure (§17.3-12)."""

    class ExplodingProbe(FakeDbProbe):
        def server_version(self) -> str:
            raise RuntimeError("boom")

    report = run_startup_checks(make_ctx(tmp_path, probe=ExplodingProbe()))
    assert report.refuse_startup()


def test_report_render_text_mentions_refusal(tmp_path: Path) -> None:
    report = run_startup_checks(make_ctx(tmp_path, probe=FakeDbProbe(head="bad")))
    text = report.render_text()
    assert "startup refused" in text
    assert report.to_dict()["refuse_startup"] is True
