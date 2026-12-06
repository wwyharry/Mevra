"""Capability registry unit tests (Design Spec §0.4 capability honesty, §17.3 rendering).

Focus:
- Reject marking `verified` without complete three-condition evidence;
- Markdown rendering format (`docs/CAPABILITY_MATRIX.md` headers and status semantics);
- Initial default capability list is strictly `unverified` or `unavailable`.
"""

from __future__ import annotations

import json
from datetime import datetime, UTC

import pytest

from agent_memory.observability.capability import (
    STATUS_SEMANTICS,
    Capability,
    CapabilityEvidence,
    CapabilityHonestyError,
    CapabilityRegistry,
    CapabilityStatus,
    default_capabilities,
    registry_from_capabilities,
)

FULL_EVIDENCE = CapabilityEvidence(
    deploy_reachable="Verified reachable under default compose deployment",
    ci_coverage="Green real-Postgres integration tests on ubuntu/macos/windows",
    acceptance_results="INV-001 results archived in CI run #42",
)


class TestHonestyPrinciple:
    """Capability honesty principle (Design Spec §0.4): verified requires full evidence."""

    def test_verified_without_evidence_rejected(self) -> None:
        registry = CapabilityRegistry()
        with pytest.raises(CapabilityHonestyError):
            registry.register("lexical-retrieval", CapabilityStatus.VERIFIED)

    def test_verified_with_partial_evidence_rejected(self) -> None:
        registry = CapabilityRegistry()
        partial = CapabilityEvidence(
            deploy_reachable="Deployment reachable",
            ci_coverage="",  # Missing real-environment CI coverage
            acceptance_results="INV-001 passed",
        )
        with pytest.raises(CapabilityHonestyError) as excinfo:
            registry.register("lexical-retrieval", CapabilityStatus.VERIFIED, evidence=partial)
        assert "ci_coverage" in str(excinfo.value)

    def test_verified_with_full_evidence_accepted(self) -> None:
        registry = CapabilityRegistry()
        item = registry.register(
            "lexical-retrieval",
            CapabilityStatus.VERIFIED,
            basis="INV-001 passed",
            evidence=FULL_EVIDENCE,
        )
        assert item.status is CapabilityStatus.VERIFIED
        assert registry.get("lexical-retrieval").evidence == FULL_EVIDENCE

    def test_unverified_without_evidence_allowed(self) -> None:
        registry = CapabilityRegistry()
        item = registry.register("memory-formation", CapabilityStatus.UNVERIFIED)
        assert item.status is CapabilityStatus.UNVERIFIED

    def test_degraded_requires_degradation_path(self) -> None:
        registry = CapabilityRegistry()
        with pytest.raises(CapabilityHonestyError):
            registry.register("vector-retrieval", CapabilityStatus.DEGRADED)
        item = registry.register(
            "vector-retrieval",
            CapabilityStatus.DEGRADED,
            degradation_path="Exact cosine scan fallback when pgvector is absent",
        )
        assert item.degradation_path

    def test_unavailable_requires_degradation_path(self) -> None:
        registry = CapabilityRegistry()
        with pytest.raises(CapabilityHonestyError):
            registry.register("bm25-retrieval", CapabilityStatus.UNAVAILABLE)


class TestRendering:
    """Capability matrix rendering to Markdown (`docs/CAPABILITY_MATRIX.md`) and JSON dict."""

    def test_render_markdown_format(self) -> None:
        registry = CapabilityRegistry()
        checked_at = datetime(2026, 11, 28, tzinfo=UTC)
        registry.register(
            "Default lexical retrieval (jieba + simple + GIN)",
            CapabilityStatus.UNVERIFIED,
            basis="M2 deliverable; no multilingual benchmark acceptance evidence yet",
            degradation_path="Block cutover until index is ready",
            checked_at=checked_at,
        )
        md = registry.render_markdown()
        assert md.startswith("# Capability Matrix")
        assert "| Capability | Status | Basis | Degradation Path | Checked At |" in md
        assert "| --- | --- | --- | --- | --- |" in md
        assert "`unverified`" in md
        assert "Default lexical retrieval (jieba + simple + GIN)" in md
        assert "2026-11-28" in md
        # Status semantics (Design Spec §0.4) must be explicitly rendered
        assert "## Status Semantics" in md
        for status in CapabilityStatus:
            assert f"`{status}`" in md

    def test_to_dict_is_json_serializable(self) -> None:
        registry = CapabilityRegistry()
        registry.register("cap-a", CapabilityStatus.UNVERIFIED)
        payload = registry.to_dict()
        parsed = json.loads(json.dumps(payload, ensure_ascii=False))
        assert parsed["capabilities"][0]["name"] == "cap-a"
        assert parsed["capabilities"][0]["status"] == "unverified"
        assert set(parsed["status_semantics"]) == {str(s) for s in CapabilityStatus}

    def test_markdown_rows_sorted_deterministically(self) -> None:
        registry = CapabilityRegistry()
        registry.register("b-cap", CapabilityStatus.UNVERIFIED)
        registry.register("a-cap", CapabilityStatus.UNVERIFIED)
        md = registry.render_markdown()
        assert md.index("a-cap") < md.index("b-cap")


class TestDefaultCapabilities:
    """Initial capability matrix: all unverified/unavailable (Design Spec §0.4)."""

    def test_initial_matrix_all_unverified_or_unavailable(self) -> None:
        items = default_capabilities()
        assert items  # Non-empty
        for item in items:
            assert item.status in (
                CapabilityStatus.UNVERIFIED,
                CapabilityStatus.UNAVAILABLE,
            ), f"{item.name} must not start as {item.status}"
            assert item.evidence is None

    def test_initial_matrix_entry_count(self) -> None:
        assert len(default_capabilities()) == 16

    def test_registry_from_capabilities_roundtrip(self) -> None:
        items = default_capabilities()
        registry = registry_from_capabilities(items)
        assert len(registry.all()) == len(items)
        # to_dict must be directly JSON-serializable (for /admin/consistency)
        json.dumps(registry.to_dict(), ensure_ascii=False)

    def test_status_semantics_cover_all_states(self) -> None:
        assert set(STATUS_SEMANTICS) == set(CapabilityStatus)
        for status, text in STATUS_SEMANTICS.items():
            assert text, f"{status} missing status semantics description"

    def test_capability_to_dict_includes_evidence(self) -> None:
        item = Capability(
            name="cap-x",
            status=CapabilityStatus.VERIFIED,
            evidence=FULL_EVIDENCE,
            checked_at=datetime(2026, 11, 28, tzinfo=UTC),
        )
        data = item.to_dict()
        assert data["evidence"] == FULL_EVIDENCE.to_dict()
        assert data["checked_at"] == "2026-11-28T00:00:00+00:00"
