"""Capability registry and capability matrix rendering (Design Spec §0.4, §17.3).

Capability honesty principle (Design Spec §0.4): a capability may be marked `verified`
only when all three conditions hold simultaneously:

1. Reachable in the default deployment topology (not just an unused code path);
2. Covered in CI against a real environment (not mocks);
3. Passing acceptance test cases with preserved evidence.

Registering `verified` requires complete `CapabilityEvidence`; otherwise registration is
rejected. Capabilities failing these criteria must be marked `unverified` or `unavailable`,
with degradation paths explicitly visible.
"""

from __future__ import annotations

import enum
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, UTC


class CapabilityStatus(enum.StrEnum):
    """Capability status (Design Spec §17.3: verified / unverified / unavailable / degraded)."""

    VERIFIED = "verified"
    UNVERIFIED = "unverified"
    UNAVAILABLE = "unavailable"
    DEGRADED = "degraded"


#: Status semantics rendered into the capability matrix header (Design Spec §0.4)
STATUS_SEMANTICS: dict[CapabilityStatus, str] = {
    CapabilityStatus.VERIFIED: (
        "Verified: reachable in default deployment + real-environment CI coverage + "
        "preserved acceptance results (all three conditions met, Design Spec §0.4)"
    ),
    CapabilityStatus.UNVERIFIED: (
        "Unverified: implemented in code but does not yet meet all three verification conditions; "
        "must not be claimed as supported"
    ),
    CapabilityStatus.UNAVAILABLE: (
        "Unavailable: absent or uninstalled in default deployment; degradation path must be explicit"
    ),
    CapabilityStatus.DEGRADED: (
        "Degraded: operational in a reduced mode; degradation path must be explicitly visible"
    ),
}


class CapabilityHonestyError(ValueError):
    """Raised when a registration violates capability honesty (Design Spec §0.4)."""


@dataclass(frozen=True)
class CapabilityEvidence:
    """Three-condition evidence required for `verified` status (Design Spec §0.4)."""

    #: Proof that the capability is reachable in the default deployment topology
    deploy_reachable: str
    #: Proof of real-environment (non-mock) CI coverage
    ci_coverage: str
    #: Location of preserved acceptance test results
    acceptance_results: str

    def is_complete(self) -> bool:
        """Return whether all three evidence fields are non-empty."""
        return bool(
            self.deploy_reachable.strip()
            and self.ci_coverage.strip()
            and self.acceptance_results.strip()
        )

    def missing(self) -> list[str]:
        """Return names of missing evidence fields."""
        missing: list[str] = []
        if not self.deploy_reachable.strip():
            missing.append("deploy_reachable")
        if not self.ci_coverage.strip():
            missing.append("ci_coverage")
        if not self.acceptance_results.strip():
            missing.append("acceptance_results")
        return missing

    def to_dict(self) -> dict[str, str]:
        return {
            "deploy_reachable": self.deploy_reachable,
            "ci_coverage": self.ci_coverage,
            "acceptance_results": self.acceptance_results,
        }


@dataclass(frozen=True)
class Capability:
    """Single capability record (Design Spec §17.3 / §0.4).

    Tracks name, status, basis, degradation path, and check time.
    """

    name: str
    status: CapabilityStatus
    basis: str = ""
    degradation_path: str = ""
    checked_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    evidence: CapabilityEvidence | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "name": self.name,
            "status": str(self.status),
            "basis": self.basis,
            "degradation_path": self.degradation_path,
            "checked_at": self.checked_at.isoformat(),
            "evidence": None if self.evidence is None else self.evidence.to_dict(),
        }


def _validate_honesty(
    name: str,
    status: CapabilityStatus,
    degradation_path: str,
    evidence: CapabilityEvidence | None,
) -> None:
    """Validate capability honesty rules before registration (Design Spec §0.4)."""
    if status is CapabilityStatus.VERIFIED:
        if evidence is None:
            raise CapabilityHonestyError(
                f"capability {name!r} marked verified requires evidence (Design Spec §0.4 three conditions)"
            )
        if not evidence.is_complete():
            raise CapabilityHonestyError(
                f"capability {name!r} has incomplete verified evidence, missing: {evidence.missing()}"
            )
    if status in (CapabilityStatus.DEGRADED, CapabilityStatus.UNAVAILABLE):
        if not degradation_path.strip():
            raise CapabilityHonestyError(
                f"capability {name!r} marked {status} requires an explicit "
                "degradation_path (Design Spec §0.4)"
            )


class CapabilityRegistry:
    """Capability registry supporting registration, lookup, Markdown rendering, and JSON export.

    Feeds `/admin/consistency` and `docs/CAPABILITY_MATRIX.md`.
    """

    def __init__(self) -> None:
        self._items: dict[str, Capability] = {}

    def register(
        self,
        name: str,
        status: CapabilityStatus | str,
        *,
        basis: str = "",
        degradation_path: str = "",
        checked_at: datetime | None = None,
        evidence: CapabilityEvidence | None = None,
    ) -> Capability:
        """Register (or overwrite) a capability; raises `CapabilityHonestyError` on policy violation."""
        if not name.strip():
            raise ValueError("capability name must not be empty")
        status = CapabilityStatus(status)
        _validate_honesty(name, status, degradation_path, evidence)
        item = Capability(
            name=name,
            status=status,
            basis=basis,
            degradation_path=degradation_path,
            checked_at=checked_at if checked_at is not None else datetime.now(UTC),
            evidence=evidence,
        )
        self._items[name] = item
        return item

    def get(self, name: str) -> Capability:
        try:
            return self._items[name]
        except KeyError:
            raise KeyError(f"unregistered capability: {name!r}") from None

    def all(self) -> list[Capability]:
        """Return all capabilities sorted by name for deterministic rendering."""
        return [self._items[k] for k in sorted(self._items)]

    def to_dict(self) -> dict[str, object]:
        """Return JSON-serializable dict for `/admin/consistency`."""
        return {
            "generated_at": datetime.now(UTC).isoformat(),
            "status_semantics": {str(k): v for k, v in STATUS_SEMANTICS.items()},
            "capabilities": [item.to_dict() for item in self.all()],
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False)

    def render_markdown(self) -> str:
        """Render `docs/CAPABILITY_MATRIX.md` format (header + status semantics + table)."""
        lines: list[str] = [
            "# Capability Matrix",
            "",
            "> Generated by `CapabilityRegistry.render_markdown()`; startup check results are published here",
            (
                "> and synchronized to `/admin/consistency` (Design Spec §17.3). "
                "See Design Spec §0.4 for capability honesty."
            ),
            "",
            "## Status Semantics",
            "",
        ]
        for status in (
            CapabilityStatus.VERIFIED,
            CapabilityStatus.UNVERIFIED,
            CapabilityStatus.UNAVAILABLE,
            CapabilityStatus.DEGRADED,
        ):
            lines.append(f"- `{status}`: {STATUS_SEMANTICS[status]}")
        lines += [
            "",
            "## Capabilities",
            "",
            "| Capability | Status | Basis | Degradation Path | Checked At |",
            "| --- | --- | --- | --- | --- |",
        ]
        for item in self.all():
            lines.append(
                f"| {item.name} | `{item.status}` | {item.basis} | "
                f"{item.degradation_path} | {item.checked_at.date().isoformat()} |"
            )
        lines.append("")
        return "\n".join(lines)


@dataclass(frozen=True)
class _DefaultCapabilitySpec:
    name: str
    status: CapabilityStatus
    basis: str
    degradation_path: str


#: Initial capability list: all unverified/unavailable in M0
#: (Design Spec §0.4: never verified without evidence).
#: Entries map to the 7 core loops (§1.1), retrieval (§10), shadow/deletion (§14/§15), and ops/backup (§17).
_DEFAULT_CAPABILITY_SPECS: tuple[_DefaultCapabilitySpec, ...] = (
    _DefaultCapabilitySpec(
        "Canonical event ledger and single-writer advisory lock",
        CapabilityStatus.UNVERIFIED,
        "M0 implementation in progress; no CI or acceptance evidence yet (Design Spec §0.4)",
        "No degradation promise: reject writes explicitly when unavailable",
    ),
    _DefaultCapabilitySpec(
        "Idempotent canonical commands and event sequencing",
        CapabilityStatus.UNVERIFIED,
        "M0 implementation in progress; no CI or acceptance evidence yet (Design Spec §0.4)",
        "No degradation promise: reject writes when duplicate detection is unavailable",
    ),
    _DefaultCapabilitySpec(
        "Experience capture (Artifact / Observation)",
        CapabilityStatus.UNVERIFIED,
        "M0 implementation in progress; no CI or acceptance evidence yet (Design Spec §0.4)",
        "No degradation promise: fail explicitly on capture error, never drop silently",
    ),
    _DefaultCapabilitySpec(
        "Memory formation (Claim / EvidenceLink / Belief aggregation)",
        CapabilityStatus.UNVERIFIED,
        "M1 deliverable; no CI or acceptance evidence yet (Design Spec §0.4)",
        "No degradation promise: keep unknown/contested when belief aggregation is unavailable",
    ),
    _DefaultCapabilitySpec(
        "Task retrieval (ContextPackage / RetrievalTrace)",
        CapabilityStatus.UNVERIFIED,
        "M2 deliverable; no CI or acceptance evidence yet (Design Spec §0.4)",
        "No degradation promise: return PROJECTION_NOT_READY explicitly when unavailable",
    ),
    _DefaultCapabilitySpec(
        "Default lexical retrieval (jieba + simple + GIN)",
        CapabilityStatus.UNVERIFIED,
        "M2 deliverable; no multilingual benchmark acceptance evidence yet (Design Spec §0.4)",
        "No degradation promise: block cutover until index is ready (INV-019)",
    ),
    _DefaultCapabilitySpec(
        "BM25 enhanced retrieval (pg_textsearch + CJK text config)",
        CapabilityStatus.UNAVAILABLE,
        "pg_textsearch/zhparser not installed in default deployment (Design Spec §3.8)",
        "Fall back to default lexical retrieval (jieba + simple + GIN) with distinct algorithm identity",
    ),
    _DefaultCapabilitySpec(
        "Semantic vector retrieval (real Embedding + pgvector)",
        CapabilityStatus.UNVERIFIED,
        "M2 deliverable; no INV-023 smoke acceptance evidence yet (Design Spec §0.4)",
        (
            "Fall back to exact cosine scan with explicit degraded flag when pgvector is absent "
            "(Design Spec §3.8)"
        ),
    ),
    _DefaultCapabilitySpec(
        "Verification revision and three-layer attribution",
        CapabilityStatus.UNVERIFIED,
        "M3 deliverable; no CI or acceptance evidence yet (Design Spec §0.4)",
        (
            "No degradation promise: preserve contested/unknown when ground truth is undecidable "
            "(Design Spec §18.5)"
        ),
    ),
    _DefaultCapabilitySpec(
        "Minimal evolution proposal loop",
        CapabilityStatus.UNVERIFIED,
        "M4 deliverable; no CI or acceptance evidence yet (Design Spec §0.4)",
        (
            "No degradation promise: block high-impact approvals when counter-evidence/impact is "
            "incomplete (Design Spec §18.5)"
        ),
    ),
    _DefaultCapabilitySpec(
        "Shadow evaluation (S1/S2/S3 isolation tiers)",
        CapabilityStatus.UNVERIFIED,
        "M5 deliverable; no CI or acceptance evidence yet (Design Spec §0.4)",
        "Degraded shadow (S3) must never support R3+ conclusions (Design Spec §14.1)",
    ),
    _DefaultCapabilitySpec(
        "Authorized deletion and crypto-shredding",
        CapabilityStatus.UNVERIFIED,
        "M4 deliverable; no INV-010/020 acceptance evidence yet (Design Spec §0.4)",
        "No degradation promise: halt related automation if online residue is non-zero (Design Spec §22.5)",
    ),
    _DefaultCapabilitySpec(
        "Backup and restore (BackupManifest)",
        CapabilityStatus.UNVERIFIED,
        "M0 workflow runnable; no restore drill acceptance evidence yet (Design Spec §0.4)",
        "No degradation promise: report backup unavailability explicitly at startup (Design Spec §17.3-10)",
    ),
    _DefaultCapabilitySpec(
        "Job leases, heartbeats, and zombie commit recovery",
        CapabilityStatus.UNVERIFIED,
        "M0 implementation in progress; no fault-injection acceptance evidence yet (Design Spec §0.4)",
        "No degradation promise: reject stale fenced commits and increment metrics (INV-014)",
    ),
    _DefaultCapabilitySpec(
        "Cross-platform parity (Windows / macOS / Linux)",
        CapabilityStatus.UNVERIFIED,
        "Three-platform CI is not yet all green (Design Spec §0.4)",
        "No degradation promise: failure on any platform blocks merge (Design Spec §3.10)",
    ),
    _DefaultCapabilitySpec(
        "Observability (logging / metrics / health checks)",
        CapabilityStatus.UNVERIFIED,
        "M0 baseline implementation; no CI or acceptance evidence yet (Design Spec §0.4)",
        "No degradation promise: logging failures must not disrupt business transactions",
    ),
)


def default_capabilities(
    checked_at: datetime | None = None,
    extra: Iterable[Capability] = (),
) -> list[Capability]:
    """Generate the initial capability list (all unverified/unavailable).

    Optionally extends the list with startup probe results. Startup checks
    (Design Spec §17.3) re-register verified/degraded items with complete evidence.
    """
    when = checked_at if checked_at is not None else datetime.now(UTC)
    items = [
        Capability(
            name=spec.name,
            status=spec.status,
            basis=spec.basis,
            degradation_path=spec.degradation_path,
            checked_at=when,
            evidence=None,
        )
        for spec in _DEFAULT_CAPABILITY_SPECS
    ]
    items.extend(extra)
    return items


def registry_from_capabilities(
    capabilities: Iterable[Capability] | Mapping[str, Capability],
) -> CapabilityRegistry:
    """Build a registry from existing Capability instances (skips honesty checks; items are pre-validated)."""
    registry = CapabilityRegistry()
    items = capabilities.values() if isinstance(capabilities, Mapping) else capabilities
    for item in items:
        registry._items[item.name] = item
    return registry
