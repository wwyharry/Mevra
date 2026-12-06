"""SnapshotManifest (Design Spec §14.2): immutable shadow manifest.

Fields correspond one-to-one with §14.2 JSON. The manifest hash binds evaluation results:
any change to a semantically relevant component requires a new shadow or an explicit new
evaluation rather than reusing prior passing verdicts.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Any

from agent_memory.application.events import canonical_json
from agent_memory.domain.enums import ShadowMode
from agent_memory.domain.value_objects import sha256_hex

#: Manifest version (must bump whenever schema fields change)
MANIFEST_VERSION = "snapshot-manifest-v1"


@dataclass(frozen=True, slots=True)
class SnapshotManifest:
    """Shadow snapshot manifest (fields per Design Spec §14.2)."""

    shadow_id: str
    purpose: str
    shadow_mode: ShadowMode
    source_schema_version: str
    #: historical_replay (historical as-of) | current_state (current-state shadow)
    snapshot_mode: str
    knowledge_seq: int
    knowledge_as_of: datetime
    world_as_of: datetime | None
    baseline_seq: int
    artifact_manifest_hash: str
    candidate_hash: str
    agent_identity: str
    model_identities: dict[str, str] = field(default_factory=dict)
    prompt_versions: dict[str, str] = field(default_factory=dict)
    projection_versions: dict[str, str] = field(default_factory=dict)
    algorithm_identities: dict[str, str] = field(default_factory=dict)
    tokenizer_versions: dict[str, str] = field(default_factory=dict)
    tool_versions: dict[str, str] = field(default_factory=dict)
    dataset_versions: dict[str, str] = field(default_factory=dict)
    normalization_versions: dict[str, str] = field(default_factory=dict)
    created_at: datetime | None = None
    #: No-hindsight replay vs. hindsight study (§14.1); hindsight results cannot pose as no-hindsight
    hindsight: bool = False
    #: Conclusion ceiling restriction marker for S3 mode (§14.1)
    conclusion_ceiling: str = ""

    def to_json(self) -> dict[str, Any]:
        data = asdict(self)
        data["shadow_mode"] = self.shadow_mode.value
        for key in ("knowledge_as_of", "world_as_of", "created_at"):
            value = data[key]
            data[key] = value.isoformat() if isinstance(value, datetime) else value
        data["manifest_version"] = MANIFEST_VERSION
        return data

    @property
    def manifest_hash(self) -> str:
        """Return the manifest hash binding evaluation results (evaluation records must cite it)."""
        return sha256_hex(canonical_json(self.to_json()))

    @classmethod
    def from_json(cls, data: dict[str, Any]) -> SnapshotManifest:
        def _parse(value: Any) -> datetime | None:
            if value is None or isinstance(value, datetime):
                return value
            return datetime.fromisoformat(value)

        return cls(
            shadow_id=str(data["shadow_id"]),
            purpose=str(data["purpose"]),
            shadow_mode=ShadowMode.safe_parse(data["shadow_mode"]),
            source_schema_version=str(data["source_schema_version"]),
            snapshot_mode=str(data["snapshot_mode"]),
            knowledge_seq=int(data["knowledge_seq"]),
            knowledge_as_of=_parse(data["knowledge_as_of"]),
            world_as_of=_parse(data.get("world_as_of")),
            baseline_seq=int(data["baseline_seq"]),
            artifact_manifest_hash=str(data["artifact_manifest_hash"]),
            candidate_hash=str(data["candidate_hash"]),
            agent_identity=str(data["agent_identity"]),
            model_identities=dict(data.get("model_identities") or {}),
            prompt_versions=dict(data.get("prompt_versions") or {}),
            projection_versions=dict(data.get("projection_versions") or {}),
            algorithm_identities=dict(data.get("algorithm_identities") or {}),
            tokenizer_versions=dict(data.get("tokenizer_versions") or {}),
            tool_versions=dict(data.get("tool_versions") or {}),
            dataset_versions=dict(data.get("dataset_versions") or {}),
            normalization_versions=dict(data.get("normalization_versions") or {}),
            created_at=_parse(data.get("created_at")),
            hindsight=bool(data.get("hindsight", False)),
            conclusion_ceiling=str(data.get("conclusion_ceiling", "")),
        )


def conclusion_ceiling_for(mode: ShadowMode) -> str:
    """Return the conclusion ceiling supported by each shadow mode (Design Spec §14.1 table)."""
    return {
        ShadowMode.S1_INSTANCE: "R0-R4 with adversarial sets",
        ShadowMode.S2_DATABASE: "R0-R3 with adversarial sets",
        ShadowMode.S3_SCHEMA: "R0-R2 only; adversarial sets and R3+ conclusions forbidden",
    }[mode]


__all__ = ["MANIFEST_VERSION", "SnapshotManifest", "conclusion_ceiling_for"]
