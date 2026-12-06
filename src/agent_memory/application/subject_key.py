"""`subject_key` normalization service (Design Spec §8.3, M1 deliverable).

Application-layer deterministic normalization producing candidate stable keys
(delegating to `domain.value_objects.subject_key_normalize`):

- The alias table is loaded from a configuration dictionary (`alias_map`) and
  tagged with `alias_table_version`;
- **Models may only propose aliases and merge candidates; they cannot decide
  identity equivalence** (§8.3): `propose_alias` only emits a proposal record,
  and identity merges must go through evolution merge proposals;
- When equivalence is uncertain, a new identity is generated and flagged with
  `identity_unresolved` for handling via merge proposals in the evolution
  workflow; accompanying disambiguation corpora cover same-subject synonyms,
  distinct-subject homonyms, and similar claims across different times/scopes.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from agent_memory.domain.value_objects import (
    ALIAS_TABLE_VERSION,
    SUBJECT_KEY_VERSION,
    subject_key_normalize,
)


@dataclass(frozen=True, slots=True)
class SubjectKeyResult:
    """Result of resolving a single `subject_key`."""

    #: Candidate stable key (a fresh identity key with identity_unresolved=True when uncertain)
    subject_key: str
    #: Whether an alias table entry matched (a match does not imply confirmed identity merge)
    alias_applied: bool
    #: Uncertain equivalence flag: routes to needs_review / merge proposal workflow (§8.3)
    identity_unresolved: bool
    #: Normalization and alias table versions (rule changes require version bump and migration)
    subject_key_version: str = SUBJECT_KEY_VERSION
    alias_table_version: str = ALIAS_TABLE_VERSION


class SubjectKeyService:
    """`subject_key` normalization service (Design Spec §8.3, M1 deliverable).

    `alias_map` is a configured dictionary mapping normalized raw forms to
    canonical stable keys. Model-proposed aliases never enter this table
    directly; they require approval through an evolution merge proposal.
    """

    def __init__(
        self,
        *,
        alias_map: dict[str, str] | None = None,
        alias_table_version: str = ALIAS_TABLE_VERSION,
    ) -> None:
        self._alias_map: dict[str, str] = dict(alias_map or {})
        self._alias_table_version = alias_table_version

    @classmethod
    def from_config_dict(cls, data: dict[str, Any]) -> SubjectKeyService:
        """Load the alias table from a config dict (§17.2 precedence: local secret -> config -> defaults)."""
        aliases = data.get("aliases") or data.get("alias_map") or {}
        version = str(data.get("alias_table_version") or ALIAS_TABLE_VERSION)
        return cls(
            alias_map={str(k): str(v) for k, v in aliases.items()},
            alias_table_version=version,
        )

    def resolve(self, raw: str) -> SubjectKeyResult:
        """Deterministically resolve a candidate stable key (Design Spec §8.3).

        Uncertain cases (undecidable equivalence) set `identity_unresolved` and
        produce a new identity:
        - Raw subject is empty or punctuation-only, yielding no stable key;
        - Alias target is empty or itself non-normalizable.
        """
        key, alias_applied = subject_key_normalize(raw, alias_map=self._alias_map)
        unresolved = False
        if key == "_empty_":
            unresolved = True
        elif alias_applied and subject_key_normalize(key)[0] == "_empty_":
            # Alias target must itself be normalizable (empty/punctuation-only -> unresolved)
            unresolved = True
        return SubjectKeyResult(
            subject_key=key,
            alias_applied=alias_applied,
            identity_unresolved=unresolved,
            alias_table_version=self._alias_table_version,
        )

    def propose_alias(
        self, raw: str, *, proposed_canonical: str, rationale: str = ""
    ) -> dict[str, Any]:
        """Models/tools may only **propose** aliases (§8.3): emit a suggestion without altering resolution.

        Proposals require approval through an evolution merge proposal before
        entering the alias table; this method performs no state mutation.
        """
        return {
            "kind": "alias_proposal",
            "raw": raw,
            "proposed_canonical": proposed_canonical,
            "rationale": rationale,
            "resolved_subject_key": self.resolve(raw).subject_key,
            "alias_table_version": self._alias_table_version,
            "accepted": False,
        }


__all__ = ["SubjectKeyResult", "SubjectKeyService"]
