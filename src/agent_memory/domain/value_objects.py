"""Value objects: text normalization, `subject_key`, content hashing, and valid time ranges (Design Spec
§5.1, §8.3).
"""

from __future__ import annotations

import hashlib
import re
import unicodedata
from dataclasses import dataclass
from datetime import datetime, timezone

#: `subject_key` normalization rule version; rule changes require a version bump and migration
SUBJECT_KEY_VERSION = "subject-key-v1"

#: Common alias table version (extensible via project config; models may only propose aliases, never
#: decide identity)
ALIAS_TABLE_VERSION = "alias-table-v1"

_WS_RE = re.compile(r"\s+")
# CJK fullwidth punctuation + ASCII punctuation + whitespace
_PUNCT_RE = re.compile(r"[\uff0c\u3002\u3001\uff1b\uff1a\uff1f\uff01,.;:?!\s]+")


def sha256_hex(data: bytes | str) -> str:
    """Lowercase hex SHA-256 digest (Design Spec §5.1)."""
    if isinstance(data, str):
        data = data.encode("utf-8")
    return hashlib.sha256(data).hexdigest()


def normalize_text(text: str) -> str:
    """General text normalization: Unicode NFKC + lowercase + whitespace collapse (raw and normalized
    text stored separately).
    """
    t = unicodedata.normalize("NFKC", text)
    t = t.lower()
    t = _WS_RE.sub(" ", t).strip()
    return t


def subject_key_normalize(
    raw: str,
    *,
    alias_map: dict[str, str] | None = None,
) -> tuple[str, bool]:
    """Deterministic application-layer normalization producing a candidate stable key (Design Spec §8.3).

    Returns `(subject_key, alias_applied)`. When identity resolution is uncertain, the caller
    generates a new identity and marks `identity_unresolved`; models may only propose aliases and
    merge candidates, never determine identity equivalence.
    """
    t = unicodedata.normalize("NFKC", raw)
    t = t.lower().strip()
    t = _PUNCT_RE.sub("_", t)
    t = _WS_RE.sub("_", t)
    t = t.strip("_")
    if not t:
        t = "_empty_"
    alias_applied = False
    if alias_map:
        mapped = alias_map.get(t)
        if mapped is not None:
            t = mapped
            alias_applied = True
    return t, alias_applied


def content_hash(normalized_text: str) -> str:
    """Normalized content hash (callers record the bound normalization rule version)."""
    return sha256_hex(normalized_text)


@dataclass(frozen=True, slots=True)
class ValidRange:
    """Valid time range `tstzrange`, half-open `[lower, upper)` with `None` bounds as unbounded (Design
    Spec §5.1).
    """

    lower: datetime | None = None
    upper: datetime | None = None

    def __post_init__(self) -> None:
        for bound in (self.lower, self.upper):
            if bound is not None and bound.tzinfo is None:
                raise ValueError("valid_range bounds must be tz-aware UTC")
        if self.lower is not None and self.upper is not None and self.lower >= self.upper:
            raise ValueError("valid_range must be non-empty [lower, upper)")

    def contains(self, t: datetime) -> bool:
        if t.tzinfo is None:
            raise ValueError("query time must be tz-aware")
        if self.lower is not None and t < self.lower:
            return False
        if self.upper is not None and t >= self.upper:
            return False
        return True

    def to_json(self) -> dict[str, str | None]:
        """Serialize valid range (Design Spec §5.1): normalize via `astimezone(UTC)` before `isoformat`.

        The same instant represented in +08:00 and UTC must serialize identically so idempotency
        comparisons do not misclassify offset differences as semantic changes (Design Spec §6.5:
        no new version without material semantic change).
        """

        def _utc(value: datetime | None) -> str | None:
            return value.astimezone(timezone.utc).isoformat() if value else None

        return {"lower": _utc(self.lower), "upper": _utc(self.upper)}

    @classmethod
    def unbounded(cls) -> ValidRange:
        return cls()

    @classmethod
    def from_json(cls, data: dict[str, str | None]) -> ValidRange:
        def _parse(v: str | None) -> datetime | None:
            if v is None:
                return None
            dt = datetime.fromisoformat(v)
            return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)

        return cls(lower=_parse(data.get("lower")), upper=_parse(data.get("upper")))
