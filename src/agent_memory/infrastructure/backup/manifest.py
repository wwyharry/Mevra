"""BackupManifest (Design Spec §17.4): recoverable backup manifest and self-verification.

A recoverable backup must contain (§17.4): a consistent PostgreSQL logical dump, the
artifact reference list and physical content objects matching the backup watermark,
BackupManifest (schema, extensions, DB minor version, app version, event watermark,
artifact hashes, timestamp, algorithm identities and backends), projection algorithm and
model versions, deletion tombstones and deletion list, DEK destruction status list,
checksum files, and restore instructions.

Self-verification (§17.4):
- Manifest JSON serialization + SHA-256 self-check: `body_sha256` hashes canonical JSON of
  the manifest body and is recomputed on load to catch tampering immediately;
- `files` records SHA-256 for every payload file in the backup directory; `verify_backup_dir`
  recomputes every hash to catch tampering (including `dump.sql`);
- `SHA256SUMS.json` provides a standalone checksum file (including `manifest.json` itself)
  for operator verification.

Projection content may be included or excluded; excluding it must set `requires_rebuild` (§17.4).
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from agent_memory.domain.errors import InvariantViolationError, ValidationError
from agent_memory.platform import fs

#: Manifest format version (bump on schema evolution)
MANIFEST_FORMAT = "backup-manifest-v1"

#: Checksum file format version
CHECKSUM_FORMAT = "backup-checksums-v1"

#: Fixed filenames for manifest and checksums inside a backup directory
MANIFEST_FILENAME = "manifest.json"
CHECKSUM_FILENAME = "SHA256SUMS.json"

#: Lowercase hex SHA-256 regex
_SHA256_RE = re.compile(r"\A[0-9a-f]{64}\Z")

#: Canonical JSON separators (sorted keys + compact layout for cross-platform determinism)
_CANONICAL_SEPARATORS = (",", ":")


def _canonical_json(obj: Any) -> bytes:
    """Canonical JSON encoding: sorted keys, compact separators, UTF-8 for digest stability."""
    text = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=_CANONICAL_SEPARATORS)
    return text.encode("utf-8")


def _check_sha256(value: str, *, context: dict[str, Any]) -> str:
    if not isinstance(value, str) or _SHA256_RE.fullmatch(value) is None:
        raise ValidationError("invalid sha256 hex", context=context)
    return value


@dataclass(frozen=True, slots=True)
class ArtifactHashEntry:
    """Artifact hash manifest entry (Design Spec §17.4: references at backup watermark)."""

    artifact_id: str
    scope_id: str
    sha256: str
    storage_key: str
    size_bytes: int
    event_seq: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ArtifactHashEntry:
        try:
            return cls(
                artifact_id=str(data["artifact_id"]),
                scope_id=str(data["scope_id"]),
                sha256=_check_sha256(
                    str(data["sha256"]), context={"artifact_id": data.get("artifact_id")}
                ),
                storage_key=str(data["storage_key"]),
                size_bytes=int(data["size_bytes"]),
                event_seq=int(data["event_seq"]),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ValidationError("invalid artifact hash entry", context={"data": data}) from exc


@dataclass(frozen=True, slots=True)
class DekStatusEntry:
    """DEK status manifest entry (Design Spec §17.4: which DEKs are destroyed).

    Sourced from `manifests/deks.json` (Design Spec §15.6 envelope encryption);
    `proof_id` is the destruction proof identifier present only when `status == "destroyed"`.
    """

    scope_id: str
    status: str  # "active" | "destroyed"
    destroyed_at: str | None = None
    proof_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DekStatusEntry:
        try:
            status = str(data["status"])
            if status not in ("active", "destroyed"):
                raise ValidationError("invalid DEK status", context={"status": status})
            return cls(
                scope_id=str(data["scope_id"]),
                status=status,
                destroyed_at=(
                    None if data.get("destroyed_at") is None else str(data["destroyed_at"])
                ),
                proof_id=None if data.get("proof_id") is None else str(data["proof_id"]),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ValidationError("invalid DEK status entry", context={"data": data}) from exc


@dataclass(slots=True)
class BackupManifest:
    """Recoverable backup manifest (Design Spec §17.4) with JSON serialization and SHA-256 self-check."""

    created_at: str
    app_version: str
    schema_version: str
    db_server_version: str
    #: Extensions list: {name, version, required_by_payload} (§17.4, §17.6 restore preparation)
    extensions: list[dict[str, Any]]
    event_watermark: int
    ledger_checkpoint: int | None
    artifact_hashes: list[ArtifactHashEntry]
    algorithm_identities: list[dict[str, Any]]
    projection_versions: list[dict[str, Any]]
    tombstones: list[dict[str, Any]]
    deletion_list: list[dict[str, Any]]
    dek_status: list[DekStatusEntry]
    requires_rebuild: bool
    #: Backup payload file list (excluding manifest.json and SHA256SUMS.json)
    files: list[dict[str, Any]] = field(default_factory=list)
    #: Self-verification SHA-256 of the manifest body (computed by `finalize()`)
    body_sha256: str = ""

    # ------------------------------------------------------------------ #
    # Digest and serialization
    # ------------------------------------------------------------------ #
    def body_dict(self) -> dict[str, Any]:
        """Return dict representation of the manifest body (excluding `body_sha256`)."""
        return {
            "format": MANIFEST_FORMAT,
            "created_at": self.created_at,
            "app_version": self.app_version,
            "schema_version": self.schema_version,
            "db_server_version": self.db_server_version,
            "extensions": list(self.extensions),
            "event_watermark": self.event_watermark,
            "ledger_checkpoint": self.ledger_checkpoint,
            "artifact_hashes": [e.to_dict() for e in self.artifact_hashes],
            "algorithm_identities": list(self.algorithm_identities),
            "projection_versions": list(self.projection_versions),
            "tombstones": list(self.tombstones),
            "deletion_list": list(self.deletion_list),
            "dek_status": [e.to_dict() for e in self.dek_status],
            "requires_rebuild": self.requires_rebuild,
            "files": list(self.files),
        }

    def compute_body_sha256(self) -> str:
        """Compute SHA-256 of the canonical JSON manifest body."""
        return hashlib.sha256(_canonical_json(self.body_dict())).hexdigest()

    def finalize(self) -> None:
        """Compute and populate `body_sha256` (must be called before writing to disk)."""
        self.body_sha256 = self.compute_body_sha256()

    def to_json(self) -> bytes:
        """Serialize to JSON (including `body_sha256`; finalizes automatically if unset)."""
        if not self.body_sha256:
            self.finalize()
        doc = self.body_dict()
        doc["body_sha256"] = self.body_sha256
        return json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")

    @classmethod
    def from_json(cls, data: bytes) -> BackupManifest:
        """Deserialize and verify `body_sha256`; detects body tampering immediately (§17.4)."""
        try:
            doc = json.loads(data.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise InvariantViolationError("BackupManifest JSON is corrupted") from exc
        if not isinstance(doc, dict) or doc.get("format") != MANIFEST_FORMAT:
            raise InvariantViolationError(
                "BackupManifest format is incompatible",
                context={"format": doc.get("format") if isinstance(doc, dict) else None},
            )
        try:
            manifest = cls(
                created_at=str(doc["created_at"]),
                app_version=str(doc["app_version"]),
                schema_version=str(doc["schema_version"]),
                db_server_version=str(doc["db_server_version"]),
                extensions=[dict(e) for e in doc["extensions"]],
                event_watermark=int(doc["event_watermark"]),
                ledger_checkpoint=(
                    None if doc["ledger_checkpoint"] is None else int(doc["ledger_checkpoint"])
                ),
                artifact_hashes=[ArtifactHashEntry.from_dict(e) for e in doc["artifact_hashes"]],
                algorithm_identities=[dict(e) for e in doc["algorithm_identities"]],
                projection_versions=[dict(e) for e in doc["projection_versions"]],
                tombstones=[dict(e) for e in doc["tombstones"]],
                deletion_list=[dict(e) for e in doc["deletion_list"]],
                dek_status=[DekStatusEntry.from_dict(e) for e in doc["dek_status"]],
                requires_rebuild=bool(doc["requires_rebuild"]),
                files=[dict(f) for f in doc["files"]],
                body_sha256=str(doc["body_sha256"]),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise InvariantViolationError("BackupManifest has missing or invalid fields") from exc
        expected = manifest.compute_body_sha256()
        if expected != manifest.body_sha256:
            raise InvariantViolationError(
                "BackupManifest self-check failed: body was tampered with",
                context={"expected": expected, "recorded": manifest.body_sha256},
            )
        return manifest

    def write(self, path: Path) -> None:
        """Atomically write manifest file (Design Spec §3.4: same-volume temp + fsync + os.replace)."""
        fs.write_bytes_atomic(path, self.to_json())

    @classmethod
    def load(cls, path: Path) -> BackupManifest:
        return cls.from_json(fs.read_verified(path))

    # ------------------------------------------------------------------ #
    # File verification
    # ------------------------------------------------------------------ #
    def verify_files(self, backup_dir: Path) -> list[str]:
        """Recompute SHA-256 for every entry in `files`; returns list of issues (empty = pass).

        Detects missing files (missing raw material), digest mismatches (tampering),
        and file size mismatches.
        """
        problems: list[str] = []
        for entry in self.files:
            rel = str(entry.get("path", ""))
            expected = str(entry.get("sha256", ""))
            file_path = backup_dir.joinpath(*rel.split("/"))
            if not file_path.is_file():
                problems.append(f"missing file: {rel}")
                continue
            try:
                with fs.closing_path(file_path, "rb") as f:
                    actual, size = fs.stream_sha256(f)
            except OSError as exc:
                problems.append(f"unreadable file: {rel} ({exc})")
                continue
            if actual != expected:
                problems.append(f"hash mismatch: {rel} (expected {expected}, got {actual})")
            if "size_bytes" in entry and int(entry["size_bytes"]) != size:
                problems.append(f"size mismatch: {rel}")
        return problems


def finalize_backup_files(backup_dir: Path) -> list[dict[str, Any]]:
    """Scan backup directory and build payload file manifest (excluding manifest.json and SHA256SUMS.json).

    Uses `/`-separated POSIX relative paths sorted lexicographically for cross-platform digest stability.
    """
    skip = {MANIFEST_FILENAME, CHECKSUM_FILENAME}
    entries: list[dict[str, Any]] = []
    for path in sorted(backup_dir.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(backup_dir).as_posix()
        if rel in skip:
            continue
        with fs.closing_path(path, "rb") as f:
            digest, size = fs.stream_sha256(f)
        entries.append({"path": rel, "sha256": digest, "size_bytes": size})
    return entries


def write_checksum_file(backup_dir: Path, manifest: BackupManifest) -> Path:
    """Write standalone `SHA256SUMS.json` covering payload files and `manifest.json` itself (§17.4)."""
    manifest_path = backup_dir / MANIFEST_FILENAME
    with fs.closing_path(manifest_path, "rb") as f:
        manifest_sha, manifest_size = fs.stream_sha256(f)
    doc = {
        "format": CHECKSUM_FORMAT,
        "files": [*manifest.files, {"path": MANIFEST_FILENAME, "sha256": manifest_sha,
                                   "size_bytes": manifest_size}],
    }
    out = backup_dir / CHECKSUM_FILENAME
    payload = json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")
    fs.write_bytes_atomic(out, payload)
    return out


def verify_backup_dir(backup_dir: Path) -> BackupManifest:
    """Fully verify a backup directory (§17.5 step 7): manifest self-check + all file digests.

    Raises `InvariantViolationError` on any mismatch or missing `manifest.json` so
    tampered/corrupted backups never enter the restore flow.
    """
    backup_dir = Path(backup_dir)
    manifest_path = backup_dir / MANIFEST_FILENAME
    if not manifest_path.is_file():
        raise InvariantViolationError(
            "backup directory is missing manifest.json (missing raw material)",
            context={"backup_dir": str(backup_dir)},
        )
    manifest = BackupManifest.load(manifest_path)
    problems = manifest.verify_files(backup_dir)
    # Checksum file must match manifest payload entries (including manifest.json itself)
    checksum_path = backup_dir / CHECKSUM_FILENAME
    if not checksum_path.is_file():
        problems.append(f"missing checksum file: {CHECKSUM_FILENAME}")
    else:
        try:
            sums = json.loads(fs.read_verified(checksum_path).decode("utf-8"))
            sum_entries = {
                str(e["path"]): str(e["sha256"]) for e in sums.get("files", []) if "path" in e
            }
        except (json.JSONDecodeError, UnicodeDecodeError, KeyError, TypeError) as exc:
            raise InvariantViolationError("SHA256SUMS.json is corrupted") from exc
        for entry in manifest.files:
            rel = str(entry["path"])
            if sum_entries.get(rel) != str(entry["sha256"]):
                problems.append(f"checksum file mismatch: {rel}")
        if MANIFEST_FILENAME in sum_entries:
            with fs.closing_path(manifest_path, "rb") as f:
                actual, _ = fs.stream_sha256(f)
            if sum_entries[MANIFEST_FILENAME] != actual:
                problems.append("checksum file mismatch: manifest.json")
    if problems:
        raise InvariantViolationError(
            "backup directory verification failed",
            context={"problems": problems, "backup_dir": str(backup_dir)},
        )
    return manifest
