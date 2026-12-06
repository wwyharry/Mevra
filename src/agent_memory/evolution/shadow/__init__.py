"""Shadow subsystem (Design Spec §14).

- `manager`: three-tier shadows (§14.1) — S2 same-instance isolated database by default;
  falls back to S3 schema-level shadow with restricted conclusion ceiling when CREATEDB
  is unavailable; handles creation, import, destruction, and deletion propagation (§14.5);
- `replay`: historical as-of shadows are always constructed via event replay (§14.1:
  copying the latest DB and masking future rows via query filters is prohibited);
- `manifest`: immutable `SnapshotManifest` (§14.2) whose hash binds evaluation results.
"""

from __future__ import annotations

__all__ = ["manager", "manifest", "replay"]
