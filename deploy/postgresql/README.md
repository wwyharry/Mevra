# PostgreSQL Installation Modes (Design Spec §3.9)

The application is agnostic to the PostgreSQL deployment mode; startup checks (Design Spec §17.3)
verify version and capabilities: PostgreSQL major version >= 16 (18 recommended, ADR-002), with
required extensions governed by the capability matrix (Design Spec §0.4).

Three supported installation modes:

## 1. Container (Any Platform with Docker Desktop or Podman)

- Uses `deploy/compose.yaml` from the repository root.
- The default image `pgvector/pgvector:pg17` **includes pgvector only**.
- **BM25 variant uses a separate tag** (self-managed image with `pg_textsearch` / `zhparser`, see
  Design Spec §3.8): these extensions are not installed by default, and the enhanced BM25 path must
  not be claimed until accepted (Design Spec §0.4, §10.4).
- Data persists in the named volume `agent_memory_pgdata`; backup targets should reside on a
  separate physical medium (Design Spec §17.1).

```sh
docker compose -f deploy/compose.yaml up -d
```

## 2. Native Installation (macOS / Linux / Windows)

- macOS: Homebrew (`brew install postgresql@17`).
- Linux: distro package manager (e.g., `apt install postgresql-17` / `dnf install postgresql-server`).
- Windows: official installer or portable zip (CI uses portable zip to initialize a temporary data
  directory, Design Spec §3.10).
- Initialization (creating databases, roles, running migrations, and capability self-checks) is
  performed by **Python-implemented initialization commands** (`agent-memory` CLI); no bash-only
  scripts are provided (Design Spec §3.9, §3.11).
- Extensions: `pgvector` is recommended; `pg_textsearch` / `zhparser` are not installed (optional
  BM25 variant only, Design Spec §3.8).

## 3. Managed PostgreSQL (Service Deployment Phase)

- Suitable for environments where self-hosting is not possible (cloud RDS, Neon, etc.).
- The default capability matrix automatically degrades to "GIN lexical search + pgvector (if
  available)".
- Shadow evaluation follows the three-tier strategy in Design Spec §14 (isolated instance / isolated
  database / isolated schema, constrained by managed service privileges).
- `shared_preload_libraries` is typically inaccessible, so the BM25 variant is unavailable on
  managed PostgreSQL.

## Roles and Databases

| Role | Purpose | Password (Dev Only) |
| --- | --- | --- |
| `agent_memory_migrator` | Migrations and initialization (DDL) | `agent_memory_dev` |
| `agent_memory` | Runtime read/write (least privilege) | `agent_memory_dev` |

Development database: `agent_memory_dev`; test database: `agent_memory_test` (example DSN:
`postgresql+psycopg://agent_memory_migrator:agent_memory_dev@127.0.0.1:5432/agent_memory_test`).
In production, passwords must be rotated and injected via secret management (Design Spec §17.2
configuration precedence).
