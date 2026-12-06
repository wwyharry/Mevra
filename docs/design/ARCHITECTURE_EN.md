# Mevra Architecture Overview

> English architectural summary of Mevra.  
> For the full formal whitepaper, see [MEVRA_WHITEPAPER.md](../paper/MEVRA_WHITEPAPER.md).  
> For the canonical engineering specification referenced by code comments (`Design Spec §x.y`), see [DESIGN_SPEC_ZH.md](DESIGN_SPEC_ZH.md).

---

## 1. Why Mevra Exists

Most AI agent memory stacks treat long-term memory as a flat vector database or an append-only chat log. In long-horizon autonomous workflows, naive memory fails in predictable ways:

1. **Memory Poisoning**: Untrusted external web pages, emails, or tool outputs get embedded as trusted "facts" or executable procedures.
2. **Echo-Chamber Self-Reinforcement**: An agent quotes its own past hallucination across sessions, inflating retrieval frequency into false confidence.
3. **Silent State Corruption**: Conflicting updates either overwrite history (destroying auditability) or pile up in retrieval context (forcing the LLM to guess).
4. **No Provenance or Safe Rollback**: When an agent makes a bad decision, operators cannot replay *what it believed at that exact moment* or roll back a mistaken update without destroying valid later evidence.

**Mevra** treats agent memory as a **verifiable, replayable, governed state machine** backed by PostgreSQL as a single source of truth.

---

## 2. System Topology & Layer Boundaries

```mermaid
flowchart LR
    subgraph Entry["Interfaces (Loopback Local Edition)"]
        SDK["Python Facade<br/>MevraClient"]
        MCP["Local stdio MCP<br/>mevra mcp"]
        REST["FastAPI REST + Console<br/>127.0.0.1:8760"]
        CLI["Typer CLI<br/>mevra"]
    end

    subgraph Core["Application & Domain (Hexagonal Core)"]
        APP["Application Services<br/>Commands / Queries / UoW"]
        DOM["Pure Domain Layer<br/>Belief Engine · Stability · Risk<br/>(Zero external deps)"]
        LEDGER["Single Ledger Writer<br/>PG Advisory Lock + Monotonic Seq"]
    end

    subgraph Async["Background Runtime"]
        WRK["Worker Runner + Lease Fences"]
        PROJ["Rebuildable Projectors<br/>Lexical · Vector · Graph · Summary"]
        EVOL["Evolution & Shadow Control Plane<br/>Proposals · Gates · Reversal · S1/S2/S3"]
    end

    subgraph Storage["Single Source of Truth"]
        PG[("PostgreSQL 16+ / pgvector<br/>5 Schemas: core · projection · ops<br/>evolution · evaluation")]
        FS[("Content-Addressed<br/>Local Artifact Store")]
    end

    SDK --> REST
    MCP --> SDK
    REST --> APP
    CLI --> APP
    APP --> DOM
    APP --> LEDGER
    LEDGER --> PG
    APP --> FS
    WRK --> PROJ
    WRK --> EVOL
    PROJ --> PG
    EVOL --> PG
```

### Strict Dependency Discipline
- `src/agent_memory/domain/`: Pure Python domain logic (`belief.py`, `stability.py`, `risk.py`, `assertion_chain.py`, `enums.py`, `ports.py`). Zero imports from SQLAlchemy, FastAPI, httpx, or infrastructure.
- `src/agent_memory/application/`: Canonical commands, queries, Unit-of-Work, idempotency, event ledger, and service protocols (`dto.py`).
- `src/agent_memory/api/` & `src/agent_memory/cli/`: Transport/CLI orchestration only; all business semantics delegate to `application`.
- **Read → Compute → Write Separation (INV-016)**: External LLM/Embedding calls are strictly forbidden inside database transactions and guarded by `ThreadTxnMarker`.

---

## 3. Data Architecture (5 PostgreSQL Schemas)

| Schema | Role | Key Tables |
| --- | --- | --- |
| `core` | **Canonical Truth** (append-only / versioned) | `scopes`, `actors`, `sources`, `source_groups`, `artifacts`, `artifact_segments`, `observations`, `claims`, `claim_versions`, `evidence_links`, `belief_revisions`, `domain_events`, `judgment_snapshots`, `verification_plans`, `outcome_events`, `attribution_records`, `patterns`, `procedures`, `pin_assertions`, `tombstones` |
| `projection` | **Rebuildable Read Models** (blue-green versioned) | `current_beliefs`, `search_documents` (jieba + GIN), `embeddings` (pgvector / ONNX), `graph_edges`, `summaries`, `context_packages`, `retrieval_traces` |
| `evolution` | **Controlled Evolution & Rollback** | `proposals`, `operations`, `evidence_set_deltas`, `impact_analyses`, `stability_policies`, `approvals`, `shadow_snapshots`, `evaluations`, `evolution_events`, `reversals` |
| `ops` | **Runtime Coordination & Lifecycle** | `idempotency_records`, `jobs`, `job_attempts`, `ledger_checkpoints`, `projection_checkpoints`, `deletion_requests`, `retention_policies` |
| `evaluation` | **Reproducible Benchmarking** | `task_sets`, `task_items`, `experiment_runs`, `experiment_results`, `metrics` |

Every projection table in `projection.*` can be dropped and deterministically rebuilt from `core.*` events without altering canonical beliefs (INV-008).

---

## 4. Core Epistemic & Governance Mechanisms

### 4.1 Deterministic Belief State Machine (`domain/belief.py`)
Mevra **never** converts vector similarity, access frequency, or LLM tone into a confidence score. Instead, `evaluate_belief()` deterministically partitions visible evidence at a fixed `knowledge_seq` into four independent source-group sets (`support`, `refute`, `contextual`, `unresolved`) and computes three orthogonal dimensions:
- **`epistemic_status`**: `unknown` | `supported` | `refuted` | `contested` | `unverifiable`
- **`verification_status`**: `unverified` | `partially_verified` | `verified` | `stale`
- **`availability_status`**: `active` | `needs_review` | `quarantined` | `archived` | `deleting`

### 4.2 Trust Zones & Anti-Poisoning (`domain/enums.py`, `deletion/`, `evolution/procedures.py`)
Sources belong to explicit trust zones: `user_confirmed`, `reproducible`, `private_material`, `model_derived`, `external_untrusted`, `quarantined`.
- Untrusted sources cannot directly refute trusted beliefs (routed to `unverifiable`).
- External text and model self-assessments can never independently promote an executable `Procedure` (INV-013).
- Every `ContextPackage` returned by `/recall` carries `usage_policy: { memory_is_data: true, permission_grant: false }`.

### 4.3 Controlled Evolution, Shadow Replay & Compensating Reversal
High-impact structural changes (`revise`, `split`, `merge`, `generalize`, `specialize`, `retract`, `promote`, `demote`) pass through Proposals → Impact Analysis → Counterevidence Search → Shadow Evaluation (S1/S2/S3) → Approval → Atomic Commit. Mistakes are undone via **append-only compensating reversals** that preserve valid subsequent evidence (INV-012).

### 4.4 Authorized Deletion & Crypto-Shredding
Deletions propagate Tombstones across canonical and projection tables with dual-channel zero-online-residue verification (INV-010, INV-020), per-Scope DEK envelope encryption destruction, and honest reporting of plaintext backup retention limits.

---

## 5. Protocol Invariants (`INV-001` – `INV-023`)

All 23 core invariants have dedicated automated acceptance tests in `tests/acceptance/`:
- **Provenance & Anti-Circularity**: INV-001 (100% claim provenance), INV-002 (zero circular self-citation proof).
- **Replay & Verification**: INV-003 (full judgment freeze), INV-004 (zero future leakage in `knowledge-as-of` replay), INV-005 (idempotent outcomes), INV-006 (replayable correction chain).
- **Projections & Isolation**: INV-007 (idempotent projection consumption), INV-008 (deterministic rebuild), INV-009 (zero cross-scope reads), INV-011 (representation changes preserve canonical hashes).
- **Evolution & Safety**: INV-010 / INV-020 / INV-021 (deletion & retention accuracy), INV-012 (compensating reversal), INV-013 (procedure promotion gate), INV-014 (stale worker fence rejection), INV-015 (shadow isolation).
- **Runtime Honesty**: INV-016 (zero model calls inside DB txns), INV-017 (no silent stub fallback in prod), INV-018 (algorithm identity drift blocking), INV-019 (index-not-ready cutover blocking), INV-022 (cross-platform primitives), INV-023 (semantic recall smoke verification).

See [ACCEPTANCE.md](../ACCEPTANCE.md) and [CAPABILITY_MATRIX.md](../CAPABILITY_MATRIX.md) for current verification status.

---

## 6. Extension Seam for Hosted / Multi-Tenant Deployments

The open-source edition targets **local loopback single-user deployments** (see [SECURITY.md](../../SECURITY.md)). Every infrastructure boundary (`ArtifactStore`, `KeyProvider`, `LedgerWriter`, `ModelGateway`, `EmbeddingGateway`, `StagingStore`) is defined as an explicit Protocol in `src/agent_memory/domain/ports.py`, enabling downstream or managed cloud extensions (multi-tenant RLS, OAuth/Remote MCP, R2/S3 storage, KMS) without forking the core domain engine.
