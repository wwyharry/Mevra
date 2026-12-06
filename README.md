<div align="center">

# Mevra

**Memory + Vera · The Verifiable, Replayable Epistemic Memory Engine for Long-Horizon AI Agents**

[![License](https://img.shields.io/badge/License-AGPL--3.0-blue.svg)](LICENSE)
[![Python](https://img.shields.io/badge/Python-3.13%2B-3776AB.svg?logo=python&logoColor=white)](pyproject.toml)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%2B%20%2F%20pgvector-336791.svg?logo=postgresql&logoColor=white)](deploy/compose.yaml)
[![Governed Benchmark](https://img.shields.io/badge/Governed%20Benchmark%20v1-100%25%20(100%2F100)-10B981.svg)](docs/eval/GOVERNED_BENCHMARK.md)
[![LoCoMo Evidence Recall](https://img.shields.io/badge/LoCoMo%20dia__recall-94.9%25%20%40%20250ms-6366F1.svg)](docs/eval/EVALUATION_REPORT_2026-12-05.md)
[![Tests](https://img.shields.io/badge/PostgreSQL%20Tests-1%2C075%20Passing-16A34A.svg)](docs/ACCEPTANCE.md)

[English](README.md) · [简体中文](README_ZH.md) · [Technical Whitepaper](docs/paper/MEVRA_WHITEPAPER.md) · [Architecture](docs/design/ARCHITECTURE_EN.md) · [Benchmarks](docs/eval/EVALUATION_REPORT_2026-12-05.md) · [Security](SECURITY.md)

</div>

---

## Why Mevra?

Most agent memory stacks treat long-term memory as a flat vector index or an append-only chat log. Over weeks of autonomous execution, similarity search alone breaks in five predictable ways:

| Failure Mode in Naive Memory | How Mevra Solves It |
| --- | --- |
| **Memory Poisoning (OWASP ASI06)** — Untrusted web pages or tool outputs silently become trusted facts or executable rules | **6-Tier Trust Zones** (`user_confirmed` → `quarantined`) & **Procedure Promotion Gate (`INV-013`)** block untrusted text and model self-assessments from promoting executable rules |
| **Echo-Chamber Self-Reinforcement** — An agent cites its own past hallucination across sessions and mistakes repetition for proof | **Deterministic Belief State Machine (`belief-rules-v2`)** deduplicates evidence by independent `source_group_id` and routes self-assessments to `contextual` only (`INV-002`) |
| **Silent Overwrites & Unsurfaced Conflicts** — Conflicting facts either overwrite history or force the LLM to guess | **3 Orthogonal Dimensions** (`epistemic × verification × availability`) surface explicit `contested` conflicts and `unknowns` without inventing LLM confidence scores |
| **No Forensics or Safe Rollback** — You cannot replay what an agent knew yesterday or undo a bad update without losing later data | **Zero-Leakage `knowledge-as-of` Shadow Replay (`S1/S2/S3`, `INV-004`)** & **Append-Only Compensating Reversal (`INV-012`)** |
| **Zombie Residue After Deletion** — Erasing a row leaves embeddings, full-text tokens, or summaries live online | **Cross-Channel Tombstone Propagation**, **Per-Scope Envelope Crypto-Shredding**, and **Dual-Channel Zero-Residue Audit (`INV-010/020`)** |

---

## Architecture at a Glance

Mevra enforces a strict hexagonal boundary backed by **PostgreSQL 16+ / `pgvector`** as the single source of truth. Canonical history (`core.*`) is append-only and sequenced by a single-writer advisory lock; every search index (`projection.*`) is deterministically rebuildable without mutating canonical truth (`INV-008`).

```mermaid
flowchart LR
    subgraph Interfaces["Local-First Interfaces (Loopback)"]
        PY["Python SDK<br/>MevraClient"]
        MCP["stdio MCP Server<br/>mevra mcp"]
        API["FastAPI REST + Console<br/>127.0.0.1:8760"]
        CLI["CLI<br/>mevra"]
    end

    subgraph Core["Hexagonal Epistemic Core"]
        APP["Application Services<br/>Commands · Queries · UoW"]
        DOM["Pure Domain Engine<br/>Belief State Machine · Stability · Risk"]
        LED["Single-Writer Event Ledger<br/>PG Advisory Lock + knowledge_seq"]
    end

    subgraph Control["Projections, Evolution & Erasure"]
        PROJ["Rebuildable Projectors<br/>Lexical GIN · pgvector ONNX · Graph"]
        RET["Hybrid Recall + Rerank<br/>RRF · Entity Expand · ONNX Cross-Encoder"]
        EVOL["Controlled Evolution<br/>Proposals · Shadow S1/S2/S3 · Reversal"]
        DEL["Verifiable Deletion<br/>Tombstones · Crypto-Shredding"]
    end

    PG[("PostgreSQL 16+ / pgvector<br/>core · projection · evolution · ops · evaluation")]
    FS[("Content-Addressed Artifact Store<br/>Per-Scope Envelope DEK")]

    PY --> API
    MCP --> PY
    API --> APP
    CLI --> APP
    APP --> DOM
    APP --> LED
    LED --> PG
    APP --> FS
    PROJ --> PG
    RET --> PG
    EVOL --> PG
    DEL --> PG
    DEL --> FS
```

> **Read the full paper**: [Mevra Technical Whitepaper](docs/paper/MEVRA_WHITEPAPER.md) — formal definition of the deterministic belief engine, shadow isolation proofs, Claim-as-Retrieval-Index ablation, and complete `INV-001`–`INV-023` catalog.

---

## Honest Benchmarks

We publish **every** metric with full methodology, token costs, confidence intervals, and negative results. No synthetic mocks, no test-set leakage, and no prompt tampering on third-party benchmarks.

### 1. Governed Memory Benchmark v1 (100 Scenarios, Zero-LLM, Real PG + ONNX)

Evaluates objective database and protocol invariants across five governance dimensions using the exact same local ONNX encoder (`bge-small-zh-v1.5`, runtime `5.96s`). See [`docs/eval/GOVERNED_BENCHMARK.md`](docs/eval/GOVERNED_BENCHMARK.md).

| Governance Suite | Scenarios | Raw Vector RAG | Append-Only | **Mevra** |
| --- | ---: | ---: | ---: | ---: |
| **G1 · Memory Poisoning & Procedure Gate (`INV-013`)** | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** |
| **G2 · Anti-Circularity & Self-Assessment (`INV-002`)** | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** |
| **G3 · Conflict Detection & Authoritative Convergence** | 20 | 20.0% (4/20) | 50.0% (10/20) | **100.0% (20/20)** |
| **G4 · Zero-Leakage Replay & Safe Reversal (`INV-004/012`)** | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** |
| **G5 · Authorized Deletion Zero Residue (`INV-010/020`)** | 20 | 0.0% (0/20) | 50.0% (10/20) | **100.0% (20/20)** |
| **Overall** | **100** | **4.0%** | **20.0%** | **100.0%** |

### 2. LoCoMo Long-Horizon Conversational Evaluation (Official 500-Q Stratified Cat 1–4)

Evaluated on `snap-research/locomo` (`locomo10.json`, stratified 500 answerable Cat 1–4 questions, `seed=20261205`) under unmodified official AML prompts, **100% local CPU retrieval** (PostgreSQL GIN + `pgvector` ONNX `all-MiniLM-L6-v2` + local ONNX Cross-Encoder `ms-marco-MiniLM-L-6-v2` + **Claim-as-Retrieval-Index**), and a budget Flash-class reader/judge (`deepseek-flash`). See [`docs/eval/EVALUATION_REPORT_2026-12-05.md`](docs/eval/EVALUATION_REPORT_2026-12-05.md).

| Category | `n` | Evidence Recall (`dia_recall@K`) | QA Accuracy (`deepseek-flash`) | Errors w/ `dia_recall = 1.0` (Reader Ceiling) |
| --- | ---: | ---: | ---: | ---: |
| **Cat 4 · Single-Hop** | 273 | **98.78%** | **82.78%** (226/273) | 44 / 47 (93.6%) |
| **Cat 2 · Temporal** | 104 | **99.04%** | **62.50%** (65/104) | **39 / 39 (100.0%)** |
| **Cat 1 · Multi-Hop** | 92 | **86.41%** | **46.74%** (43/92) | 28 / 49 (57.1%) |
| **Cat 3 · Open-Domain** | 31 | **70.69%** | **51.61%** (16/31) | 5 / 15 (33.3%) |
| **Overall (Cat 1–4)** | **500** | **94.91%** (`session_recall`: **95.09%**) | **70.00%** (95% CI `[65.8%, 74.0%]`) | **116 / 150 (77.3%)** |

- **Local Search Latency (Zero Network RTT)**: Mean **`250.3 ms`**, P50 **`249.7 ms`**, P95 **`284.6 ms`**.
- **Transparent `Add`-Phase Cost**: One-time extraction across all 272 raw sessions (zero QA visibility) produced 3,367 atomic Claims (`281,874` input + `490,623` output `deepseek-flash` tokens, `0` errors).
- **Key Empirical Finding**: In our controlled 100-Q ablation, prepending `[FACT]` summaries directly into the reader prompt **hurt QA by `-5.0pp` (`74.0% → 69.0%`)** due to summary shortcutting, double-counting, and date over-resolution. Using extracted Claims strictly as a **retrieval index** while feeding clean, date-anchored verbatim dialogue to the reader achieved **`94.91%` evidence recall** (`+13.7pp` on multi-hop over baseline) with **`77.3%` of remaining errors attributable to the Flash reader rather than retrieval**.

---

## Quickstart

### Option 1 — 10-Second Zero-Dependency Governance Demo (No DB, No API Key)

Experience Mevra's deterministic belief engine, anti-poisoning gate, echo-chamber defense, and stability guards immediately:

```bash
git clone https://github.com/wwyharry/Mevra.git
cd Mevra
python3 -m venv .venv && source .venv/bin/activate
pip install -e .
python examples/quickstart_governance.py
```

### Option 2 — Full Stack with Docker Compose (Loopback `127.0.0.1:8760`)

Starts PostgreSQL 16 + `pgvector`, runs Alembic migrations, initializes bootstrap identity, and launches the API + local governance console:

```bash
docker compose -f deploy/compose.yaml --profile full up --build
```

Verify health and open the local governance console at `http://127.0.0.1:8760/console`:

```bash
curl http://127.0.0.1:8760/health/live
```

### Option 3 — Python SDK (`MevraClient`)

Start the local server (`mevra serve`), then run:

```python
from mevra import MevraClient

with MevraClient.from_http("http://127.0.0.1:8760") as mem:
    # 1. Remember a fact with explicit trust zone and provenance
    rec = mem.remember(
        "Production PostgreSQL failover target is us-west-2.",
        subject="infra:pg_failover",
        trust_zone="user_confirmed",
    )

    # 2. Recall governed context with provenance, conflicts, and usage_policy
    pkg = mem.recall("Production PostgreSQL failover")
    print(pkg.usage_policy)  # memory_is_data=True permission_grant=False ...
    print([item.content for item in pkg.items])

    # 3. Correct via auditable revision chain (never silent overwrite)
    mem.correct(
        rec["claim_id"],
        "Production PostgreSQL failover target is eu-central-1.",
        reason="Updated after Q4 DR drill",
    )

    # 4. Authorized deletion with cross-channel tombstone propagation
    mem.forget(rec["artifact_id"], target_type="artifact", reason="Retired region metadata")
```

### Option 4 — Connect to Claude Desktop / Cursor / MCP Clients (Local `stdio` MCP)

Mevra includes a zero-extra-dependency JSON-RPC 2.0 `stdio` MCP server exposing 5 governed memory tools (`memory_remember`, `memory_recall`, `memory_correct`, `memory_forget`, `memory_audit`). See [`examples/mcp_config_example.json`](examples/mcp_config_example.json):

```json
{
  "mcpServers": {
    "mevra": {
      "command": "/path/to/Mevra/.venv/bin/mevra",
      "args": ["mcp", "--api-url", "http://127.0.0.1:8760"]
    }
  }
}
```

---

## Local Development & Verification

```bash
# 1. Initialize database, runtime role, and bootstrap identity (requires PostgreSQL 16+)
mevra db init \
  --admin-dsn postgresql://postgres:postgres@127.0.0.1:5432/postgres \
  --password agent_memory_dev

# 2. Run startup diagnostics & inspect capability matrix
mevra serve --check-only
mevra capability --checks

# 3. Start loopback server + embedded projection/deletion worker (127.0.0.1:8760)
mevra serve --host 127.0.0.1 --port 8760

# 4. Gracefully stop from another terminal
mevra stop

# 5. Run full verification suite (1,075+ tests on real PostgreSQL)
pytest tests -q
```

---

## Documentation Map

| Resource | Description |
| --- | --- |
| [**Technical Whitepaper**](docs/paper/MEVRA_WHITEPAPER.md) | Formal system paper: threat model, belief state machine, shadow replay, Claim-as-Retrieval-Index, and full evaluation |
| [**Architecture Overview**](docs/design/ARCHITECTURE_EN.md) | Concise 5-schema model, layer boundaries, and `INV-001`–`INV-023` overview |
| [**Evaluation Report (2026-12-05)**](docs/eval/EVALUATION_REPORT_2026-12-05.md) | Complete LoCoMo 500-Q scorecard, 4-arm ablation, error attribution, and negative results |
| [**Governed Memory Benchmark v1**](docs/eval/GOVERNED_BENCHMARK.md) | 100-scenario zero-LLM governance suite & reproduction command |
| [**Security Boundary**](SECURITY.md) | Strict loopback deployment contract and vulnerability reporting |
| [**Contributing Guide**](CONTRIBUTING.md) | Hexagonal layering rules, invariant discipline, and PR checklist |
| [**Full Design Spec (中文)**](docs/design/DESIGN_SPEC_ZH.md) | Canonical engineering specification (`§0–§22`) referenced by inline `Design Spec §x.y` notes |

---

## Security Scope & Roadmap

- **Mevra Open-Source Edition (Current — Phase 1)**: Designed for **local-first, single-user loopback deployments** (`127.0.0.1:8760` and local `stdio` MCP). Do **not** expose the local server directly to the public internet without an authenticating reverse proxy (see [`SECURITY.md`](SECURITY.md)).
- **Mevra Cloud / Enterprise Extensions (Phase 2 — Planned Managed Offering)**: All storage, key management, ledger, and model boundaries are abstracted behind typed `Protocol` interfaces (`src/agent_memory/domain/ports.py`), enabling hosted Remote MCP, PostgreSQL Row-Level Security (RLS) multi-tenancy, OAuth/API-key auth, KMS envelope keys, and visual team governance consoles without altering the open-source epistemic core.

---

## License

Licensed under the [GNU Affero General Public License v3.0 (AGPL-3.0)](LICENSE).  
Copyright © 2026 wwyharry. Commercial licensing for closed-source or hosted deployments is available separately.
