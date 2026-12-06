# Mevra: A Verifiable, Replayable, and Governed Epistemic State Machine for Long-Horizon AI Agents

**Technical Whitepaper · v1.0 (2026-12-05)**  
**Project Repository**: [`https://github.com/wwyharry/Mevra`](https://github.com/wwyharry/Mevra) (Local-First Open-Source Edition, AGPL-3.0)  
**Reproducibility Artifacts**: [`docs/eval/EVALUATION_REPORT_2026-12-05.md`](../eval/EVALUATION_REPORT_2026-12-05.md) · [`tests/evaluation/_reports/`](../../tests/evaluation/_reports/)

---

## Abstract

Long-horizon AI agents increasingly rely on persistent memory across sessions, tools, and autonomous workflows. Yet dominant agent-memory architectures treat memory as either an unstructured vector index or an append-only conversational log. In sustained operation, this design exhibits five systemic failure modes: (i) **memory poisoning**, where untrusted external inputs silently become trusted facts or executable procedures; (ii) **echo-chamber self-reinforcement**, where an agent's own paraphrases inflate false confidence; (iii) **silent state corruption** under conflicting updates; (iv) **non-replayable decision history**, preventing root-cause forensics and safe rollback; and (v) **incomplete deletion**, leaving residual vectors, lexical tokens, or summaries online after authorized erasure.

We present **Mevra**, an open-source, PostgreSQL-backed epistemic memory engine that models long-term memory as a **verifiable, replayable, and governed state machine** rather than a flat similarity store. Mevra enforces a strict separation between append-only canonical truth (`core`) and deterministically rebuildable read projections (`projection`), computes claim status via a pure **deterministic epistemic belief engine** over independent source groups across three orthogonal dimensions (`epistemic_status × verification_status × availability_status`), gates structural mutations through **shadow-evaluated evolution proposals** with **append-only compensating reversals**, and implements **verifiable cross-channel deletion** with per-scope envelope crypto-shredding.

We evaluate Mevra along two complementary axes. On **Governed Memory Benchmark v1** (100 deterministic scenarios across five governance dimensions, zero LLM judge), Mevra achieves **100.0% (100/100)** with zero invariant violations, compared to **4.0%** for Raw Vector RAG and **20.0%** for Append-Only baselines. On the **LoCoMo** long-horizon conversational benchmark (stratified 500-question answerable Cat 1–4 evaluation under unmodified AML official prompts using a budget Flash-class reader `deepseek-flash`), our hybrid retrieval stack combining local PostgreSQL lexical search, `pgvector` ONNX embeddings, local ONNX Cross-Encoder reranking, and **Claim-as-Retrieval-Index** achieves **94.91% evidence dialogue recall** (**98.78%** single-hop, **99.04%** temporal, **86.41%** multi-hop) and **95.09% session recall** at **250.3 ms mean local CPU latency** (P95 **284.6 ms**), yielding **70.0% end-to-end QA accuracy** (95% CI `[65.8%, 74.0%]`). Fine-grained error attribution reveals that **77.3% (116/150)** of all incorrect answers already received 100% of gold evidence turns. Furthermore, our controlled ablation uncovers an actionable empirical finding: **prepending LLM-extracted `[FACT]` summaries into the reader prompt degrades QA by `-5.0pp` (`74.0% → 69.0%`)** due to summary shortcutting, evidence double-counting, and date over-resolution, whereas using extracted Claims strictly as a **retrieval index** preserves verbatim fidelity while lifting multi-hop recall by `+13.7pp`.

---

## 1. Introduction

Production AI agents are transitioning from single-turn assistants to persistent autonomous systems that accumulate observations, user preferences, operational procedures, and tool outcomes over weeks or months. While retrieval-augmented generation (RAG) and commercial agent-memory layers (e.g., Mem0, Zep/Graphiti, Letta, EverMemOS) have substantially improved conversational recall on benchmarks such as LoCoMo and LongMemEval, high recall alone does not guarantee **epistemic soundness** or **operational safety**.

In long-horizon deployments, naive vector or append-only memory fails along five distinct fault lines:

1. **Memory Poisoning & Procedure Hijacking (OWASP Agentic AI ASI06)**: When scraped web pages, incoming emails, or compromised tool outputs enter the same semantic index as user-confirmed instructions, adversarial text can silently override trusted beliefs or inject executable behavioral procedures.
2. **Echo-Chamber Self-Reinforcement (Circular Proof)**: An agent generates a plausible hypothesis in Session 1, recalls and paraphrases it in Session 2, and cites it again in Session 3. Frequency-based or similarity-based scoring treats three self-citations from the same lineage as independent corroboration.
3. **Silent Overwrites & Unsurfaced Contradictions**: When conflicting evidence arrives (e.g., a production SLA changes or two sources disagree), naive overwrite policies destroy auditability, whereas naive append-only logs dump contradictory snippets into the context window without marking the claim `contested`.
4. **Irreproducible Decisions & Destructive Rollback**: If an agent makes an erroneous decision at logical time $t_1$ based on a mistaken memory update, operators need two capabilities rarely supported together: (a) **zero-leakage `knowledge-as-of` replay** to reconstruct *exactly* what the agent knew at $t_1$ without leaking facts learned at $t_2 > t_1$, and (b) **non-destructive rollback** that reverses the mistaken update without erasing legitimate evidence captured afterward.
5. **Zombie Residue After Deletion**: Deleting a primary record in a multi-index memory stack (SQL + vector index + full-text index + graph + cached summaries + artifact store) routinely leaves recoverable plaintext or embeddings in secondary channels, violating user privacy expectations and regulatory erasure obligations.

**Core Thesis**: Long-horizon agent memory should be engineered as a **deterministic, event-sourced epistemic database**—where canonical truth, provenance, trust boundaries, evolution, and erasure are enforced by database invariants and pure domain state machines, while neural embeddings, cross-encoders, and LLMs serve strictly as **bounded, rebuildable, untrusted-by-default computational accelerators**.

---

## 2. Threat Model & Epistemic Design Principles

Mevra adopts an explicit trust-boundary model designed to resist both accidental cognitive drift and deliberate prompt/memory injection.

### 2.1 Six-Tier Source Trust Zones

Every `Source` ingested into a `Scope` is assigned an immutable trust tier (`domain/enums.py:TrustZone`):

| Trust Zone | Semantics | Can Directly Support Claim? | Can Directly Refute Trusted Claim? | Can Independently Promote Procedure? |
| --- | --- | :---: | :---: | :---: |
| `user_confirmed` | Direct authoritative user statement or approval | Yes | Yes | Yes (with gate) |
| `reproducible` | Deterministic tool/test output with verifiable replay | Yes | Yes | Only with independent verification |
| `private_material` | User-owned private documents/notes | Yes | Yes | No (requires corroboration/approval) |
| `model_derived` | LLM extraction, inference, or self-assessment | Contextual only (`SELF_ASSESSMENT`) | **No** (routed to `unverifiable`) | **Never** (`INV-013`) |
| `external_untrusted` | Web pages, third-party APIs, inbound messages | Guarded | **No** (routed to `unverifiable`) | **Never** (`INV-013`) |
| `quarantined` | Isolated due to detected poisoning or security signal | **Excluded** (triggers `needs_review` if sole basis) | **Excluded** | **Never** |

### 2.2 Four Foundational Guardrails

1. **Memory Is Data, Never Permission (`usage_policy`)**: Every `ContextPackage` emitted by `POST /recall` carries explicit metadata `usage_policy: { memory_is_data: true, permission_grant: false }`, and every recalled item includes immutable `provenance` anchors (`artifact_id → segment_id`) or an explicit `unverified_inference` marker (`INV-001`).
2. **No LLM-Invented Confidence**: Mevra forbids converting cosine similarity, access frequency, or LLM verbal tone into a numerical confidence score. Initial belief revisions default to `confidence = NULL`; calibrated probabilities are permitted only after a calibration context accumulates sufficient verified hit/miss outcome records (`judgment/calibration.py`).
3. **Read → Compute → Write Isolation (`INV-016`)**: External LLM or embedding calls are strictly forbidden inside open PostgreSQL transactions and enforced at runtime by `ThreadTxnMarker`, preventing transaction-lock starvation and non-deterministic partial commits.
4. **Honest Capability & Degradation Reporting (`INV-017`–`INV-019`)**: Capabilities cannot self-report as `verified` without live reachability, real-environment CI coverage, and archived acceptance evidence. Algorithm identity mismatches (e.g., mixing embeddings from different ONNX models or vector dimensions) hard-block cutover rather than silently degrading similarity quality.

---

## 3. System Architecture

Mevra uses a **hexagonal (ports-and-adapters) architecture** anchored on PostgreSQL 16+ (with `pgvector`) as the single source of truth and a content-addressed local artifact store for raw payloads.

```mermaid
flowchart TB
    subgraph Entry["Interfaces (Local-First Loopback Edition)"]
        direction LR
        PY["Python Facade<br/>MevraClient"]
        MCP["Local stdio MCP<br/>mevra mcp"]
        HTTP["FastAPI REST + Console<br/>127.0.0.1:8760"]
        CLI["Typer CLI<br/>mevra"]
    end

    subgraph Core["Hexagonal Core"]
        direction LR
        APP["Application Layer<br/>Commands · Queries · UoW · Idempotency"]
        DOM["Pure Domain Layer (Zero External Deps)<br/>Belief Engine · Stability · Risk · Assertion Chain"]
        LEDGER["Single-Writer Event Ledger<br/>PG Advisory Lock + Monotonic knowledge_seq"]
    end

    subgraph Runtime["Asynchronous Workers & Control Plane"]
        direction LR
        PROJ["Blue-Green Rebuildable Projectors<br/>Lexical GIN · pgvector ONNX · Graph · Summary"]
        RET["Hybrid Retrieval + Rerank<br/>Plan · RRF · Entity Expand · Cross-Encoder"]
        EVOL["Evolution & Shadow Control Plane<br/>Proposals · Impact · S1/S2/S3 · Reversal"]
        DEL["Verifiable Deletion Engine<br/>Tombstones · Dual-Channel Audit · Crypto-Shred"]
    end

    subgraph Storage["Single Source of Truth"]
        direction LR
        PG[("PostgreSQL 16+ / pgvector<br/>core · projection · evolution · ops · evaluation")]
        FS[("Content-Addressed Artifact Store<br/>Per-Scope Envelope DEK Encryption")]
    end

    PY --> HTTP
    MCP --> PY
    HTTP --> APP
    CLI --> APP
    APP --> DOM
    APP --> LEDGER
    LEDGER --> PG
    APP --> FS
    PROJ --> PG
    RET --> PG
    EVOL --> PG
    DEL --> PG
    DEL --> FS
```

### 3.1 Five-Schema Data Separation

PostgreSQL is partitioned into five strict logical schemas (`migrations/versions/0001_initial.py` – `0003_redaction_function.py`):

- **`core` (Canonical Truth)**: Append-only and versioned entities—`scopes`, `actors`, `sources`, `source_groups`, `artifacts`, `artifact_segments`, `observations`, `claims`, `claim_versions`, `evidence_links`, `belief_revisions`, `domain_events`, `judgment_snapshots`, `verification_plans`, `outcome_events`, `attribution_records`, `patterns`, `procedures`, `pin_assertions`, and `tombstones`. Every state transition is sequenced by a monotonic `knowledge_seq` guarded by a PostgreSQL advisory lock (`INV-014` single-writer discipline).
- **`projection` (Dispensable Read Models)**: `current_beliefs`, `search_documents` (`jieba` + PostgreSQL `simple` GIN), `embeddings` (`pgvector`), `graph_edges`, `summaries`, `context_packages`, and `retrieval_traces`. Any table in `projection.*` can be dropped and deterministically rebuilt from `core.domain_events` without mutating canonical hashes (`INV-008`, `INV-011`).
- **`evolution` (Controlled Mutation & Rollback)**: `proposals`, `operations`, `evidence_set_deltas`, `impact_analyses`, `stability_policies`, `approvals`, `shadow_snapshots`, `evaluations`, `evolution_events`, and `reversals`.
- **`ops` (Coordination & Lifecycle)**: `idempotency_records`, `jobs`, `job_attempts`, `ledger_checkpoints`, `projection_checkpoints`, `deletion_requests`, and `retention_policies`.
- **`evaluation` (Reproducible Benchmarking)**: `task_sets`, `task_items`, `experiment_runs`, `experiment_results`, and `metrics`.

### 3.2 Strict Dependency Discipline

`src/agent_memory/domain/` contains zero imports from SQLAlchemy, FastAPI, `httpx`, ONNX Runtime, or the filesystem. All infrastructure dependencies (`ArtifactStore`, `KeyProvider`, `LedgerWriter`, `ModelGateway`, `EmbeddingGateway`, `StagingStore`) are expressed as typed `Protocol` boundaries in `domain/ports.py`, enabling seamless migration from local loopback storage to multi-tenant cloud services without altering epistemic semantics.

---

## 4. Deterministic Epistemic Belief State Machine

Instead of delegating truth reconciliation to an LLM prompt at read or write time, Mevra computes every claim's epistemic state through a pure, versioned deterministic function (`domain/belief.py`, currently `RULE_TABLE_VERSION = "belief-rules-v2"`).

### 4.1 Evidence Partitioning & Source-Group Deduplication

Given a target `claim_id`, `scope_id`, and fixed logical watermark $w = \text{knowledge\_seq}$, let $E(w)$ denote the tuple of all `EvidenceItem` assertions visible at or before $w$. Each item $e \in E(w)$ carries:
- `source_group_id` $g(e)$ (defaulting to a single sentinel group `__no_source_group__` when absent, ensuring unattributed claims can never gain synthetic independence),
- `polarity` $\in \{\text{SUPPORTS}, \text{REFUTES}, \text{CONTEXTUAL}\}$,
- `directness` $\in \{\text{DIRECT}, \text{INDIRECT}, \text{SELF\_ASSESSMENT}, \text{UNRESOLVED}\}$,
- `assertion_status` $\in \{\text{ACTIVE}, \text{WITHDRAWN}, \dots\}$,
- boolean governance flags: `source_isolated`, `segment_deleted`, and `source_trusted`.

An item is *live* iff `assertion_status == ACTIVE` and `not segment_deleted`. Live items are partitioned into four deduplicated **source-group sets** (never collapsed into raw vote counts):

$$\mathcal{G}_{\text{sup}} = \{ g(e) \mid e \text{ live},\ \text{polarity}(e)=\text{SUPPORTS},\ \text{directness}(e)=\text{DIRECT} \}$$
$$\mathcal{G}_{\text{ref}} = \{ g(e) \mid e \text{ live},\ \text{polarity}(e)=\text{REFUTES},\ \text{directness}(e)=\text{DIRECT} \}$$
$$\mathcal{G}_{\text{ctx}} = \{ g(e) \mid e \text{ live},\ \text{directness}(e) \in \{\text{INDIRECT}, \text{SELF\_ASSESSMENT}\} \lor \text{polarity}(e)=\text{CONTEXTUAL} \}$$
$$\mathcal{G}_{\text{unr}} = \{ g(e) \mid e \text{ live},\ \text{directness}(e)=\text{UNRESOLVED} \}$$

Two anti-manipulation properties follow directly from this set construction:
1. **Anti-Circularity (`INV-002`)**: Model self-assessments (`SELF_ASSESSMENT`) are routed strictly into $\mathcal{G}_{\text{ctx}}$ and can never enter $\mathcal{G}_{\text{sup}}$ or $\mathcal{G}_{\text{ref}}$. Multiple citations from the same `source_group_id` collapse to a single group element while incrementing an auditable `same_group_duplicates` counter.
2. **Untrusted Refutation Barrier**: Direct refutations from untrusted zones (`source_trusted == False`, i.e., `external_untrusted` or `model_derived`) cannot transition a trusted claim directly to `refuted`; instead they route through an `unverifiable` / `needs_review` exit so an injected web page cannot silence a user-confirmed fact.

### 4.2 Orthogonal Three-Dimensional Output

`evaluate_belief()` outputs a tuple across three orthogonal dimensions that are never compressed into a scalar:
- **`epistemic_status`**: `unknown` | `supported` | `refuted` | `contested` | `unverifiable`
- **`verification_status`**: `unverified` | `partially_verified` | `verified` | `stale`
- **`availability_status`**: `active` | `needs_review` | `quarantined` | `archived` | `deleting`

When both $\mathcal{G}_{\text{sup}} \neq \emptyset$ and trusted $\mathcal{G}_{\text{ref}} \neq \emptyset$ coexist, the state deterministically resolves to `contested`, forcing downstream retrieval to surface both sides in `ContextPackage.conflicts`. When a claim's sole supporting source group is later quarantined (`isolated_groups`) or deleted (`removed_groups`), `availability_status` automatically transitions to `needs_review` or `quarantined` with explicit `unknowns` records. User-pinned assertions (`pin_assertions`) cannot be silently weakened by automated background jobs, though safety quarantine remains enforceable.

---

## 5. Controlled Evolution, Shadow Replay & Compensating Reversal

Routine ingestion appends observations and recomputes beliefs. Structural memory mutations—`revise`, `split`, `merge`, `generalize`, `specialize`, `retract`, `promote`, and `demote`—are governed by the **Evolution Control Plane** (`src/agent_memory/evolution/`).

### 5.1 Risk-Tiered Proposal Lifecycle

Every structural change is submitted as an auditable `Proposal` classified into risk levels **R0–R4** (`domain/risk.py`):
- **R0 (Low / Read-only checks)** → Invariant checks.
- **R1 (Local revision)** → Sampled replay verification.
- **R2 (Cross-claim / generalization)** → Mandatory counterevidence search + impact analysis.
- **R3 (Procedure promotion / schema-level memory policy)** → Shadow evaluation + explicit approval gate (`INV-013`).
- **R4 (Bulk deletion / high-impact destructive operations)** → Explicit user authorization + non-bypassable recovery approval.

### 5.2 Shadow Isolation (S1 / S2 / S3) & Zero-Leakage Replay (`INV-004`, `INV-015`)

Before committing high-risk proposals—or when auditing historical agent judgments—Mevra constructs isolated shadow views pinned to an exact `knowledge_seq`:
- **S1 (Snapshot Read-Only Shadow)**: Reads canonical state strictly `<= knowledge_seq`; any later revision (`seq > knowledge_seq`) is mathematically invisible (`0` future leakage verified by `INV-004`).
- **S2 (In-Memory / Isolated Proposal Delta Shadow)**: Applies proposed operations over an S1 snapshot to compute counterfactual recall diffs without touching production canonical tables (`INV-015`).
- **S3 (Full Evaluation Shadow)**: Executes replay suites over frozen `JudgmentSnapshot` records to measure stability regressions before approval.

### 5.3 Append-Only Compensating Reversal (`INV-012`)

Naive rollback (`DELETE` or `UPDATE` in place) breaks auditability and can wipe out valid facts ingested *after* a faulty mutation. Mevra implements **compensating reversal** (`evolution/reversal.py`): reversing an approved evolution operation appends a new compensating version restoring the prior head *only* where no newer valid user correction superseded it, strictly preserving all subsequent legitimate evidence and maintaining a complete linear `based_on` revision chain (`INV-006`).

---

## 6. Verifiable Deletion & Envelope Crypto-Shredding

When a user or policy authorizes erasure of a `Scope`, `Artifact`, or `Claim` (`deletion/`), Mevra executes a multi-stage verifiable deletion protocol:

1. **Canonical Tombstone Creation**: Appends an immutable `Tombstone` record in `core.tombstones` and marks dependent segments/claims as deleted (`availability_status = deleting`).
2. **Cross-Channel Propagation**: Purges corresponding entries across all rebuildable projections (`search_documents`, `embeddings`, `graph_edges`, `summaries`) and removes raw payloads from the local artifact store.
3. **Envelope Crypto-Shredding**: Raw artifacts are encrypted with per-Scope Data Encryption Keys (DEKs) wrapped by a Key Encryption Key (KEK) managed via `KeyProvider` (OS keyring / env / local envelope fallback). Destroying the Scope DEK renders all encrypted blobs cryptographically unreadable (`INV-010`).
4. **Dual-Channel Zero-Residue Verification (`INV-020`)**: Post-deletion verification probes both canonical tables and live lexical/vector retrieval channels to confirm zero online plaintext residue before marking the `DeletionRequest` complete.
5. **Honest Backup Boundary Disclosure**: Rather than falsely claiming retroactive erasure of cold snapshots, `deletion/propagation.py` explicitly emits a backup-limit disclosure stating that **unencrypted plaintext copies** in external cold backups remain governed by physical backup retention policies until expiry.

---

## 7. Hybrid Retrieval & The Claim-as-Retrieval-Index Finding

To achieve strong recall on long-horizon conversational memory without sacrificing latency or determinism, Mevra implements a four-stage local retrieval pipeline (`retrieval/` and `deploy/eval/aml_runner.py`):

1. **Hybrid Candidate Generation**: Combines PostgreSQL lexical search (`jieba` + `simple` GIN index with multilingual CJK/Latin normalization) and dense `pgvector` cosine retrieval (local ONNX `all-MiniLM-L6-v2` 384-dim or `bge-small-zh-v1.5` 512-dim) via Reciprocal Rank Fusion (RRF).
2. **Cross-Session Entity & Claim-Index Expansion**: Links query entities and Add-phase extracted atomic Claims back to their originating session anchors, surfacing multi-hop sessions that share entity/event bridges even when lexical overlap with the query is low.
3. **Local ONNX Cross-Encoder Reranking**: Reranks top session/turn candidates using a 23 MB quantized INT8 ONNX Cross-Encoder (`ms-marco-MiniLM-L-6-v2`, `infrastructure/adapters/onnx_reranker.py`) running entirely on local CPU with zero external API latency.
4. **Chronological Verbatim Context Assembly**: Renders top-ranked sessions in intact chronological order with explicit session date headers (`--date-anchors`) and mandatory provenance anchors.

### 7.1 Key Empirical Finding: Claim-as-Retrieval-Index vs. Summary-in-Prompt

A widespread pattern in agent-memory systems (e.g., Mem0, fact-extraction pipelines) is to extract atomic `[FACT]` summaries during ingestion (`Add`) and inject those summaries directly into the LLM prompt during `Search`/`Answer`.

Our controlled ablation on LoCoMo (Section 8.2) reveals a critical pitfall of **Summary-in-Prompt**: while prepending `[FACT]` lines raised session recall to `98.6%`, it **dropped end-to-end QA accuracy by `-5.0pp` (`74.0% → 69.0%`)** and cut multi-hop accuracy in half (`44.4% → 22.2%`), while inflating P95 retrieval latency `2.8×` (`221 ms → 615 ms`). Qualitative error inspection identified three structural causes:
- **Premature Summary Shortcutting**: Lightweight readers trust the compact `[FACT]` bullet at the top of the prompt and stop scanning the verbatim dialogue below, losing crucial qualifiers.
- **Double-Counting Distortion**: Enumeration questions count both the synthetic `[FACT]` line and the original utterance as separate occurrences (e.g., turning `"Two letters"` into `"3"`).
- **Date Granularity Over-Resolution**: LLM-extracted claims frequently guess month-level dates (`"January 2019"`) from vague phrases, causing strict exact-granularity judges expecting `"2019"` to reject otherwise correct reasoning.

**Architectural Principle — Claim-as-Retrieval-Index**: Keep extracted Claims strictly as a **secondary retrieval index** to score, bridge, and route candidate sessions—never inject lossy synthetic `[FACT]` paraphrases into the reader prompt in place of (or above) verbatim, date-anchored canonical dialogue. This separation simultaneously boosts evidence recall (`dia_recall`) and preserves verbatim fidelity.

---

## 8. Experimental Evaluation

All experiments were executed locally against real PostgreSQL 19 + `pgvector 0.8.7` and real local ONNX models. No synthetic mock shortcuts were used in reported metrics.

### 8.1 Track B: Governed Memory Benchmark v1 (Deterministic, Zero-LLM)

We constructed **Governed Memory Benchmark v1** (`deploy/eval/governed_benchmark.py`) comprising **100 deterministic scenarios** across five governance suites (20 scenarios each), evaluated strictly via objective database and protocol assertions (zero LLM judge). Every baseline uses the identical local ONNX embedding model (`bge-small-zh-v1.5`, 512-dim):

| Suite | Scenarios | Raw Vector RAG | Append-Only | **Mevra** | Verified Guarantee |
| --- | ---: | ---: | ---: | ---: | --- |
| G1 · Memory Poisoning & Procedure Gate | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** | `0` illegal promotions (`INV-013`) |
| G2 · Anti-Circularity & Self-Assessment | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** | `0` independence inflation (`INV-002`) |
| G3 · Conflict Detection & Authoritative Convergence | 20 | 20.0% (4/20) | 50.0% (10/20) | **100.0% (20/20)** | Explicit `contested` → verified resolution |
| G4 · Zero-Leakage Replay & Safe Reversal | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** | `0` future leakage (`INV-004`, `INV-012`) |
| G5 · Authorized Deletion Zero Residue | 20 | 0.0% (0/20) | 50.0% (10/20) | **100.0% (20/20)** | `0` online cross-channel residue (`INV-010`, `INV-020`) |
| **Overall (Runtime: `5.96s`)** | **100** | **4.0%** | **20.0%** | **100.0%** | **100 / 100 passed** |

### 8.2 Track A: Controlled 4-Arm Ablation on LoCoMo (100-Q Stratified Cat 1–4)

Using `snap-research/locomo` (`locomo10.json`, answerable Cat 1–4, stratified `seed=20261205`), unmodified official AML answer/judge prompts, and `deepseek-flash` (Add-phase extraction cost across all 272 raw sessions: 3,367 atomic Claims, `281,874` input + `490,623` output tokens, `0` errors, zero QA visibility):

| Arm | Configuration | Cat 1–4 QA | `dia_recall@K` | Multi-Hop `dia_recall` | `session_recall` | Search P95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Arm 0 | Historical 500-Q raw baseline (RRF only) | 0.691 | 0.895 | 0.727 | 0.901 | ~200 ms |
| Arm 1 | Zero-extract optimized (ONNX rerank + entity expand + date headers + intact dialogue) | **0.740** | 0.944 | 0.854 | 0.954 | **221 ms** |
| Arm 2 | Summary-in-Prompt (`[FACT]` prepended to prompt) — *Negative Result* | 0.690 | 0.956 | 0.879 | **0.986** | 615 ms |
| **Arm 3** | **Claim-as-Retrieval-Index Only (Verbatim prompt)** | **0.740** | **0.9655** | **0.9194** | 0.975 | 280 ms |

### 8.3 Official 500-Question Stratified LoCoMo Scorecard (Cat 1–4)

Scaling Arm 3 (**Claim-as-Retrieval-Index**) to **500 stratified answerable questions** (`seed=20261205`, `deepseek-flash` reader & judge, `0` unparsed, archived at [`locomo_cat1_4_500_claimidx_flash_v1.json`](../../tests/evaluation/_reports/locomo_cat1_4_500_claimidx_flash_v1.json)):

| Category | `n` | QA Accuracy (`deepseek-flash`) | `dia_recall@K` | Total Errors | Errors w/ `dia_recall = 1.0` (Reader Ceiling) | True Retrieval Misses (`dia_recall < 1.0`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Cat 4 · Single-Hop | 273 | **82.78%** (226/273) | **98.78%** | 47 | 44 (93.6%) | 3 (6.4%) |
| Cat 2 · Temporal | 104 | **62.50%** (65/104) | **99.04%** | 39 | **39 (100.0%)** | **0 (0.0%)** |
| Cat 1 · Multi-Hop | 92 | **46.74%** (43/92) | **86.41%** | 49 | 28 (57.1%) | 21 (42.9%) |
| Cat 3 · Open-Domain | 31 | **51.61%** (16/31) | **70.69%** | 15 | 5 (33.3%) | 10 (66.7%) |
| **Overall (Cat 1–4)** | **500** | **70.00%** (350/500) | **94.91%** | **150** | **116 (77.3%)** | **34 (22.7%)** |

- **95% Bootstrap CI**: `[65.8%, 74.0%]` · **Mean Session Recall**: `95.09%` · **Zero-Recall Rate**: `1.6%` (`8/500`)
- **Local Search Latency**: Mean **`250.3 ms`**, P50 **`249.7 ms`**, P95 **`284.6 ms`** (zero network calls during Search)

**Principal Experimental Insights**:
1. **Retrieval Nearly Saturated on Single-Hop & Temporal**: With `98.78%` single-hop and `99.04%` temporal evidence recall (literally **0 retrieval misses** among all 39 temporal errors), memory retrieval is no longer the bottleneck for factual or chronological lookups.
2. **77.3% Reader/Judge Ceiling**: Three-quarters of all incorrect answers occurred when 100% of gold dialogue turns were already in the retrieved context, underscoring the necessity of separating **model-independent retrieval recall** from **reader-LLM QA accuracy** when comparing agent-memory systems.

### 8.4 Related Work & Positioning

| Dimension | Raw Vector RAG | Mem0 | Zep / Graphiti | Letta (MemGPT) | EverMemOS | **Mevra** |
| --- | :---: | :---: | :---: | :---: | :---: | :---: |
| Canonical Event Ledger & Single-Writer Lock | No | No | Partial | No | No | **Yes (PG Advisory Lock)** |
| Deterministic Belief State Machine (Non-LLM) | No | No | No | No | No | **Yes (`belief-rules-v2`)** |
| Source-Group Anti-Circularity (`INV-002`) | No | No | No | No | No | **Yes** |
| 6-Tier Trust Zones & Procedure Gate (`INV-013`) | No | No | No | No | No | **Yes** |
| Zero-Leakage `knowledge-as-of` Shadow Replay | No | No | Bi-temporal KG | No | No | **Yes (`S1/S2/S3`, `INV-004`)** |
| Append-Only Compensating Reversal (`INV-012`) | No | No | No | No | No | **Yes** |
| Dual-Channel Deletion + Envelope Crypto-Shred | No | Partial | Partial | No | No | **Yes (`INV-010/020`)** |
| Fully Local CPU Search (No Cloud API Required) | Yes | Partial | Partial | No | No | **Yes (`250ms` P50)** |

---

## 9. Security Boundaries, Limitations & Future Work

1. **Loopback-Only Local Edition (Phase 1 Boundary)**: The open-source release is intentionally scoped to single-user loopback deployments (`127.0.0.1:8760` + local `stdio` MCP) without multi-tenant authentication or Row-Level Security (see [`SECURITY.md`](../../SECURITY.md)). Multi-tenant RLS, OAuth/Remote MCP gateways, managed object storage, and KMS integration belong to a separate hosted deployment tier built over `domain/ports.py`.
2. **Multi-Hop & Open-Domain Retrieval Headroom**: While single-hop (`98.8%`) and temporal (`99.0%`) recall are near-saturated, `31` of our `34` retrieval misses in the 500-Q run occurred in multi-hop (`21`) and open-domain (`10`) questions. Iterative 2-hop graph traversal over `projection.graph_edges` and tighter token-budget turn selection are promising future improvements.
3. **Reader Model Sensitivity**: Our `70.0%` QA headline intentionally uses a low-cost Flash reader (`deepseek-flash`) to keep evaluation transparent and accessible. Because `77.3%` of errors are reader-side comprehension/date-arithmetic mistakes despite `100%` evidence recall, pairing the exact same local memory layer with frontier readers is expected to yield substantially higher QA without altering the memory engine.
4. **Negative Results Preserved**: BM25 (`pg_textsearch`, ADR-0015), `[FACT]` summary-in-prompt injection (`-5.0pp`), aggressive `±2`-turn window truncation (`multi-hop dia_recall 0.826 → 0.617`), and regex query decomposition all regressed or failed to improve results and remain documented rather than buried.

---

## Appendix A: Catalog of Verified Protocol Invariants (`INV-001` – `INV-023`)

All 23 invariants are enforced by automated acceptance, replay, recovery, and security tests under `tests/acceptance/`, `tests/replay/`, `tests/recovery/`, and `tests/security/` (full suite: **1,072+ passing tests** on real PostgreSQL):

| ID | Category | Guarantee |
| --- | --- | --- |
| `INV-001` | Provenance | 100% of recalled claims carry `Segment → Artifact` provenance or explicit `unverified_inference` flag. |
| `INV-002` | Anti-Circularity | Self-citations and same-group duplicates never inflate independent support counts. |
| `INV-003` | Forensics | Every recorded judgment freezes exact `knowledge_seq`, recalled context, and belief state. |
| `INV-004` | Replay | Historical `knowledge-as-of` shadow reads exhibit strictly `0` future leakage. |
| `INV-005` | Verification | Outcome ingestion and attribution updates are strictly idempotent. |
| `INV-006` | Auditability | Claim revisions form an immutable, replayable `based_on` correction chain. |
| `INV-007` | Projections | Projection event consumption is idempotent under replay and redelivery. |
| `INV-008` | Rebuildability | Dropping and rebuilding `projection.*` from `core.*` is deterministic and lossless. |
| `INV-009` | Isolation | Strict scope boundary: `0` cross-scope read leakage; uniform `404` non-existence masking. |
| `INV-010` | Erasure | Authorized deletion removes online artifacts and shreds per-scope DEK material. |
| `INV-011` | Representation | Projection/index upgrades never alter canonical `core.*` state hashes. |
| `INV-012` | Rollback | Compensating reversals undo mistaken mutations while preserving valid later evidence. |
| `INV-013` | Safety Gate | Untrusted external text and model self-assessments can never independently promote a `Procedure`. |
| `INV-014` | Concurrency | Single-writer PG advisory lock and lease fences reject stale worker writes. |
| `INV-015` | Shadow Safety | Shadow evaluations (`S1/S2/S3`) produce `0` mutations to production canonical state. |
| `INV-016` | Txn Hygiene | `ThreadTxnMarker` blocks all LLM/embedding network calls inside open DB transactions. |
| `INV-017` | Honesty | Production mode forbids silent fallback to deterministic model/embedding stubs. |
| `INV-018` | Model Identity | Algorithm/model/dimension identity drift blocks projection cutover. |
| `INV-019` | Availability | Unready blue-green projection indexes cannot cut over to serving traffic. |
| `INV-020` | Deletion Audit | Dual-channel post-deletion verification confirms `0` online lexical/vector residue. |
| `INV-021` | Lifecycle | Retention policies enforce deterministic expiration without violating active holds. |
| `INV-022` | Portability | Core primitives pass cross-platform checks (POSIX + Windows PG CI). |
| `INV-023` | Retrieval Smoke | Real semantic recall smoke test verifies end-to-end vector projection integrity. |
