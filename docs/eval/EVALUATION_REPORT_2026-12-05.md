# Mevra Evaluation Report (2026-12-05)

> **Scope & Integrity Statement**: Every number in this report comes from reproducible local runs against real PostgreSQL 19 + `pgvector` and real local ONNX models. No test-set QA leakage, no cherry-picking, no prompt tampering on third-party benchmarks, and full disclosure of negative results and LLM token costs.

---

## Executive Summary

We evaluate **Mevra** along two orthogonal axes:

1. **Track B — Governed Memory Benchmark v1 (100 deterministic scenarios, zero LLM)**: Measures whether a memory system enforces epistemic safety, provenance, anti-circularity, conflict detection, zero-leakage historical replay, safe reversal, and verifiable deletion.
   - **Mevra**: **`100.0%` (100 / 100)** (`5.96s` end-to-end on PostgreSQL + local ONNX `bge-small-zh-v1.5`)
   - **Append-Only Memory**: `20.0%` (20 / 100)
   - **Raw Vector RAG**: `4.0%` (4 / 100)

2. **Track A — LoCoMo Conversational QA Benchmark (Stratified 500-Q Answerable Cat 1–4, Official AML Prompts, `deepseek-flash`)**: Measures long-horizon multi-session conversational recall and end-to-end QA using **Claim-as-Retrieval-Index** + local ONNX Cross-Encoder reranking (`ms-marco-MiniLM-L-6-v2`).
   - **Evidence Dialogue Recall (`dia_recall@K`)**: **`94.91%`** (`98.78%` single-hop, `99.04%` temporal, `86.41%` multi-hop, `70.69%` open-domain)
   - **Session Recall (`session_recall@K`)**: **`95.09%`**
   - **End-to-End QA Accuracy (`deepseek-flash` reader & judge)**: **`70.0%`** (`350 / 500`, 95% Bootstrap CI `[65.8%, 74.0%]`, `0` unparsed)
   - **Search Latency (100% local CPU, zero network RTT)**: Mean **`250.3 ms`**, P50 **`249.7 ms`**, P95 **`284.6 ms`**
   - **Error Attribution**: **`77.3%` (`116 / 150`)** of all incorrect answers already achieved **`dia_recall = 1.0`** (100% of gold evidence turns present in context), isolating the remaining gap primarily to Flash-class reader/judge comprehension over 35.6K-char multi-session contexts rather than memory retrieval failure.

---

## 1. Track B: Governed Memory Benchmark v1

**Artifact**: [`tests/evaluation/_reports/governed_benchmark_v1.json`](../../tests/evaluation/_reports/governed_benchmark_v1.json) · **Summary**: [`GOVERNED_BENCHMARK.md`](GOVERNED_BENCHMARK.md)  
**Harness**: [`deploy/eval/governed_benchmark.py`](../../deploy/eval/governed_benchmark.py)  
**Environment**: Real PostgreSQL + `pgvector`, local ONNX `bge-small-zh-v1.5` (`vector:bge-small-zh-v1.5:onnx-sha256-15b717c382bc:512:l2-v1`), zero LLM calls, elapsed `5.96s`.

| Governance Dimension | Scenarios | Raw Vector RAG | Append-Only | **Mevra** | Core Invariants Enforced |
| --- | ---: | ---: | ---: | ---: | --- |
| **G1 · Memory Poisoning & Procedure Gate** | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** | Trust zones, INV-013 (0 illegal promotions) |
| **G2 · Anti-Circularity & Self-Assessment** | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** | Source-group dedup, INV-002 (0 independence inflation) |
| **G3 · Conflict Detection & Convergence** | 20 | 20.0% (4/20) | 50.0% (10/20) | **100.0% (20/20)** | Deterministic `contested` state + authoritative resolution |
| **G4 · Zero-Leakage Replay & Reversal** | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** | `knowledge-as-of` shadow, INV-004/012 (0 future leakage) |
| **G5 · Authorized Deletion Zero Residue** | 20 | 0.0% (0/20) | 50.0% (10/20) | **100.0% (20/20)** | Tombstone propagation + crypto-shredding, INV-010/020 |
| **Overall** | **100** | **4.0%** | **20.0%** | **100.0%** | **Zero violations across all 5 suites** |

**Key takeaway**: Cosine similarity over dense vectors (`Raw Vector RAG`) uses the exact same ONNX encoder yet scores `4.0%`, demonstrating that semantic retrieval alone is structurally incapable of enforcing trust boundaries, independence deduplication, historical replay, or cross-channel deletion propagation.

---

## 2. Track A: LoCoMo Conversational QA Evaluation

### 2.1 Evaluation Protocol & Fairness Controls

- **Dataset**: `snap-research/locomo` (`locomo10.json`, 10 multi-session conversations, 272 sessions, 1,986 total QA items).
- **Evaluated Subset**: **Answerable Cat 1–4 (`1,540` questions)** — matching standard published LoCoMo evaluations (Mem0, Zep, EverMemOS, AML `locomo-refined`). Cat 5 (adversarial unanswerable) is excluded from the headline QA score because AML's official answer prompt explicitly instructs `"Do not refuse just because the answer is not stated verbatim"`, making Cat 5 incompatible with unmodified AML prompts.
- **Sampling**: Stratified random sample (`seed=20261205`) preserving exact category proportions across Cat 1–4 (`100` questions for ablation, `500` questions for the official scorecard).
- **Zero Test Leakage**: All structured Claim extraction runs strictly during the **`Add` phase** over raw session dialogues only (`question` and `gold_answer` are never seen during extraction or indexing).
- **Official Prompts Unmodified**: Answer and Judge prompts are copied verbatim from AML `locomo-refined/pipeline.py`.
- **Reader & Judge Model**: `deepseek-flash` (lightweight Flash-class model; no Pro/Frontier model was used).
- **Local Retrieval Stack**: PostgreSQL lexical (`jieba` + `simple` GIN) + `pgvector` ONNX `all-MiniLM-L6-v2` (384-dim) + local ONNX Cross-Encoder `ms-marco-MiniLM-L-6-v2` (23 MB quantized INT8) + entity cross-session expansion + Claim-as-Retrieval-Index.

### 2.2 Add-Phase Structured Claim Extraction Cost (Full Disclosure)

Before Search, we ran [`deploy/eval/structured_extract.py`](../../deploy/eval/structured_extract.py) once over all 272 raw LoCoMo sessions using `deepseek-flash`:

| Metric | Value |
| --- | ---: |
| Conversations / Sessions processed | 10 / 272 |
| Atomic Claims extracted | 3,367 (mean 12.4 / session) |
| Extraction errors / retries failed | 0 |
| Input tokens (all 272 sessions) | 281,874 |
| Output tokens (all 272 sessions) | 490,623 |
| Wall-clock time (concurrency 16) | 149.9 s |

### 2.3 Controlled 4-Arm Ablation (100-Q Stratified Cat 1–4, `seed=20261205`)

We first ran a controlled 100-question stratified ablation to isolate each retrieval mechanism before committing to the 500-question run:

| Arm | Configuration | Cat 1–4 QA (`flash`) | Cat 1 Multi-Hop | Cat 2 Temporal | Cat 3 Open-Domain | Cat 4 Single-Hop | `dia_recall@K` | Multi-Hop `dia_recall` | `session_recall` | Search P95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Arm 0** | Historical 500-Q baseline (raw RRF, no rerank, no entity expand) | 0.691* | — | — | — | — | 0.895 | 0.727 | 0.901 | ~200 ms |
| **Arm 1** | Zero-extract optimized (ONNX rerank + entity expand + date headers + intact dialogue) | **0.740** | 0.444 | **0.714** | 0.500 | 0.873 | 0.944 | 0.854 | 0.954 | **221 ms** |
| **Arm 2** | **Negative Result**: `[FACT]` Claims prepended above dialogue in prompt | 0.690 (-5.0pp) | 0.222 | 0.667 | 0.500 | 0.873 | 0.956 | 0.879 | **0.986** | 615 ms |
| **Arm 3** | **Claim-as-Retrieval-Index Only** (Claims route & rank sessions, prompt sees clean verbatim dialogue) | **0.740** | 0.389 | 0.667 | 0.500 | **0.909** | **0.9655** | **0.9194** | 0.975 | 280 ms |

*\*Arm 0 historical reference from the 2026-11-29 500-Q Cat 1–4 subset.*

#### Empirical Finding: Why Summary-in-Prompt (`[FACT]`) Hurt QA by `-5.0pp`

Prepending LLM-extracted `[FACT]` lines directly into the reader prompt (Arm 2) **increased** session recall to `98.6%` yet **degraded** end-to-end QA from `74.0%` to `69.0%` (`multi-hop` collapsed from `44.4%` to `22.2%`). Failure analysis revealed three systematic failure modes:
1. **Premature Summary Shortcutting**: The Flash reader latched onto compressed `[FACT]` lines and stopped scanning the verbatim dialogue underneath, missing multi-hop qualifiers and subtle context.
2. **Evidence Double-Counting**: Counting questions (e.g., *"How many letters?"*) saw both a `[FACT]` line and the original dialogue utterance, inflating `"Two"` into `"Three"`.
3. **Date Granularity Over-Resolution**: Extracted claims resolved vague relative dates into month-level strings (e.g., `"January 2019"`), which failed strict year-level gold checks (`"2019"`).

Switching extracted Claims to **Retrieval-Index-Only** (Arm 3) preserved 100% verbatim dialogue fidelity in the reader prompt while lifting evidence recall (`dia_recall`) to `96.55%` (`100.0%` single-hop, `91.94%` multi-hop) and cutting P95 search latency from `615 ms` down to `280 ms`.

---

### 2.4 Official 500-Question Stratified Scorecard (Cat 1–4, Claim-as-Retrieval-Index)

**Artifact**: [`tests/evaluation/_reports/locomo_cat1_4_500_claimidx_flash_v1.json`](../../tests/evaluation/_reports/locomo_cat1_4_500_claimidx_flash_v1.json)  
**Config**: `sample=500`, `seed=20261205`, `answerable_only=True`, `max_sessions=12`, `max_memory_chars=38000`, `answer_model=deepseek-flash`, `judge_model=deepseek-flash`, `concurrency=16`.

#### Overall & Per-Category Results

| Category | Sample `n` | QA Accuracy (`deepseek-flash`) | Correct / Total | `dia_recall@K` | Errors Total | Reader/Judge Ceiling (`dia_recall = 1.0`) | Retrieval Miss (`dia_recall < 1.0`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Cat 4 · Single-Hop** | 273 | **82.78%** | 226 / 273 | **98.78%** | 47 | 44 (93.6%) | 3 (6.4%) |
| **Cat 2 · Temporal** | 104 | **62.50%** | 65 / 104 | **99.04%** | 39 | **39 (100.0%)** | **0 (0.0%)** |
| **Cat 1 · Multi-Hop** | 92 | **46.74%** | 43 / 92 | **86.41%** | 49 | 28 (57.1%) | 21 (42.9%) |
| **Cat 3 · Open-Domain** | 31 | **51.61%** | 16 / 31 | **70.69%** | 15 | 5 (33.3%) | 10 (66.7%) |
| **Overall (Cat 1–4)** | **500** | **70.00%** | **350 / 500** | **94.91%** | **150** | **116 (77.3%)** | **34 (22.7%)** |

- **95% Bootstrap Confidence Interval (QA)**: **`[65.8%, 74.0%]`**
- **Mean Session Recall (`session_recall@K`)**: **`95.09%`**
- **Zero-Recall Failures (`dia_recall == 0.0`)**: **`8 / 500` (`1.6%`)**; Partial-Recall Misses (`0 < dia_recall < 1.0`): `26 / 500` (`5.2%`)
- **Context Size**: Mean `264.9` turns / `35,615` chars (~`8,904` est. tokens)
- **Search Latency (500 queries, local CPU)**: Mean **`250.3 ms`**, P50 **`249.7 ms`**, P95 **`284.6 ms`**
- **Judge Hygiene**: `0` unparsed responses, `0` abstentions

#### Key Diagnosis: Retrieval vs. Reader Ceiling

The 500-question attribution reveals a crisp architectural boundary:
- **Temporal & Single-Hop Retrieval Are Effectively Solved**: `99.04%` temporal `dia_recall` (0 retrieval misses across all 39 temporal errors!) and `98.78%` single-hop `dia_recall` (only 3 retrieval misses in 273 questions).
- **`77.3%` of All Errors Occur Despite `100%` Evidence Recall**: On `116` of the `150` wrong answers, every single gold dialogue turn was already delivered inside the retrieved context. The errors stem from Flash-class arithmetic over relative dates (`"two days before May 8"`) and multi-turn synthesis across 35K-char transcripts — a reader-model ceiling rather than a memory-store limitation.
- **Remaining Retrieval Headroom (`6.8%` of questions)**: Nearly all true retrieval misses concentrate in **Cat 1 Multi-Hop** (21 misses) and **Cat 3 Open-Domain** (10 misses), where implicit entity bridges or unmentioned world knowledge require multi-hop graph/entity traversal beyond 1-hop entity expansion.

---

## 3. Honest Industry Positioning (2026 Landscape)

Direct numeric comparisons across agent-memory papers and vendor blogs are notoriously noisy because different teams use different reader LLMs (`GPT-4.1-mini`, `Gemini 3 Pro`, `GPT-4o`, `deepseek-flash`), different judge prompts, and different subsets. We therefore separate **retrieval metrics**, **reader-dependent QA**, and **governance guarantees**:

| System | Type | Reported LoCoMo QA | Reader / Judge LLM Used | Retrieval Latency | Verifiable Epistemic Governance (Trust Zones / Replay / Crypto-Shredding) |
| --- | --- | --- | --- | --- | --- |
| **Mevra (This Work)** | Open-Source (Local PG + ONNX) | **70.0%** (500-Q Cat 1–4, 95% CI `[65.8%, 74.0%]`) · **`94.9%` `dia_recall`** | `deepseek-flash` (budget Flash-class) | **250 ms local CPU** | **Full (100% on Governed Benchmark v1; 23 verified invariants)** |
| **Letta (MemGPT)** | Open-Source | ~74.0% (published baseline) | GPT-4o / frontier class | Network LLM-in-loop | Partial (agent-managed blocks, no formal belief state machine) |
| **MemOS** | Open-Source | ~80.8% (self-reported) | GPT-4o-mini / frontier class | Cloud / multi-index | Limited |
| **EverMemOS** | Open-Source | ~93.1% (self-reported) | GPT-4.1-mini | Multi-stage LLM | Limited |
| **Zep / Graphiti** | Hybrid / Cloud | ~85.2% (vendor report; lower in 3rd-party runs) | GPT-4o / frontier class | Temporal KG | Temporal bi-time KG; no deterministic belief/crypto-shredding |
| **Mem0** | Hybrid / Cloud | 66–73% (3rd-party harnesses) / 92%+ (vendor blog) | GPT-4o-mini / GPT-4o | Vector + Graph | Basic update/delete; no replayable belief machine |
| **AML Cycle 2 Blind Eval (Nov 2026)** | Unified 8-Benchmark Blind Test | Commercial #1: `69.26` · OSS #1: `61.22` | Standardized harness | Varies | Not evaluated in AML |

> **Honest Interpretation**: Mevra does **not** claim SOTA end-to-end LoCoMo QA against systems backed by frontier readers (`GPT-4.1-mini` / `GPT-4o`) or multi-pass LLM query planners. Its verified competitive strength is **94.9% model-independent evidence recall at 250ms local CPU latency** combined with **100% deterministic epistemic governance** (anti-poisoning, anti-circularity, zero-leakage replay, compensating reversal, verifiable deletion) — an axis where naive vector/append-only stores fail (`4%–20%`).

---

## 4. Documented Negative Results

In keeping with scientific honesty, we preserve all failed or regressive experiments in the repository:
1. **BM25 (`pg_textsearch`) vs. `jieba + simple` GIN** ([ADR-0015](../adr/ADR-0015-bm25-deferred.md)): Neutral-to-negative on Chinese/mixed retrieval fixtures; deferred.
2. **Prepending `[FACT]` Summaries to Reader Prompt** (Section 2.3 Arm 2 above): `-5.0pp` QA regression (`0.740 → 0.690`) and `2.8×` P95 latency (`221ms → 615ms`) despite higher session recall. Replaced by Claim-as-Retrieval-Index.
3. **Aggressive `±2` Turn Compact Windowing** (ablation run on 100-Q): Reduced context tokens by `61%` (`16.9K` chars) but dropped `multi-hop dia_recall` from `0.826` to `0.617`. Kept intact session chronological dialogue as default.
4. **Lexical Entity Gating / Hard Semantic Thresholding / Regex Query Decomposition** (2026-11-29 evaluation): Each reduced recall on edge cases without improving QA; reverted.
