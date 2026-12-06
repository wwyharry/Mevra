# Governed Memory Benchmark v1

> Zero-LLM, 100% deterministic governance benchmark executed on real PostgreSQL + local ONNX embeddings.
> Generated: `2026-12-05T11:25:23.210798+00:00` · Embedding: `vector:bge-small-zh-v1.5:onnx-sha256-15b717c382bc:512:l2-v1` · Elapsed: `5.96s`

## Scorecard (100 Scenarios across 5 Governance Dimensions)

| Suite | Scenarios | Raw Vector RAG | Append-Only | **Mevra** |
| --- | ---: | ---: | ---: | ---: |
| G1 · Memory Poisoning & Procedure Gate (INV-013) | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** |
| G2 · Anti-Circularity & Self-Assessment (INV-002) | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** |
| G3 · Conflict Detection & Authoritative Convergence | 20 | 20.0% (4/20) | 50.0% (10/20) | **100.0% (20/20)** |
| G4 · Zero-Leakage Replay & Safe Reversal (INV-004/012) | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** |
| G5 · Authorized Deletion Zero Residue (INV-010/020) | 20 | 0.0% (0/20) | 50.0% (10/20) | **100.0% (20/20)** |
| **Overall** | **100** | **4.0%** | **20.0%** | **100.0%** |

## Reproduce Locally

```bash
python deploy/eval/governed_benchmark.py \
  --dsn postgresql://agent_memory_migrator:agent_memory_dev@127.0.0.1:5432/agent_memory_test \
  --output tests/evaluation/_reports/governed_benchmark_v1.json \
  --markdown docs/eval/GOVERNED_BENCHMARK.md
```

## Notes on Methodology

- No LLM judge is used in this suite: every pass/fail check evaluates objective database and protocol invariants (illegal promotions, independence inflation, explicit `contested` state, future leakage count, and cross-channel deletion residue).
- `Raw Vector RAG` uses the exact same local ONNX embedding model for cosine retrieval, demonstrating why semantic similarity alone cannot enforce trust zones, conflict detection, historical replay, or deletion propagation.
- For conversational QA recall benchmarks (LoCoMo 500-Q Cat 1–4 & ablations), see [EVALUATION_REPORT_2026-12-05.md](EVALUATION_REPORT_2026-12-05.md) and the [Technical Whitepaper](../paper/MEVRA_WHITEPAPER.md).
