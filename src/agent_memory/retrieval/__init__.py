"""Retrieval and ContextPackage subsystem (Design Spec §10): eight-stage retrieval pipeline.

Module layout (corresponding to Design Spec §10.2 stages):
- `plan`: query interpretation and RecallPlan (Stage 1, §10.1 consistency validation)
- `channels` / `recall`: parallel candidate recall (Stage 3, §10.3 / §10.6)
- `canonical_check`: canonical table verification (Stage 4, §10.7 authorization)
- `fusion`: deterministic RRF fusion and deduplication (Stage 5, §10.7)
- `expansion`: evidence and conflict expansion (Stage 6, §10.7)
- `budget`: ranking and budget allocation (Stage 7, §10.7 ranking factor table)
- `package`: ContextPackage assembly and persistence (Stage 8, §10.8, §7.5 watermarks)
- `trace`: RetrievalTrace (§10.9)
- `benchmark`: Chinese retrieval quality benchmark (§19.5)

Service entry point is in `agent_memory.application.services.retrieval_queries`
(`RetrievalQueryService` / `build_retrieval_query_service`).
"""

from agent_memory.retrieval.plan import RecallPlan, build_recall_plan

__all__ = ["RecallPlan", "build_recall_plan"]
