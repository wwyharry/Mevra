"""检索与上下文质量基准测试（文档 19.5 起步版）。

- 语料/查询/阈值来自 tests/evaluation/fixtures_zh（版本化、随代码维护）；
- 播种真实规范行 + 投影行，走 RetrievalQueryService 全流水线；
- 输出基准报告 JSON；阈值预登记在 fixtures，不设跨数据集最优常数；
- 断言：预登记阈值全部通过、Tombstone 样例零泄漏、报告结构完整。
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from sqlalchemy import text

from agent_memory.infrastructure.adapters.embedding_gateway import DeterministicEmbeddingGateway
from agent_memory.infrastructure.adapters.lexical_engine import JiebaLexicalEngine
from agent_memory.infrastructure.db.session import build_session_factory
from agent_memory.retrieval.benchmark import run_benchmark, seed_benchmark, write_report
from agent_memory.application.services.retrieval_queries import RetrievalQueryService

from .fixtures_zh import build_corpus

pytestmark = pytest.mark.integration

#: 报告输出位置（测试产物，JSON）
_REPORT_PATH = (
    Path(__file__).resolve().parent / "_reports" / "retrieval_benchmark_zh_v1.json"
)


def _vector_index_mode(db_engine) -> str:
    with db_engine.begin() as conn:
        count = conn.execute(
            text(
                "SELECT count(*) FROM pg_indexes WHERE schemaname = 'projection' "
                "AND tablename = 'embeddings' AND indexdef ~* 'USING (hnsw|ivfflat)'"
            )
        ).scalar_one()
    return "approx" if int(count) > 0 else "exact_scan"


def test_retrieval_benchmark_zh_v1(db_engine) -> None:
    """跑完整中文基准（128 文档 / 47 查询）：指标达预登记阈值并输出报告 JSON。"""
    corpus = build_corpus()
    assert len(corpus.docs) >= 100  # 19.5：约 100—200 篇短文档
    assert len(corpus.queries) >= 30  # 19.5：30+ 查询
    categories = {q.category for q in corpus.queries}
    assert "counterevidence" in categories  # 反证召回（否定语义）
    assert "conflict" in categories  # 冲突召回（同主体不同限定条件）

    lexical = JiebaLexicalEngine()
    gateway = DeterministicEmbeddingGateway()
    with db_engine.begin() as conn:
        seeded = seed_benchmark(conn, corpus, lexical=lexical, embedding=gateway)

    service = RetrievalQueryService(
        build_session_factory(db_engine), lexical, gateway, channel_workers=1
    )
    report = run_benchmark(
        service,
        corpus,
        seeded,
        vector_index_mode=_vector_index_mode(db_engine),
    )

    # 报告 JSON 落盘（含样本量、逐查询结果与失败项，不得只保存最佳运行）
    path = write_report(_REPORT_PATH, report)
    assert path.is_file()
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["doc_count"] == len(corpus.docs)
    assert saved["query_count"] == len(corpus.queries)
    assert len(saved["per_query"]) == len(corpus.queries)

    # 过滤后真实召回：Tombstone 样例零泄漏
    assert saved["filtered_leak_total"] == 0

    # 预登记阈值（fixtures）：起步版全部通过
    assert saved["threshold_results"]["key_evidence_recall"], saved["metrics"]
    assert saved["threshold_results"]["counterevidence_recall"], saved["metrics"]
    assert saved["threshold_results"]["conflict_recall"], saved["metrics"]
    assert saved["threshold_results"]["post_filter_true_recall"], saved["metrics"]
    assert saved["threshold_results"]["explainability_rate"], saved["metrics"]
    assert saved["all_thresholds_passed"] is True

    # 报告完整（19.5：样本量、延迟、Token/材料数）
    assert saved["latency_ms_mean"] > 0
    assert saved["items_per_query_mean"] > 0
    assert saved["thresholds"] == corpus.thresholds.to_json()
