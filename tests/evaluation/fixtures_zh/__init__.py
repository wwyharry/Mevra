"""中文基准 fixtures（文档 19.5）：语料、查询与预登记阈值，随代码维护。"""

from __future__ import annotations

from agent_memory.retrieval.benchmark import BENCHMARK_VERSION, BenchmarkCorpus

from .corpus_zh_v1 import build_docs, build_queries
from .thresholds_zh_v1 import THRESHOLDS_ZH_V1


def build_corpus() -> BenchmarkCorpus:
    """组装版本化基准（文档 + 查询 + 预登记阈值）。"""
    return BenchmarkCorpus(
        version=BENCHMARK_VERSION,
        docs=build_docs(),
        queries=build_queries(),
        thresholds=THRESHOLDS_ZH_V1,
    )


__all__ = ["THRESHOLDS_ZH_V1", "build_corpus"]
