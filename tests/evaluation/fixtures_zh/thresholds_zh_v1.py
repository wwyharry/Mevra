"""预登记基准阈值（文档 19.5：阈值预登记在 fixtures，不设跨数据集最优常数）。

这些下限在基准运行前登记，**不得根据实测结果回调**；基准起步版（v1）阈值
面向检索协议正确性（反证/冲突不被吞、过滤不泄露、原因可解释），不追求
跨数据集最优质量常数。语料/查询/阈值任一变化必须升级 BENCHMARK_VERSION。
"""

from __future__ import annotations

from agent_memory.retrieval.benchmark import BenchmarkThresholds

#: 预登记阈值（起步版；升版本时以新文件维护，不覆盖历史）
THRESHOLDS_ZH_V1 = BenchmarkThresholds(
    min_key_evidence_recall=0.70,
    min_counterevidence_recall=0.70,
    min_conflict_recall=0.70,
    min_post_filter_true_recall=0.60,
    min_explainability_rate=0.95,
)

__all__ = ["THRESHOLDS_ZH_V1"]
