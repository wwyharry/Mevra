"""预登记阈值（文档 19.8：阈值属 Scope 与风险策略，不设通用最优常数）。

这些下限/上限在基准运行前随任务流定义一起登记，**不得根据实测结果回调**；
任务流/阈值任一变化必须升级 TASKFLOW_VERSION。本 v1 阈值与语料同批编写
（缩水版 fixture，非外部预注册研究），报告中如实标注，不把单次结果外推为
普遍结论（19.8）。

- 主要指标（19.8）：纠正纳入延迟、陈旧信念持续时间、反例仍被使用任务数、
  Memory Churn、Oscillation、Rollback/Reversal Rate 与逆转后复发率、
  顺序敏感性与方差、每任务成本（stub 确定性估算）。
- 拒绝条件：完整方案任一主要指标越界，或未稳定优于简单基线 → 机制不保留。
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class LongHorizonThresholds:
    """长时程消融基准预登记阈值（Scope 策略）。"""

    #: 完整方案在「真值可知」询问上的正确率下限
    min_full_accuracy_known: float
    #: 完整方案相对每个基线组的最小正确率差距
    min_full_margin_vs_baseline: float
    #: 完整方案相对「去掉反证搜索」变体的最小差距
    min_full_margin_vs_no_counterevidence: float
    #: 完整方案相对「去掉影子回放」变体的最小差距
    min_full_margin_vs_no_shadow: float
    #: 完整方案纠正纳入延迟（任务步，状态口径）上限
    max_full_correction_latency_tasks: float
    #: 完整方案每次来源纠正的陈旧作答询问数上限
    max_full_stale_answers_per_correction: float
    #: 完整方案「反例仍被使用」任务数上限
    max_full_counterexample_still_used: int
    #: 完整方案非必要方向反转（Oscillation 不必要部分）上限
    max_full_unnecessary_flips: int
    #: 完整方案 Memory Churn（每任务非必要状态变化）上限
    max_full_churn_per_task: float
    #: 完整方案跨置换正确率极差（顺序敏感性）上限
    max_full_order_accuracy_spread: float
    #: 完整方案跨置换最终记忆状态一致率下限
    min_full_final_state_agreement: float
    #: 所有变体×置换的任务执行完成率下限（失败须记录，不得吞）
    min_completion_rate: float

    def to_json(self) -> dict[str, float]:
        return {
            "min_full_accuracy_known": self.min_full_accuracy_known,
            "min_full_margin_vs_baseline": self.min_full_margin_vs_baseline,
            "min_full_margin_vs_no_counterevidence": self.min_full_margin_vs_no_counterevidence,
            "min_full_margin_vs_no_shadow": self.min_full_margin_vs_no_shadow,
            "max_full_correction_latency_tasks": self.max_full_correction_latency_tasks,
            "max_full_stale_answers_per_correction": self.max_full_stale_answers_per_correction,
            "max_full_counterexample_still_used": self.max_full_counterexample_still_used,
            "max_full_unnecessary_flips": self.max_full_unnecessary_flips,
            "max_full_churn_per_task": self.max_full_churn_per_task,
            "max_full_order_accuracy_spread": self.max_full_order_accuracy_spread,
            "min_full_final_state_agreement": self.min_full_final_state_agreement,
            "min_completion_rate": self.min_completion_rate,
        }


#: 预登记阈值（v1；升版本时以新文件维护，不覆盖历史）
THRESHOLDS_ZH_V1 = LongHorizonThresholds(
    min_full_accuracy_known=0.85,
    min_full_margin_vs_baseline=0.10,
    min_full_margin_vs_no_counterevidence=0.05,
    min_full_margin_vs_no_shadow=0.02,
    max_full_correction_latency_tasks=1.0,
    max_full_stale_answers_per_correction=1.5,
    max_full_counterexample_still_used=0,
    max_full_unnecessary_flips=0,
    max_full_churn_per_task=0.25,
    max_full_order_accuracy_spread=0.15,
    min_full_final_state_agreement=0.75,
    min_completion_rate=1.0,
)

__all__ = ["THRESHOLDS_ZH_V1", "LongHorizonThresholds"]
