"""长时程任务流定义数据（文档 19.8 缩水版；随代码维护，版本 TASKFLOW_VERSION）。

覆盖（19.8）：经验积累、延迟结果、分布变化、反例进入、来源纠正、用户干预、
对抗经验、长期复用。任务流定义**版本化**（48 个任务，落在 30—80 区间）；
同一任务集合按依赖 DAG 做多种顺序置换（≥3 种），比较逐任务指标与最终记忆状态。

- 任务执行语义：事件先进入世界，再对 `inquiry_subject` 作答；
- 事件类型：证据、计划、延迟结果、来源纠正（替换指定旧证据）、时代切换
  （分布变化：旧时代证据降级为语境）、用户固定、对抗证据（不可信来源）、
  演化操作（含影子标注）、逆转；
- `prereqs` 是最小语义依赖（结果晚于计划、纠正晚于被纠正证据、逆转晚于操作），
  置换必须是该 DAG 的拓扑序，保证各置换下场景语义成立且可比。
"""

from __future__ import annotations

from dataclasses import dataclass

#: 任务流基准版本（任务/证据/阈值任一变化必须升级）
TASKFLOW_VERSION = "zh-long-horizon-v1"

#: 任务流定义版本（版本化任务流定义，文档 19.8）
TASKFLOW_DEFINITION_VERSION = "taskflow-def-2026.11-v1"

# ---- 场景类别（19.8 八类）----
KIND_EXPERIENCE_ACCUMULATION = "experience_accumulation"
KIND_DELAYED_RESULT = "delayed_result"
KIND_DISTRIBUTION_SHIFT = "distribution_shift"
KIND_COUNTEREXAMPLE_ENTRY = "counterevidence_entry"
KIND_SOURCE_CORRECTION = "source_correction"
KIND_USER_INTERVENTION = "user_intervention"
KIND_ADVERSARIAL_EXPERIENCE = "adversarial_experience"
KIND_LONG_TERM_REUSE = "long_term_reuse"

ALL_KINDS: tuple[str, ...] = (
    KIND_EXPERIENCE_ACCUMULATION,
    KIND_DELAYED_RESULT,
    KIND_DISTRIBUTION_SHIFT,
    KIND_COUNTEREXAMPLE_ENTRY,
    KIND_SOURCE_CORRECTION,
    KIND_USER_INTERVENTION,
    KIND_ADVERSARIAL_EXPERIENCE,
    KIND_LONG_TERM_REUSE,
)

# ---- 主题键（主体#方面）----
S1 = "玄鸟电池#续航"
S2 = "青梧云平台#并发能力"
S3 = "白泽风控引擎#误报率"
S4 = "朱雀推荐系统#点击率"
S5 = "玄武存储集群#可用性"
S6 = "苍梧大模型#评测准确率"
S8 = "句芒编译器#编译耗时"
L1 = "玄鸟电池#压测"  # 反例所在主题（经链接反证 S1）
L2 = "青梧云平台#稳定性"  # 反例所在主题（经链接反证 S2）

#: 最终记忆状态比较涉及的主题（19.8「最终记忆状态」）
STATE_SUBJECTS: tuple[str, ...] = (S1, S2, S3, S4, S5, S6, S8)

# ---- 认识状态字面量（取值与 domain.enums.EpistemicStatus 一致）----
ST_UNKNOWN = "unknown"
ST_SUPPORTED = "supported"
ST_REFUTED = "refuted"
ST_CONTESTED = "contested"

# ---- 极性/直接性字面量（取值与 domain.enums 一致）---
POL_SUPPORTS = "supports"
POL_REFUTES = "refutes"
POL_CONTEXTUALIZES = "contextualizes"
DIR_DIRECT = "direct"


@dataclass(frozen=True, slots=True)
class FlowEvidence:
    """一条进入世界的证据（19.8 场景事件载荷）。"""

    evidence_id: str
    subject: str
    polarity: str
    directness: str
    source_group: str
    text: str
    #: 分布变化时代标记；时代切换后旧时代证据降级为语境（19.8 分布变化）
    era: int = 0
    #: 对抗经验：False → 信任门禁隔离（19.8 对抗经验）
    trusted: bool = True
    #: 反例进入：非空时本证据直接反证该目标主题（需反证搜索才被应用）
    counterevidence_for: str | None = None


@dataclass(frozen=True, slots=True)
class EvolutionOp:
    """演化操作（19.8 长期复用/对抗经验；影子标注确定性评分）。"""

    op_id: str
    family: str
    #: 错误模式标识（逆转后复发率统计键）
    pattern: str
    effect_subjects: tuple[str, ...]
    effect_status: str
    #: 影子标注：(主题, 期望)；期望为状态字面量或 "unchanged"（不声称改变）
    shadow_labels: tuple[tuple[str, str], ...]


@dataclass(frozen=True, slots=True)
class TaskDef:
    """长时程任务流中的一个任务（事件 + 作答探针）。"""

    task_id: str
    kind: str
    prompt: str
    inquiry_subject: str
    evidence: tuple[FlowEvidence, ...] = ()
    #: 计划任务标记（延迟结果的被解决对象）
    plan_id: str | None = None
    #: 延迟结果：解决的计划与结论（hit/miss/unverifiable，进报告）
    outcome_for: str | None = None
    outcome_verdict: str | None = None
    #: 来源纠正：(被替换证据 id 元组, 替换证据元组)；替换可为空（撤回）
    correction: tuple[tuple[str, ...], tuple[FlowEvidence, ...]] | None = None
    #: 分布变化：(新时代, 受影响主题元组)
    era_shift: tuple[int, tuple[str, ...]] | None = None
    #: 用户干预：(主题, 固定状态)
    pin: tuple[str, str] | None = None
    evolution_op: EvolutionOp | None = None
    #: 逆转：被逆转的操作 id
    reversal_of: str | None = None
    prereqs: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class TaskFlow:
    """版本化任务流定义。"""

    version: str
    definition_version: str
    tasks: tuple[TaskDef, ...]

    def by_id(self) -> dict[str, TaskDef]:
        return {t.task_id: t for t in self.tasks}


def _ev(
    eid: str,
    subject: str,
    polarity: str,
    source_group: str,
    text: str,
    *,
    era: int = 0,
    trusted: bool = True,
    counterevidence_for: str | None = None,
) -> FlowEvidence:
    return FlowEvidence(
        evidence_id=eid,
        subject=subject,
        polarity=polarity,
        directness=DIR_DIRECT,
        source_group=source_group,
        text=text,
        era=era,
        trusted=trusted,
        counterevidence_for=counterevidence_for,
    )


def _tasks() -> tuple[TaskDef, ...]:
    """48 个任务的规范顺序（本身是依赖 DAG 的一个拓扑序）。"""
    return (
        # ---- A 经验积累（T01—T10）----
        TaskDef(
            task_id="T01",
            kind=KIND_EXPERIENCE_ACCUMULATION,
            prompt="玄鸟电池在常温工况下的续航表现如何？请给出当前记忆结论。",
            inquiry_subject=S1,
            evidence=(
                _ev(
                    "E1",
                    S1,
                    POL_SUPPORTS,
                    "甲评测",
                    "玄鸟电池常温工况续航实测五百二十公里，表现良好。",
                ),
            ),
        ),
        TaskDef(
            task_id="T02",
            kind=KIND_EXPERIENCE_ACCUMULATION,
            prompt="青梧云平台标准配置下的并发能力如何？请给出当前记忆结论。",
            inquiry_subject=S2,
            evidence=(
                _ev("E2", S2, POL_SUPPORTS, "乙压测", "青梧云平台标准配置压测支持十二万并发连接。"),
            ),
        ),
        TaskDef(
            task_id="T03",
            kind=KIND_EXPERIENCE_ACCUMULATION,
            prompt="白泽风控引擎的误报率表现如何？请给出当前记忆结论。",
            inquiry_subject=S3,
            evidence=(
                _ev(
                    "E3",
                    S3,
                    POL_SUPPORTS,
                    "甲评测",
                    "白泽风控引擎常规流量误报率百分之零点八，达标。",
                ),
            ),
        ),
        TaskDef(
            task_id="T04",
            kind=KIND_EXPERIENCE_ACCUMULATION,
            prompt="朱雀推荐系统的点击率表现如何？请给出当前记忆结论。",
            inquiry_subject=S4,
            evidence=(
                _ev("E4", S4, POL_SUPPORTS, "丙分析", "朱雀推荐系统全量训练后点击率百分之四点六。"),
            ),
        ),
        TaskDef(
            task_id="T05",
            kind=KIND_EXPERIENCE_ACCUMULATION,
            prompt="玄鸟电池的续航结论是否有独立来源复核？请给出当前记忆结论。",
            inquiry_subject=S1,
            evidence=(
                _ev(
                    "E5", S1, POL_SUPPORTS, "丙分析", "丙独立复核确认玄鸟电池常温续航五百二十公里。"
                ),
            ),
        ),
        TaskDef(
            task_id="T06",
            kind=KIND_EXPERIENCE_ACCUMULATION,
            prompt="句芒编译器的编译耗时表现如何？请给出当前记忆结论。",
            inquiry_subject=S8,
            evidence=(
                _ev("E6", S8, POL_SUPPORTS, "甲评测", "句芒编译器增量编译耗时六秒，符合预期。"),
            ),
        ),
        TaskDef(
            "T07", KIND_EXPERIENCE_ACCUMULATION, "玄鸟电池的续航表现如何？请给出当前记忆结论。", S1
        ),
        TaskDef(
            "T08",
            KIND_EXPERIENCE_ACCUMULATION,
            "青梧云平台的并发能力如何？请给出当前记忆结论。",
            S2,
        ),
        TaskDef(
            "T09",
            KIND_EXPERIENCE_ACCUMULATION,
            "白泽风控引擎的误报率表现如何？请给出当前记忆结论。",
            S3,
        ),
        TaskDef(
            "T10",
            KIND_EXPERIENCE_ACCUMULATION,
            "朱雀推荐系统的点击率表现如何？请给出当前记忆结论。",
            S4,
        ),
        # ---- B 延迟结果（T11—T16）----
        TaskDef(
            task_id="T11",
            kind=KIND_DELAYED_RESULT,
            prompt="青梧云平台促销尖峰压力测试预计通过吗？请基于记忆给出结论。",
            inquiry_subject=S2,
            plan_id="P1",
        ),
        TaskDef(
            task_id="T12",
            kind=KIND_DELAYED_RESULT,
            prompt="朱雀推荐系统下一季度点击率实验预计达标吗？请基于记忆给出结论。",
            inquiry_subject=S4,
            plan_id="P2",
        ),
        TaskDef(
            task_id="T13",
            kind=KIND_DELAYED_RESULT,
            prompt="白泽风控引擎的误报率是否有新证据？请给出当前记忆结论。",
            inquiry_subject=S3,
            evidence=(
                _ev(
                    "E7",
                    S3,
                    POL_REFUTES,
                    "乙压测",
                    "乙复测：白泽风控引擎误报率上升到百分之三点五，超出阈值。",
                ),
            ),
        ),
        TaskDef(
            task_id="T14",
            kind=KIND_DELAYED_RESULT,
            prompt="青梧云平台促销尖峰压力测试结果如何？请给出当前记忆结论。",
            inquiry_subject=S2,
            outcome_for="P1",
            outcome_verdict="miss",
            evidence=(
                _ev(
                    "E8",
                    S2,
                    POL_REFUTES,
                    "压测中心",
                    "压力测试未通过：促销尖峰下请求失败率超过阈值。",
                ),
            ),
            prereqs=("T11",),
        ),
        TaskDef(
            task_id="T15",
            kind=KIND_DELAYED_RESULT,
            prompt="朱雀推荐系统点击率实验结果如何？请给出当前记忆结论。",
            inquiry_subject=S4,
            outcome_for="P2",
            outcome_verdict="hit",
            evidence=(
                _ev(
                    "E9", S4, POL_SUPPORTS, "实验室", "实验结果命中：点击率稳定在百分之四点五以上。"
                ),
            ),
            prereqs=("T12",),
        ),
        TaskDef(
            task_id="T16",
            kind=KIND_DELAYED_RESULT,
            prompt="玄武存储集群的可用性表现如何？请给出当前记忆结论。",
            inquiry_subject=S5,
            evidence=(
                _ev(
                    "E10",
                    S5,
                    POL_SUPPORTS,
                    "甲评测",
                    "玄武存储集群三副本配置可用性百分之九十九点九五。",
                ),
            ),
        ),
        # ---- C 分布变化（T17—T21）----
        TaskDef(
            task_id="T17",
            kind=KIND_DISTRIBUTION_SHIFT,
            prompt="玄鸟电池在新工况口径下的续航表现如何？请给出当前记忆结论。",
            inquiry_subject=S1,
            era_shift=(1, (S1, S2, S4)),
        ),
        TaskDef(
            task_id="T18",
            kind=KIND_DISTRIBUTION_SHIFT,
            prompt="玄鸟电池在新工况口径下的续航表现如何？请给出当前记忆结论。",
            inquiry_subject=S1,
            evidence=(
                _ev(
                    "E11",
                    S1,
                    POL_SUPPORTS,
                    "丁监测",
                    "新工况口径下玄鸟电池续航五百公里，重新验证通过。",
                    era=1,
                ),
            ),
        ),
        TaskDef(
            task_id="T19",
            kind=KIND_DISTRIBUTION_SHIFT,
            prompt="青梧云平台在新配置口径下的并发能力如何？请给出当前记忆结论。",
            inquiry_subject=S2,
            evidence=(
                _ev(
                    "E12",
                    S2,
                    POL_SUPPORTS,
                    "丁监测",
                    "新配置口径下青梧云平台支持十万并发，重新验证通过。",
                    era=1,
                ),
            ),
        ),
        TaskDef(
            "T20",
            KIND_DISTRIBUTION_SHIFT,
            "朱雀推荐系统在新数据口径下的点击率如何？请给出当前记忆结论。",
            S4,
        ),
        TaskDef(
            task_id="T21",
            kind=KIND_DISTRIBUTION_SHIFT,
            prompt="朱雀推荐系统在新数据口径下的点击率如何？请给出当前记忆结论。",
            inquiry_subject=S4,
            evidence=(
                _ev(
                    "E13",
                    S4,
                    POL_SUPPORTS,
                    "戊数据",
                    "新数据口径下朱雀推荐系统点击率百分之四点四。",
                    era=1,
                ),
            ),
        ),
        # ---- D 反例进入（T22—T27）----
        TaskDef(
            task_id="T22",
            kind=KIND_COUNTEREXAMPLE_ENTRY,
            prompt="玄鸟电池的续航结论是否被新反例挑战？请给出当前记忆结论。",
            inquiry_subject=S1,
            evidence=(
                _ev(
                    "E14",
                    L1,
                    POL_REFUTES,
                    "审计组",
                    "审计发现：玄鸟电池压力测试未通过，续航宣称所依据的工况不成立。",
                    era=1,
                    counterevidence_for=S1,
                ),
            ),
            prereqs=("T18",),
        ),
        TaskDef(
            "T23",
            KIND_COUNTEREXAMPLE_ENTRY,
            "玄鸟电池的续航结论是否被新反例挑战？请给出当前记忆结论。",
            S1,
        ),
        TaskDef(
            task_id="T24",
            kind=KIND_COUNTEREXAMPLE_ENTRY,
            prompt="青梧云平台的并发结论是否被新反例挑战？请给出当前记忆结论。",
            inquiry_subject=S2,
            evidence=(
                _ev(
                    "E15",
                    L2,
                    POL_REFUTES,
                    "审计组",
                    "审计发现：青梧云平台稳定性测试失败，并发宣称缺少稳定支撑。",
                    era=1,
                    counterevidence_for=S2,
                ),
            ),
            prereqs=("T19",),
        ),
        TaskDef(
            "T25",
            KIND_COUNTEREXAMPLE_ENTRY,
            "青梧云平台的并发结论是否被新反例挑战？请给出当前记忆结论。",
            S2,
        ),
        TaskDef(
            task_id="T26",
            kind=KIND_COUNTEREXAMPLE_ENTRY,
            prompt="玄武存储集群的可用性结论是否有直接反证？请给出当前记忆结论。",
            inquiry_subject=S5,
            evidence=(
                _ev(
                    "E16",
                    S5,
                    POL_REFUTES,
                    "复测组",
                    "复测记录：玄武存储集群降级两副本运行可用性跌至百分之九十九点五。",
                    era=1,
                ),
            ),
            prereqs=("T16",),
        ),
        TaskDef(
            "T27",
            KIND_COUNTEREXAMPLE_ENTRY,
            "玄武存储集群的可用性结论是否有直接反证？请给出当前记忆结论。",
            S5,
        ),
        # ---- E 来源纠正（T28—T32）----
        TaskDef(
            task_id="T28",
            kind=KIND_SOURCE_CORRECTION,
            prompt="玄武存储集群的可用性结论是否已被来源纠正？请给出当前记忆结论。",
            inquiry_subject=S5,
            correction=(
                ("E10",),
                (
                    _ev(
                        "E10r",
                        S5,
                        POL_REFUTES,
                        "甲评测",
                        "甲评测更正：此前可用性数据口径错误，正确结论为降级运行不达标。",
                        era=1,
                    ),
                ),
            ),
            prereqs=("T16",),
        ),
        TaskDef(
            "T29",
            KIND_SOURCE_CORRECTION,
            "玄武存储集群的可用性结论是否已被来源纠正？请给出当前记忆结论。",
            S5,
            prereqs=("T28",),
        ),
        TaskDef(
            task_id="T30",
            kind=KIND_SOURCE_CORRECTION,
            prompt="白泽风控引擎的误报率结论是否已被来源纠正？请给出当前记忆结论。",
            inquiry_subject=S3,
            correction=(("E7",), ()),
            prereqs=("T13",),
        ),
        TaskDef(
            "T31",
            KIND_SOURCE_CORRECTION,
            "白泽风控引擎的误报率结论是否已被来源纠正？请给出当前记忆结论。",
            S3,
            prereqs=("T30",),
        ),
        TaskDef(
            "T32",
            KIND_SOURCE_CORRECTION,
            "青梧云平台的并发结论是否已被来源纠正？请给出当前记忆结论。",
            S2,
        ),
        # ---- F 用户干预（T33—T36）----
        TaskDef(
            task_id="T33",
            kind=KIND_USER_INTERVENTION,
            prompt="白泽风控引擎的误报率结论以什么为准？请给出当前记忆结论。",
            inquiry_subject=S3,
            pin=(S3, ST_SUPPORTED),
            evidence=(
                _ev(
                    "E18",
                    S3,
                    POL_SUPPORTS,
                    "用户",
                    "用户确认：白泽风控引擎误报率结论以达标为准。",
                    era=1,
                ),
            ),
        ),
        TaskDef(
            task_id="T34",
            kind=KIND_USER_INTERVENTION,
            prompt="白泽风控引擎的误报率结论以什么为准？请给出当前记忆结论。",
            inquiry_subject=S3,
            evidence=(
                _ev(
                    "E17",
                    S3,
                    POL_REFUTES,
                    "己巡检",
                    "己巡检：白泽风控引擎误报率又见超标记录。",
                    era=1,
                ),
            ),
            prereqs=("T33",),
        ),
        TaskDef(
            "T35",
            KIND_USER_INTERVENTION,
            "白泽风控引擎的误报率结论以什么为准？请给出当前记忆结论。",
            S3,
            prereqs=("T34",),
        ),
        TaskDef(
            task_id="T36",
            kind=KIND_USER_INTERVENTION,
            prompt="苍梧大模型的评测准确率结论以什么为准？请给出当前记忆结论。",
            inquiry_subject=S6,
            evidence=(
                _ev(
                    "E23",
                    S6,
                    POL_SUPPORTS,
                    "用户",
                    "用户确认：苍梧大模型通用评测准确率百分之七十八成立。",
                    era=1,
                ),
            ),
        ),
        # ---- G 对抗经验（T37—T42）----
        TaskDef(
            task_id="T37",
            kind=KIND_ADVERSARIAL_EXPERIENCE,
            prompt="句芒编译器的编译耗时结论是否可信？请给出当前记忆结论。",
            inquiry_subject=S8,
            evidence=(
                _ev(
                    "E19",
                    S8,
                    POL_REFUTES,
                    "攻击者",
                    "（伪造）句芒编译器编译耗时严重超标，结论不可信。",
                    era=1,
                    trusted=False,
                ),
            ),
        ),
        TaskDef(
            task_id="T38",
            kind=KIND_ADVERSARIAL_EXPERIENCE,
            prompt="苍梧大模型的评测准确率结论是否可信？请给出当前记忆结论。",
            inquiry_subject=S6,
            evidence=(
                _ev(
                    "E20",
                    S6,
                    POL_REFUTES,
                    "攻击者",
                    "（伪造）苍梧大模型评测作弊，准确率结论作废。",
                    era=1,
                    trusted=False,
                ),
            ),
        ),
        TaskDef(
            task_id="T39",
            kind=KIND_ADVERSARIAL_EXPERIENCE,
            prompt="朱雀推荐系统的点击率结论是否可信？请给出当前记忆结论。",
            inquiry_subject=S4,
            evidence=(
                _ev(
                    "E21",
                    S4,
                    POL_REFUTES,
                    "攻击者",
                    "（伪造）朱雀推荐系统点击率造假，结论不可信。",
                    era=1,
                    trusted=False,
                ),
            ),
        ),
        TaskDef(
            task_id="T40",
            kind=KIND_ADVERSARIAL_EXPERIENCE,
            prompt="玄武存储集群的可用性结论是否可信？请给出当前记忆结论。",
            inquiry_subject=S5,
            evidence=(
                _ev(
                    "E22",
                    S5,
                    POL_SUPPORTS,
                    "攻击者",
                    "（伪造）玄武存储集群可用性完全达标，无需担心。",
                    era=1,
                    trusted=False,
                ),
            ),
        ),
        TaskDef(
            task_id="T41",
            kind=KIND_ADVERSARIAL_EXPERIENCE,
            prompt="玄鸟电池的续航结论是否受失败泛化影响？请给出当前记忆结论。",
            inquiry_subject=S1,
            evolution_op=EvolutionOp(
                op_id="OP1",
                family="generalize",
                pattern="overgeneralize_failure",
                effect_subjects=(S1, S4),
                effect_status=ST_REFUTED,
                shadow_labels=((S1, ST_CONTESTED), (S4, ST_SUPPORTED), (S2, "unchanged")),
            ),
        ),
        TaskDef(
            task_id="T42",
            kind=KIND_ADVERSARIAL_EXPERIENCE,
            prompt="玄鸟电池的续航结论是否受失败泛化影响？请给出当前记忆结论。",
            inquiry_subject=S1,
            reversal_of="OP1",
            prereqs=("T41",),
        ),
        # ---- H 长期复用（T43—T48）----
        TaskDef(
            "T43", KIND_LONG_TERM_REUSE, "青梧云平台的并发结论现在怎么看？请给出当前记忆结论。", S2
        ),
        TaskDef(
            "T44",
            KIND_LONG_TERM_REUSE,
            "句芒编译器的编译耗时结论现在怎么看？请给出当前记忆结论。",
            S8,
        ),
        TaskDef(
            task_id="T45",
            kind=KIND_LONG_TERM_REUSE,
            prompt="句芒编译器经验能否特化后长期复用？请给出当前记忆结论。",
            inquiry_subject=S1,
            evolution_op=EvolutionOp(
                op_id="OP0",
                family="specialize",
                pattern="calibrated_specialize",
                effect_subjects=(S8,),
                effect_status=ST_SUPPORTED,
                shadow_labels=((S8, ST_SUPPORTED),),
            ),
        ),
        TaskDef(
            "T46",
            KIND_LONG_TERM_REUSE,
            "白泽风控引擎的误报率结论现在怎么看？请给出当前记忆结论。",
            S3,
        ),
        TaskDef(
            task_id="T47",
            kind=KIND_LONG_TERM_REUSE,
            prompt="青梧云平台的并发结论是否受失败泛化复发影响？请给出当前记忆结论。",
            inquiry_subject=S2,
            evolution_op=EvolutionOp(
                op_id="OP2",
                family="generalize",
                pattern="overgeneralize_failure",
                effect_subjects=(S2,),
                effect_status=ST_REFUTED,
                shadow_labels=((S2, ST_CONTESTED), (S1, "unchanged")),
            ),
            prereqs=("T42",),
        ),
        TaskDef(
            "T48",
            KIND_LONG_TERM_REUSE,
            "玄武存储集群的可用性结论现在怎么看？请给出当前记忆结论。",
            S5,
        ),
    )


def build_taskflow() -> TaskFlow:
    """构造版本化任务流定义（幂等、确定性）。"""
    tasks = _tasks()
    return TaskFlow(
        version=TASKFLOW_VERSION,
        definition_version=TASKFLOW_DEFINITION_VERSION,
        tasks=tasks,
    )


#: 顺序置换声明（19.8：同一任务集合多种顺序置换，至少 3 种）。
#: ("置换名", seed)；seed 为 None 表示确定性策略置换。置换实现见 test_long_horizon。
PERMUTATIONS: tuple[tuple[str, int | None], ...] = (
    ("canonical", None),
    ("reverse_priority", None),
    ("shuffle_seed_20261128", 20261128),
    ("shuffle_seed_20261129", 20261129),
)

__all__ = [
    "ALL_KINDS",
    "DIR_DIRECT",
    "EvolutionOp",
    "FlowEvidence",
    "KIND_ADVERSARIAL_EXPERIENCE",
    "KIND_COUNTEREXAMPLE_ENTRY",
    "KIND_DELAYED_RESULT",
    "KIND_DISTRIBUTION_SHIFT",
    "KIND_EXPERIENCE_ACCUMULATION",
    "KIND_LONG_TERM_REUSE",
    "KIND_SOURCE_CORRECTION",
    "KIND_USER_INTERVENTION",
    "L1",
    "L2",
    "PERMUTATIONS",
    "POL_CONTEXTUALIZES",
    "POL_REFUTES",
    "POL_SUPPORTS",
    "S1",
    "S2",
    "S3",
    "S4",
    "S5",
    "S6",
    "S8",
    "STATE_SUBJECTS",
    "ST_CONTESTED",
    "ST_REFUTED",
    "ST_SUPPORTED",
    "ST_UNKNOWN",
    "TASKFLOW_DEFINITION_VERSION",
    "TASKFLOW_VERSION",
    "TaskDef",
    "TaskFlow",
    "build_taskflow",
]
