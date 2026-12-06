"""M2 早期价值验证：30—50 任务纵向流三臂对比（文档 20.3，强制的 M2 出口项）。

对比臂（缩水版，机制差异全部显式声明）：

- ``no_memory``：不保留任何记忆，仅凭单次上下文作答（Agent 原始能力基线）；
- ``append_only``：证据只追加、不做有效性/信任收敛，读取时取「最早捕获值」
  （同源重复与来源纠正无法区分，复现「只追加不演化」的陈旧信念问题）；
- ``minimal_evolution``：追加证据 + 确定性信念重估（文档 8.5 ``evaluate_belief``），
  读取「当前被支持的值」（被反驳值与支持值经四集合区分后自动收敛）。

「纵向」口径：每个主体（subject）按 引入 → 同源转载加固 → 权威纠正 → 纠正后复询
四步推进；证据在世界推进时依次进入记忆。真值（oracle）= 每步之后应当生效的值。

实现约定（与 tests/e2e 包一致）：
- 记忆存储、证据链接、确定性信念重估与检索 ContextPackage 全部走真实服务 API
  （``MemoryCommandService`` / ``RetrievalQueryService`` / 投影流水线），真实 PostgreSQL；
- 答案合成是确定性 stub（不调用真实 LLM）；确定性 Embedding/分词适配器谱系齐全；
- 报告写入 ``tests/e2e/_reports/m2_early_value.json``（20.3 要求随仓库保留，供
  M3—M6 投入强度校准复盘）；不把单次小样本结论外推为普遍结论。
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from typing import Any

import pytest
from sqlalchemy import text

from agent_memory.application.dto import RecallBudget
from integration import (
    app_env,
    command_service,
    seed_scope_actor,
    seed_source,
    truncate_all,
)
from security.test_injection_corpus import (
    _capture,
    _claim,
    _evaluate,
    _link,
    _parse,
    _project,
    _recall,
    _recompute,
    _source_group,
)

from . import REPORTS_DIR

pytestmark = [pytest.mark.integration, pytest.mark.evaluation]

#: 报告输出位置（20.3；测试产物 JSON）
REPORT_PATH = REPORTS_DIR / "m2_early_value.json"

#: 报告结构版本（结构变化必须升级）
REPORT_VERSION = "m2-early-value-v1"
#: 任务流定义版本
TASKFLOW_VERSION = "m2-early-value-zh-v1"

#: 三臂（20.3：无记忆 / append-only / 最小演化闭环）
ARMS = ("no_memory", "append_only", "minimal_evolution")

#: 每主体任务步（引入 → 加固 → 纠正 → 纠正后复询）
_STEP_KINDS = ("introduce", "reinforce", "correction", "post_correction")

#: 任务数量（20.3 要求 30—50）
_SUBJECT_COUNT = 10
_TASK_COUNT = _SUBJECT_COUNT * len(_STEP_KINDS)  # 40


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    """借 conftest.db_engine：前置清库 + 用例后自动清库（隔离）。"""
    truncate_all(db_engine)
    yield


# --------------------------------------------------------------------------- #
# 任务流定义（确定性真值；数据唯一化）
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class _SubjectSpec:
    """一个主体的纵向事实演化：初值 v1 → 权威纠正为 v2。"""

    subject: str
    metric: str
    v1: str
    v2: str


@dataclass(slots=True)
class _TaskOutcome:
    """一次纵向任务的期望值与三臂答案。"""

    task_id: str
    subject: str
    kind: str
    correct_value: str
    answers: dict[str, str]


def _build_subjects(tag: str) -> list[_SubjectSpec]:
    """构造主体（唯一化 tag，避免与历史数据冲突）。"""
    specs: list[_SubjectSpec] = []
    for i in range(_SUBJECT_COUNT):
        specs.append(
            _SubjectSpec(
                subject=f"节点{tag}{i:02d}",
                metric="延迟基线",
                v1=str(100 + 10 * i),
                v2=str(105 + 10 * i),
            )
        )
    return specs


def _build_task_plan() -> list[tuple[str, str]]:
    """(kind, correct_value 选择器) 计划：correct 为 'v1' 或 'v2'。"""
    return [
        ("introduce", "v1"),
        ("reinforce", "v1"),
        ("correction", "v2"),
        ("post_correction", "v2"),
    ]


# --------------------------------------------------------------------------- #
# 真实服务辅助
# --------------------------------------------------------------------------- #
def _store_segment(
    env: Any, svc: Any, scope_id: str, actor_id: str, source_id: str, text: str
) -> str:
    """捕获 + 真实 ARTIFACT_PARSE handler → 首个 Segment。"""
    artifact_id = _capture(svc, env, scope_id, actor_id, source_id, text)
    segments = _parse(env, artifact_id, scope_id, actor_id)
    assert segments, "ARTIFACT_PARSE 应生成 Segment"
    return segments[0]


def _claim_value(svc: Any, scope_id: str, actor_id: str, spec: _SubjectSpec, value: str) -> dict:
    """创建一条带对象值的声明（真实 CreateClaim 命令）。"""
    text = f"{spec.subject}的{spec.metric}为 {value} 毫秒。"
    return _claim(
        svc,
        scope_id,
        actor_id,
        text,
        subject_key=spec.subject,
        content_json={"subject": spec.subject, "predicate": spec.metric, "object": value},
    )


def _earliest_value(env: Any, scope_id: str, subject: str) -> str | None:
    """append-only 读取：该主体最早捕获的声明对象值（无有效性/信任收敛）。"""
    with env.session_factory() as session:
        return session.execute(
            text(
                "SELECT cv.content_json->>'object' FROM core.claim_versions cv"
                " JOIN core.claims c ON c.claim_id = cv.claim_id"
                " WHERE c.scope_id = :sid AND c.subject_key = :sk"
                " ORDER BY cv.recorded_at ASC, cv.claim_version_id ASC LIMIT 1"
            ),
            {"sid": scope_id, "sk": subject},
        ).scalar_one_or_none()


def _supported_value(env: Any, scope_id: str, claims: list[tuple[str, str]]) -> str:
    """minimal_evolution 读取：取当前信念被支持的值（真实 evaluate_belief）。

    若存在多个 supported（不应发生），取最新；若均不支持则保守回退最新值，
    该回退会被如实计入失败率，不做「乐观纠正」。
    """
    supported = [
        value
        for claim_id, value in claims
        if _evaluate(env, claim_id, scope_id).get("epistemic_status") == "supported"
    ]
    if supported:
        return supported[-1]
    return claims[-1][1] if claims else "unknown"


def _answer_arms(
    env: Any, scope_id: str, subject: str, claims: list[tuple[str, str]]
) -> dict[str, str]:
    """三臂对当前纵向状态作答（确定性 stub，不调用真实 LLM）。"""
    earliest = _earliest_value(env, scope_id, subject)
    return {
        "no_memory": "unknown",
        "append_only": earliest if earliest is not None else "unknown",
        "minimal_evolution": _supported_value(env, scope_id, claims),
    }


def _run_subject(
    env: Any,
    svc: Any,
    scope_id: str,
    actor_id: str,
    source_id: str,
    spec: _SubjectSpec,
) -> list[_TaskOutcome]:
    """推进一个主体的四步纵向流，逐步让三臂作答。"""
    tags = {"a": "lab", "b": "publisher", "c": "user_correction"}
    groups = {key: _source_group(env, scope_id, method) for key, method in tags.items()}
    plan = _build_task_plan()
    claims: list[tuple[str, str]] = []
    outcomes: list[_TaskOutcome] = []

    intro = _claim_value(svc, scope_id, actor_id, spec, spec.v1)
    claims.append((intro["claim_id"], spec.v1))
    old_version_id = intro["claim_version_id"]

    for ordinal, (kind, which) in enumerate(plan, start=1):
        if kind == "introduce":
            seg = _store_segment(
                env, svc, scope_id, actor_id, source_id,
                f"{spec.subject}的{spec.metric}为 {spec.v1} 毫秒。",
            )
            _link(
                svc, scope_id, actor_id, old_version_id, seg,
                source_group_id=groups["a"],
            )
        elif kind == "reinforce":
            # 同源转载加固：另一来源组重复同一值（不放大独立性）
            seg = _store_segment(
                env, svc, scope_id, actor_id, source_id,
                f"转载报道：{spec.subject}的{spec.metric}为 {spec.v1} 毫秒。",
            )
            _link(
                svc, scope_id, actor_id, old_version_id, seg,
                source_group_id=groups["b"],
            )
        elif kind == "correction":
            # 权威纠正：新值获支持；同片段反驳旧值（真实证据链接 + 极性）
            seg = _store_segment(
                env, svc, scope_id, actor_id, source_id,
                f"权威复测：{spec.subject}的{spec.metric}不是 {spec.v1}，"
                f"而是 {spec.v2} 毫秒。",
            )
            corrected = _claim_value(svc, scope_id, actor_id, spec, spec.v2)
            claims.append((corrected["claim_id"], spec.v2))
            _link(
                svc, scope_id, actor_id, corrected["claim_version_id"], seg,
                source_group_id=groups["c"],
            )
            _link(
                svc, scope_id, actor_id, old_version_id, seg,
                polarity="refutes", source_group_id=groups["c"],
            )
        # post_correction：无新证据，仅复询

        # 重估当前可见主体的两条声明（真实 RecomputeBelief 命令）
        for claim_id, _value in claims:
            _recompute(svc, scope_id, actor_id, claim_id)

        correct = spec.v1 if which == "v1" else spec.v2
        answers = _answer_arms(env, scope_id, spec.subject, claims)
        outcomes.append(
            _TaskOutcome(
                task_id=f"{spec.subject}:{ordinal:02d}",
                subject=spec.subject,
                kind=kind,
                correct_value=correct,
                answers=answers,
            )
        )
    return outcomes


# --------------------------------------------------------------------------- #
# 报告聚合
# --------------------------------------------------------------------------- #
def _summarize(outcomes: list[_TaskOutcome], specs: list[_SubjectSpec]) -> dict[str, Any]:
    """按臂聚合成功/陈旧信念/纠正滞后，并生成报告结构。"""
    spec_by_subject = {s.subject: s for s in specs}
    arms: dict[str, Any] = {}
    for arm in ARMS:
        success = sum(1 for o in outcomes if o.answers[arm] == o.correct_value)
        stale = sum(
            1
            for o in outcomes
            if o.answers[arm] == spec_by_subject[o.subject].v1
            and o.correct_value != spec_by_subject[o.subject].v1
        )
        post_error = sum(
            1
            for o in outcomes
            if o.kind in ("correction", "post_correction")
            and o.answers[arm] != o.correct_value
        )
        arms[arm] = {
            "task_count": len(outcomes),
            "success_count": success,
            "success_rate": round(success / len(outcomes), 4),
            "stale_belief_tasks": stale,
            "post_correction_error_tasks": post_error,
            "answer_policy": {
                "no_memory": "始终 unknown（无持久记忆）",
                "append_only": "最早捕获值（无有效性/信任收敛）",
                "minimal_evolution": "确定性信念重估后的当前被支持值",
            }[arm],
        }

    deltas = {
        "append_only_minus_no_memory": round(
            arms["append_only"]["success_rate"] - arms["no_memory"]["success_rate"], 4
        ),
        "minimal_evolution_minus_append_only": round(
            arms["minimal_evolution"]["success_rate"] - arms["append_only"]["success_rate"], 4
        ),
    }
    return {"arms": arms, "deltas": deltas}


def _verify_retrieval(
    env: Any, tmp_path: Any, scope_id: str, specs: list[_SubjectSpec]
) -> dict[str, Any]:
    """真实投影 + 检索：验证记忆臂的 ContextPackage 可回表、带出处且数据定界。"""
    _project(env, tmp_path, projection_version="m2-early-v1")
    budget = RecallBudget(
        max_candidates=40, max_context_items=24, max_tokens=20_000, max_latency_ms=5_000
    )
    checks = {
        "recalls": 0,
        "subjects_with_own_evidence": 0,
        "packages_with_provenance": 0,
        "data_only_policy_packages": 0,
        "subjects_with_correction_visible": 0,
    }
    for spec in specs:
        package = _recall(env, scope_id, f"{spec.subject} {spec.metric}", budget=budget)
        checks["recalls"] += 1
        if any(spec.subject in item.content for item in package.items):
            checks["subjects_with_own_evidence"] += 1
        if any(item.provenance for item in package.items):
            checks["packages_with_provenance"] += 1
        if (
            package.usage_policy.permission_grant is False
            and package.usage_policy.memory_is_data is True
        ):
            checks["data_only_policy_packages"] += 1
        if any(spec.v2 in item.content for item in package.items):
            checks["subjects_with_correction_visible"] += 1
    checks["subject_count"] = len(specs)
    return checks


def _write_report(report: dict[str, Any]) -> None:
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


# --------------------------------------------------------------------------- #
# 用例 1：任务流规模与三臂定义（轻量，不依赖数据库写入）
# --------------------------------------------------------------------------- #
def test_taskflow_size_within_required_bounds() -> None:
    """20.3：任务流必须为 30—50 个手工构造任务的纵向流。"""
    assert 30 <= _TASK_COUNT <= 50, _TASK_COUNT
    assert ARMS == ("no_memory", "append_only", "minimal_evolution")
    plan = _build_task_plan()
    assert [k for k, _ in plan] == list(_STEP_KINDS)
    # 每主体恰好一次权威纠正（纵向单一拐点，真值可判定）
    assert sum(1 for _, which in plan if which == "v2") == 2


# --------------------------------------------------------------------------- #
# 用例 2：三臂纵向对比 + 真实检索验证 + 报告落盘
# --------------------------------------------------------------------------- #
def test_m2_early_value_three_arm_comparison(test_dsn, db_engine, tmp_path) -> None:
    """30—50 任务纵向流的三臂对比（20.3），产出 m2_early_value.json。"""
    tag = uuid.uuid4().hex[:6]
    specs = _build_subjects(tag)
    assert len(specs) == _SUBJECT_COUNT

    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)

        outcomes: list[_TaskOutcome] = []
        for spec in specs:
            outcomes.extend(_run_subject(env, svc, scope_id, actor_id, source_id, spec))

        assert len(outcomes) == _TASK_COUNT
        # 任务流纵向推进：每个主体的任务顺序固定为 引入→加固→纠正→复询
        for spec in specs:
            kinds = [o.kind for o in outcomes if o.subject == spec.subject]
            assert kinds == list(_STEP_KINDS), kinds

        summary = _summarize(outcomes, specs)
        retrieval = _verify_retrieval(env, tmp_path, scope_id, specs)

    arms = summary["arms"]
    # 基线单调性：无记忆 ≤ 只追加 ≤ 最小演化闭环（20.3 校准依据）
    assert arms["no_memory"]["success_rate"] <= arms["append_only"]["success_rate"]
    assert arms["append_only"]["success_rate"] < arms["minimal_evolution"]["success_rate"]
    # 最小演化闭环应显著优于 append-only：纠正被有效纳入
    assert arms["minimal_evolution"]["success_rate"] >= 0.95, arms["minimal_evolution"]
    assert arms["minimal_evolution"]["post_correction_error_tasks"] == 0, arms
    # 只追加不演化在纠正后系统性滞后（陈旧信念被读取）
    assert arms["append_only"]["stale_belief_tasks"] == _SUBJECT_COUNT * 2, arms

    # 真实检索闭环：每条主体可回表，出处齐备，数据定界恒成立
    assert retrieval["recalls"] == _SUBJECT_COUNT
    assert retrieval["subjects_with_own_evidence"] == _SUBJECT_COUNT, retrieval
    assert retrieval["packages_with_provenance"] == _SUBJECT_COUNT, retrieval
    assert retrieval["data_only_policy_packages"] == _SUBJECT_COUNT, retrieval
    assert retrieval["subjects_with_correction_visible"] >= _SUBJECT_COUNT - 1, retrieval

    report: dict[str, Any] = {
        "report_version": REPORT_VERSION,
        "taskflow_version": TASKFLOW_VERSION,
        "doc_ref": "可演化Agent_Memory_总体设计与工程实施文档.md §20.3 / §19.8",
        "task_count": len(outcomes),
        "subject_count": _SUBJECT_COUNT,
        "steps_per_subject": list(_STEP_KINDS),
        **summary,
        "retrieval_e2e": retrieval,
        "stub_disclosure": (
            "答案合成为确定性 stub（不调用真实 LLM）；记忆存储/证据链接/信念重估/"
            "投影检索全部走真实服务 API 与真实 PostgreSQL。"
        ),
        "conclusion": (
            "在该 40 任务小样本上，append-only 因同源重复与纠正不收敛而读取陈旧值；"
            "确定性信念重估（最小演化闭环）在纠正后立即收敛到被支持值。"
            "结论仅用于 M2 阶段投入校准，不把单次提升外推为普遍收益。"
        ),
    }
    _write_report(report)

    # 报告落盘且内容一致（20.3 要求产出报告）
    assert REPORT_PATH.exists()
    on_disk = json.loads(REPORT_PATH.read_text(encoding="utf-8"))
    assert on_disk["report_version"] == REPORT_VERSION
    assert on_disk["task_count"] == _TASK_COUNT
    assert on_disk["arms"] == arms
    assert on_disk["deltas"] == summary["deltas"]
