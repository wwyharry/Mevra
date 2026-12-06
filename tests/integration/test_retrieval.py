"""检索与 ContextPackage 集成测试（文档 10 章、7.5、INV-016、19.5 辅助）。

覆盖（任务书 11）：RRF 确定性、规范回表过滤（Tombstone/Scope/时间）、同源去重、
包引用落表、水位一致性（无混合水位）、降级标记、预算省略清单、模型调用不在事务内。

全程启用 INV-016 回归护栏：Embedding 网关经 `wrap_with_txn_guard` 包装，
事务段内调用直接抛错（护栏触发向量通道降级 → 测试断言降级标记缺失即失败）。
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy import select, text

from agent_memory.application.dto import RecallBudget, RecallRequest
from agent_memory.application.services.retrieval_queries import RetrievalQueryService
from agent_memory.domain.errors import InvariantViolationError, ValidationError
from agent_memory.domain.value_objects import normalize_text, sha256_hex
from agent_memory.infrastructure.adapters.embedding_gateway import DeterministicEmbeddingGateway
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker, wrap_with_txn_guard
from agent_memory.infrastructure.adapters.lexical_engine import JiebaLexicalEngine
from agent_memory.infrastructure.db.models_projection import (
    ContextPackage as ContextPackageRow,
)
from agent_memory.infrastructure.db.models_projection import PackageItemRef, RetrievalTrace
from agent_memory.infrastructure.db.session import build_session_factory
from agent_memory.retrieval.benchmark import (
    BenchmarkCorpus,
    BenchmarkDoc,
    BenchmarkThresholds,
    seed_benchmark,
)
from agent_memory.retrieval.canonical_check import (
    CanonicalFacts,
    ProvenanceFact,
    check_candidates,
)
from agent_memory.retrieval.channels import ChannelCandidate
from agent_memory.retrieval.fusion import DedupeRelation, fuse
from agent_memory.retrieval.plan import resolve_knowledge_seq

pytestmark = pytest.mark.integration

#: 通用阈值占位（集成测试不测基准质量）
_ZERO_THRESHOLDS = BenchmarkThresholds(
    min_key_evidence_recall=0.0,
    min_counterevidence_recall=0.0,
    min_conflict_recall=0.0,
    min_post_filter_true_recall=0.0,
    min_explainability_rate=0.0,
)


def _corpus(
    docs: list[BenchmarkDoc], queries: tuple = ()
) -> BenchmarkCorpus:
    return BenchmarkCorpus(
        version="test-v1",
        docs=tuple(docs),
        queries=tuple(queries),
        thresholds=_ZERO_THRESHOLDS,
    )


def _doc(
    doc_id: str,
    text: str,
    *,
    as_claim: bool = True,
    subject_key: str | None = None,
    predicate: str | None = None,
    valid_lower: str | None = None,
    valid_upper: str | None = None,
) -> BenchmarkDoc:
    return BenchmarkDoc(
        doc_id=doc_id,
        title=doc_id,
        text=text,
        category="mixed_entity",
        as_claim=as_claim,
        subject_key=subject_key,
        predicate=predicate,
        valid_lower=valid_lower,
        valid_upper=valid_upper,
    )


class _CountingGateway:
    """Embedding 网关装饰：计数 embed 调用（配合护栏断言）。"""

    def __init__(self, inner: DeterministicEmbeddingGateway) -> None:
        self._inner = inner
        self.calls = 0

    @property
    def is_stub(self) -> bool:
        return self._inner.is_stub

    def identity(self):
        return self._inner.identity()

    def embed(self, texts):
        self.calls += 1
        return self._inner.embed(texts)


def _seed(db_engine, docs: list[BenchmarkDoc], queries: tuple = ()):
    lexical = JiebaLexicalEngine()
    gateway = DeterministicEmbeddingGateway()
    with db_engine.begin() as conn:
        seeded = seed_benchmark(
            conn, _corpus(docs, queries), lexical=lexical, embedding=gateway
        )
    return seeded, lexical, gateway


def _service(session_factory, lexical, gateway, *, marker=None) -> RetrievalQueryService:
    return RetrievalQueryService(
        session_factory, lexical, gateway, marker=marker, channel_workers=1
    )


def _plan(req: RecallRequest, *, target: int = 10**6):
    from agent_memory.retrieval.plan import build_recall_plan

    return build_recall_plan(req, resolver=lambda as_of, seq: target)


# --------------------------------------------------------------------------- #
# RRF 确定性（10.7）
# --------------------------------------------------------------------------- #
def _facts(target_id: str, content_hash: str, groups: tuple[str, ...]) -> CanonicalFacts:
    return CanonicalFacts(
        target_type="artifact_segment",
        target_id=target_id,
        target_version_id=None,
        claim_id=None,
        version_no=None,
        content_text=f"内容-{target_id}",
        content_hash=content_hash,
        valid_range_lower=None,
        valid_range_upper=None,
        event_seq=10,
        subject_key=None,
        claim_type=None,
        predicate=None,
        source_group_ids=groups,
        provenance=(ProvenanceFact(segment_id=target_id, artifact_id=target_id),),
        is_head=True,
        epistemic_status="unknown",
        verification_status="unverified",
        availability_status="active",
    )


def _checked(target_id: str, content_hash: str, groups: tuple[str, ...], rank: int):
    from agent_memory.retrieval.canonical_check import CheckedCandidate

    cand = ChannelCandidate(
        channel="lexical",
        target_type="artifact_segment",
        target_id=target_id,
        target_version_id=None,
        scope_id="00000000-0000-0000-0000-000000000001",
        score=1.0 / rank,
        rank=rank,
        algorithm_version="lexical:gin:test:simple:rank=ts_rank_cd",
    )
    return CheckedCandidate(channels=(cand,), facts=_facts(target_id, content_hash, groups))


def test_rrf_fusion_deterministic() -> None:
    """融合两次结果完全一致（分数、顺序、并列规则确定性）。"""
    eligible = (
        _checked("seg-a", "h1", (), 1),
        _checked("seg-b", "h2", (), 2),
        _checked("seg-c", "h3", (), 2),  # 并列 rank
    )
    first = fuse(eligible)
    second = fuse(eligible)
    keys1 = [e.candidate.candidate_key() for e in first.entries]
    keys2 = [e.candidate.candidate_key() for e in second.entries]
    assert keys1 == keys2
    assert [e.fusion_score for e in first.entries] == [e.fusion_score for e in second.entries]
    # 并列 rank 的候选按候选键定序（tie_rule: candidate_key_asc）
    tied = [k for k, e in zip(keys1, first.entries, strict=True) if e.candidate.best_rank == 2]
    assert tied == sorted(tied)
    # RRF 分数公式校验：weight/(k+rank)
    top = first.entries[0]
    assert top.fusion_score == pytest.approx(1.0 / (60 + 1))


def test_recall_service_deterministic(db_engine) -> None:
    """同一查询两次召回的条目序列一致（流水线确定性）。"""
    docs = [
        _doc("d1", "玄鸟电池续航五百二十公里。", subject_key="玄鸟电池", predicate="续航"),
        _doc("d2", "玄鸟电池充电时间四十五分钟。", subject_key="玄鸟电池", predicate="充电"),
        _doc("d3", "青梧云平台支持十二万并发连接。", subject_key="青梧云平台", predicate="并发"),
    ]
    seeded, lexical, gateway = _seed(db_engine, docs)
    service = _service(build_session_factory(db_engine), lexical, gateway)
    req = RecallRequest(scope_id=seeded.scope_id, query="玄鸟电池续航")
    first = service.recall(req)
    second = service.recall(req)
    first_items = [(i.item_type, i.claim_version_id, i.content) for i in first.items]
    second_items = [(i.item_type, i.claim_version_id, i.content) for i in second.items]
    assert first_items == second_items
    assert first.knowledge_seq == second.knowledge_seq


# --------------------------------------------------------------------------- #
# 规范回表过滤：Tombstone / Scope / 时间（10.2 阶段 4、10.7）
# --------------------------------------------------------------------------- #
def test_canonical_filter_tombstone(db_engine) -> None:
    """Tombstone 目标不得进入包；过滤原因进 Trace（普通响应不泄露）。"""
    from agent_memory.retrieval.benchmark import BenchmarkQuery

    docs = [
        _doc("d-live", "青梧云平台扩容到五千节点容量翻倍。", subject_key="青梧云平台"),
        _doc("d-deleted", "青梧云平台扩容到八千节点存储扩容。", subject_key="青梧云平台"),
    ]
    tomb_query = BenchmarkQuery(
        query_id="q-tomb",
        query="青梧云平台扩容节点",
        category="negation",
        expected_filtered=("d-deleted",),  # 播种时注入墓碑（6.10）
    )
    seeded, lexical, gateway = _seed(db_engine, docs, queries=(tomb_query,))
    service = _service(build_session_factory(db_engine), lexical, gateway)
    package = service.recall(
        RecallRequest(scope_id=seeded.scope_id, query="青梧云平台扩容节点")
    )
    contents = [i.content for i in package.items]
    assert any("五千" in c for c in contents)
    assert not any("八千" in c for c in contents)
    # 过滤原因进 Trace（授权调试视图数据），响应包不含被过滤对象
    factory = build_session_factory(db_engine)
    with factory() as session:
        trace = session.execute(
            select(RetrievalTrace).where(
                RetrievalTrace.trace_id == uuid.UUID(package.trace_id)
            )
        ).scalar_one()
        assert trace.recall_plan_json.get("query_text") is None  # 默认不保存查询正文
        reasons = [f["reason"] for f in trace.filter_results_json["canonical_check"]["filtered"]]
        assert "tombstone" in reasons
    assert all("八千" not in (i.content or "") for i in package.items)


def test_canonical_filter_scope_and_time(db_engine) -> None:
    """越权候选过滤 reason=scope；world_as_of 时间截面过滤 reason=valid_time。"""
    docs = [
        _doc(
            "d-range",
            "苍梧大模型评测准确率百分之七十八。",
            subject_key="苍梧大模型",
            predicate="准确率",
            valid_lower="2020-01-01T00:00:00+00:00",
            valid_upper="2022-01-01T00:00:00+00:00",
        ),
    ]
    seeded, lexical, gateway = _seed(db_engine, docs)
    factory = build_session_factory(db_engine)
    with factory() as session:
        cv_id = session.execute(
            text("SELECT claim_version_id FROM core.claim_versions")
        ).scalar_one()

    req_base = dict(scope_id=seeded.scope_id, query="苍梧大模型准确率")
    plan_future = _plan(RecallRequest(**req_base, world_as_of=_dt(2023, 6, 1)))
    plan_inrange = _plan(RecallRequest(**req_base, world_as_of=_dt(2021, 6, 1)))

    cross_scope = ChannelCandidate(
        channel="lexical",
        target_type="claim",
        target_id=str(uuid.uuid4()),
        target_version_id=str(uuid.uuid4()),
        scope_id=str(uuid.uuid4()),  # 其他 Scope
        score=1.0,
        rank=1,
        algorithm_version="test",
    )
    in_scope = ChannelCandidate(
        channel="lexical",
        target_type="claim",
        target_id=str(_claim_id(db_engine)),
        target_version_id=str(cv_id),
        scope_id=seeded.scope_id,
        score=1.0,
        rank=1,
        algorithm_version="test",
    )
    # Scope 过滤
    result = check_candidates(factory, plan_inrange, (cross_scope,), post_check_cap=10)
    assert not result.eligible
    assert result.filtered[0].reason == "scope"
    # 有效时间过滤（world_as_of 晚于 upper → 过滤）
    result_future = check_candidates(factory, plan_future, (in_scope,), post_check_cap=10)
    assert not result_future.eligible
    assert result_future.filtered[0].reason == "valid_time"
    # 时间截面内通过
    result_ok = check_candidates(factory, plan_inrange, (in_scope,), post_check_cap=10)
    assert len(result_ok.eligible) == 1
    # 服务级：2023 截面不得出现该声明条目
    service = _service(factory, lexical, gateway)
    pkg_future = service.recall(RecallRequest(**req_base, world_as_of=_dt(2023, 6, 1)))
    assert all(i.claim_version_id != str(cv_id) for i in pkg_future.items)
    pkg_ok = service.recall(RecallRequest(**req_base, world_as_of=_dt(2021, 6, 1)))
    assert any(i.claim_version_id == str(cv_id) for i in pkg_ok.items)


def _dt(year: int, month: int, day: int) -> datetime:
    return datetime(year, month, day, tzinfo=timezone.utc)


def _claim_id(db_engine) -> uuid.UUID:
    with db_engine.begin() as conn:
        return conn.execute(text("SELECT claim_id FROM core.claims")).scalar_one()


# --------------------------------------------------------------------------- #
# 同源去重（10.7：同源转载不重复放大）
# --------------------------------------------------------------------------- #
def test_source_group_dedupe() -> None:
    """content_hash 相同且来源组相交的候选只保留最优，去重关系进 Trace。"""
    eligible = (
        _checked("seg-a", "same-hash", ("g1",), 1),
        _checked("seg-b", "same-hash", ("g1", "g2"), 2),
        _checked("seg-c", "other-hash", ("g1",), 3),
    )
    fused = fuse(eligible)
    keys = [e.candidate.candidate_key() for e in fused.entries]
    assert ("artifact_segment", "seg-b") not in keys  # 同源同内容被去重
    assert ("artifact_segment", "seg-a") in keys
    assert ("artifact_segment", "seg-c") in keys
    rules = [rel.rule for rel in fused.dedupe_relations]
    assert rules.count("same_content_source_group") == 1
    assert isinstance(fused.dedupe_relations[0], DedupeRelation)


# --------------------------------------------------------------------------- #
# 包引用落表（6.12 package_item_refs）
# --------------------------------------------------------------------------- #
def test_package_item_refs_persisted(db_engine) -> None:
    """每个 Item 的对象引用同步落入 projection.package_item_refs。"""
    docs = [
        _doc("d1", "麒麟支付网关延迟四十五毫秒。", subject_key="麒麟支付网关", predicate="延迟"),
    ]
    seeded, lexical, gateway = _seed(db_engine, docs)
    service = _service(build_session_factory(db_engine), lexical, gateway)
    package = service.recall(RecallRequest(scope_id=seeded.scope_id, query="麒麟支付网关延迟"))
    assert package.items
    factory = build_session_factory(db_engine)
    with factory() as session:
        refs = (
            session.execute(
                select(PackageItemRef).where(
                    PackageItemRef.context_package_id == uuid.UUID(package.context_package_id)
                )
            )
            .scalars()
            .all()
        )
        roles = {ref.item_role for ref in refs}
        assert "item" in roles
        assert "provenance" in roles
        target_types = {ref.target_type for ref in refs}
        assert "claim" in target_types
        assert "claim_version" in target_types  # 版本级引用（删除传播）
        assert "artifact_segment" in target_types
        # 版本级引用行存在（claim_version 删除传播按 target_id 命中）
        version_refs = [r for r in refs if r.target_type == "claim_version"]
        assert any(str(r.target_id) == package.items[0].claim_version_id for r in version_refs)
        # 包行落表（含 package_hash 与水位）
        row = session.execute(
            select(ContextPackageRow).where(
                ContextPackageRow.context_package_id == uuid.UUID(package.context_package_id)
            )
        ).scalar_one()
        assert row.package_hash == package.package_hash
        assert row.token_count > 0


# --------------------------------------------------------------------------- #
# 水位一致性（7.5：无混合水位）与降级标记
# --------------------------------------------------------------------------- #
def test_watermark_consistency_no_mixed(db_engine) -> None:
    """projection_watermarks 全部等于 knowledge_seq（同一逻辑水位）。"""
    docs = [
        _doc("d1", "玄武存储集群三副本可用性百分之九十九点九五。", subject_key="玄武存储集群"),
    ]
    seeded, lexical, gateway = _seed(db_engine, docs)
    service = _service(build_session_factory(db_engine), lexical, gateway)
    package = service.recall(RecallRequest(scope_id=seeded.scope_id, query="玄武存储集群可用性"))
    marks = package.projection_watermarks
    assert marks
    assert set(marks.values()) == {package.knowledge_seq}  # 无混合水位
    assert package.knowledge_seq == seeded.max_event_seq
    # 使用中的通道才写水位（禁用通道不得混入）
    assert all(":" in key for key in marks)


def test_degraded_channel_below_watermark_disabled(db_engine) -> None:
    """向量投影落后共同水位 → 通道禁用 + 降级标记（7.5/10.8）。"""
    docs = [
        _doc("d1", "灵犀语音识别唤醒率达标。", subject_key="灵犀语音识别"),
    ]
    seeded, lexical, gateway = _seed(db_engine, docs)
    with db_engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE ops.projection_checkpoints SET last_event_seq = :lag "
                "WHERE projection_name = 'embeddings'"
            ),
            {"lag": max(1, seeded.max_event_seq - 3)},
        )
    service = _service(build_session_factory(db_engine), lexical, gateway)
    package = service.recall(RecallRequest(scope_id=seeded.scope_id, query="灵犀语音识别唤醒率"))
    assert "vector:watermark_behind_snapshot" in package.degraded_capabilities
    assert not any(k.startswith("embeddings:") for k in package.projection_watermarks)
    assert any(k.startswith("search_documents:") for k in package.projection_watermarks)
    assert package.items  # 词法通道仍服务


# --------------------------------------------------------------------------- #
# 预算省略清单（10.7/10.9）
# --------------------------------------------------------------------------- #
def test_budget_omission_list(db_engine) -> None:
    """预算耗尽：省略按 reason + target_type + count 汇总；高风险冲突保留。"""
    docs = [
        _doc(
            "c1",
            "夔牛消息队列单集群吞吐九十万条每秒。",
            subject_key="夔牛消息队列",
            predicate="吞吐量",
        ),
        _doc(
            "c2",
            "夔牛消息队列开启镜像同步后吞吐五十五万条每秒。",
            subject_key="夔牛消息队列",
            predicate="吞吐量",
        ),
    ]
    for i in range(6):
        docs.append(_doc(f"bg{i}", f"夔牛消息队列背景资料编号{i}。", subject_key="夔牛消息队列"))
    seeded, lexical, gateway = _seed(db_engine, docs)
    service = _service(build_session_factory(db_engine), lexical, gateway)
    package = service.recall(
        RecallRequest(
            scope_id=seeded.scope_id,
            query="夔牛消息队列吞吐量",
            budget=RecallBudget(
                max_candidates=120,
                max_context_items=2,
                max_tokens=2000,
                max_graph_depth=1,
                max_graph_nodes=10,
                max_latency_ms=60_000,
            ),
        )
    )
    assert len(package.items) <= 2
    assert package.omissions  # 省略清单非空
    for omission in package.omissions:
        assert omission.reason in ("item_budget", "token_budget", "latency_budget")
        assert omission.target_type
        assert omission.count >= 1
    # 高风险冲突（同主体重叠版本）必须保留：冲突记录或冲突条目至少一者在包内
    assert package.conflicts or any(
        "五十五万" in i.content or "九十万" in i.content for i in package.items
    )
    # 汇总计数与实际省略一致（不写「还有若干」）
    total_omitted = sum(o.count for o in package.omissions)
    assert total_omitted >= 1


# --------------------------------------------------------------------------- #
# 模型调用不在事务内（INV-016）
# --------------------------------------------------------------------------- #
def test_model_calls_not_inside_transaction(db_engine) -> None:
    """Embedding 调用发生在事务外：护栏全程启用且向量通道未降级。"""
    docs = [
        _doc("d1", "句芒编译器增量编译六秒。", subject_key="句芒编译器", predicate="编译耗时"),
    ]
    seeded, lexical, _gateway = _seed(db_engine, docs)
    marker = ThreadTxnMarker()
    counting = _CountingGateway(DeterministicEmbeddingGateway())
    guarded = wrap_with_txn_guard(counting, marker)
    service = _service(build_session_factory(db_engine), lexical, guarded, marker=marker)
    package = service.recall(
        RecallRequest(scope_id=seeded.scope_id, query="句芒编译器增量编译")
    )
    assert counting.calls >= 1  # 查询向量在流水线内计算
    # 若 embed 发生在事务内：护栏抛错 → 向量通道降级；断言降级标记缺失即证明合规
    assert "vector_unavailable:no_query_embedding" not in package.degraded_capabilities
    assert not any(m.startswith("vector:channel_error") for m in package.degraded_capabilities)
    # 负向对照：护栏确实生效
    marker.set()
    try:
        with pytest.raises(InvariantViolationError):
            guarded.embed(["x"])
    finally:
        marker.clear()


# --------------------------------------------------------------------------- #
# Trace（10.9）与 10.1 知识边界一致性
# --------------------------------------------------------------------------- #
def test_trace_saved_without_query_text(db_engine) -> None:
    """Trace 可复核（召回/过滤/扩展/选中/排序/水位/省略），默认不保存查询正文。"""
    docs = [
        _doc(
            "d1",
            "夫诸监控平台采集间隔十五秒。",
            subject_key="夫诸监控平台",
            predicate="采集间隔",
        ),
    ]
    seeded, lexical, gateway = _seed(db_engine, docs)
    service = _service(build_session_factory(db_engine), lexical, gateway)
    query = "夫诸监控平台采集间隔"
    package = service.recall(RecallRequest(scope_id=seeded.scope_id, query=query))
    factory = build_session_factory(db_engine)
    with factory() as session:
        trace = session.execute(
            select(RetrievalTrace).where(
                RetrievalTrace.trace_id == uuid.UUID(package.trace_id)
            )
        ).scalar_one()
        plan_json = trace.recall_plan_json
        assert "query_text" not in plan_json  # 默认不保存完整查询正文（10.9）
        assert plan_json["query_hash"] == sha256_hex(normalize_text(query))
        assert trace.algorithm_versions_json["lexical"] is not None
        assert trace.algorithm_versions_json["fusion"]["strategy_version"] == "rrf-v1"
        assert trace.candidates_json["channels"]
        assert "canonical_check" in trace.filter_results_json
        assert "omission_groups" in trace.omissions_json
        assert trace.timings_json["item_count"] == len(package.items)
        assert trace.budget_json["selected_count"] == len(package.items)


def test_knowledge_bounds_must_agree(db_engine) -> None:
    """knowledge_as_of 与 knowledge_seq 同给时解析必须一致（10.1）。"""
    docs = [_doc("d1", "龙泉青瓷烧制技艺传承基地招收学徒。", subject_key="龙泉青瓷")]
    seeded, lexical, gateway = _seed(db_engine, docs)
    service = _service(build_session_factory(db_engine), lexical, gateway)
    with pytest.raises(ValidationError):
        resolve_knowledge_seq(
            knowledge_as_of=_dt(2020, 1, 1),
            knowledge_seq=seeded.max_event_seq,
            resolver=lambda as_of, seq: 3,  # as_of 解析为 3，与显式 seq 不一致
        )
    ok_seq, basis = resolve_knowledge_seq(
        knowledge_as_of=_dt(2020, 1, 1),
        knowledge_seq=seeded.max_event_seq,
        resolver=lambda as_of, seq: seeded.max_event_seq,
    )
    assert ok_seq == seeded.max_event_seq
    assert basis == "knowledge_as_of+knowledge_seq_consistent"
    # 服务级：不一致边界直接拒绝（不允许先召回后遮挡）
    with pytest.raises(ValidationError):
        service.recall(
            RecallRequest(
                scope_id=seeded.scope_id,
                query="龙泉青瓷传承",
                knowledge_as_of=_dt(2020, 1, 1),
                knowledge_seq=seeded.max_event_seq + 999,
            )
        )
