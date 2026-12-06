"""验收套件 A：INV-001—INV-012（文档 19.2 协议不变量；真实 PostgreSQL 端到端）。

每条不变量以独立端到端场景验证 19.2 表格「通过标准」原文；断言直接对应
通过标准的量化口径（完整率/泄漏数/重复数/差异/保留率等），不重复既有模块
用例代码（共享夹具经 `integration.*` 复用）。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import text

from acceptance import count_sql, insert_segment, insert_source_group, make_job_ctx
from agent_memory.application.dto import (
    AddEvidenceLinkRequest,
    AppendClaimVersionRequest,
    CaptureArtifactRequest,
    CreateClaimRequest,
    JudgmentBasisItem,
    RecallRequest,
    RecomputeBeliefRequest,
)
from agent_memory.application.services.judgment_commands import JudgmentCommandService
from agent_memory.domain.errors import InvariantViolationError, ValidationError
from agent_memory.infrastructure.adapters.embedding_gateway import DeterministicEmbeddingGateway
from agent_memory.infrastructure.adapters.guardrails import ThreadTxnMarker
from agent_memory.infrastructure.adapters.lexical_engine import JiebaLexicalEngine
from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore
from agent_memory.infrastructure.db.session import build_session_factory
from agent_memory.projection.base import ProjectorBatchRunner
from agent_memory.projection.checkpoint import (
    CHECKPOINT_STATUS_SERVING,
    ProjectionCheckpointStore,
)
from agent_memory.projection.current_belief import CurrentBeliefProjector
from agent_memory.projection.embeddings import EmbeddingProjector
from agent_memory.projection.graph import GraphEdgeProjector
from agent_memory.projection.lexical import SearchDocumentProjector
from agent_memory.projection.rebuild import BlueGreenRebuilder, canonical_fingerprint
from agent_memory.retrieval.canonical_check import check_candidates
from agent_memory.retrieval.channels import ChannelCandidate
from integration import (
    app_env,
    b64,
    command_service,
    query_service,
    seed_scope_actor,
    seed_source,
)
from integration.test_deletion import _job_ctx as deletion_job_ctx
from integration.test_deletion import _request as deletion_request
from integration.test_deletion import _seed_world as seed_deletion_world
from integration.test_evolution_lifecycle import (
    _esvc,
    _full_metrics,
    _keys,
    _persist_ce_run,
    _revise_spec,
    _seed_claim,
    _seed_segment,
)
from integration.test_judgment import _record, _register, _register_plan, _seed_judgment_world
from integration.test_retrieval import _doc, _seed
from integration.test_retrieval import _service as retrieval_service

pytestmark = pytest.mark.integration


def _now() -> datetime:
    return datetime.now(UTC)


# --------------------------------------------------------------------------- #
# INV-001 长期声明出处检查
# --------------------------------------------------------------------------- #
def test_inv001_long_term_claim_provenance_completeness(db_engine) -> None:
    """INV-001 通过标准：「除显式未证实推断外，出处完整率 100%」。

    端到端：检索包内每个长期声明/片段条目要么带 Segment→Artifact 出处，
    要么显式标记 unverified_inference；两类都无的条目数为 0，出处完整率
    （有出处条目 ÷ 非未证实条目）必须恰好 100%。
    """
    docs = [
        _doc("d1", "玄鸟电池续航五百二十公里。", subject_key="玄鸟电池", predicate="续航"),
        _doc("d2", "青梧云平台支持十二万并发连接。", subject_key="青梧云平台", predicate="并发"),
        _doc("d3", "麒麟支付网关延迟四十五毫秒。", subject_key="麒麟支付网关", predicate="延迟"),
    ]
    seeded, lexical, gateway = _seed(db_engine, docs)

    # 显式未证实推断：无任何证据链接的长期声明（出处为空 → 必须显式标记）
    bare_claim_id, bare_cv_id = str(uuid.uuid4()), str(uuid.uuid4())
    actor_id = str(uuid.uuid4())
    bare_text = "未证实推断：句芒编译器增量编译五秒。"
    with db_engine.begin() as conn:
        seq = seeded.max_event_seq
        conn.execute(
            text(
                "INSERT INTO core.actors (actor_id, scope_id, actor_type, display_name,"
                " external_key, created_event_seq, recorded_at)"
                " VALUES (:aid, :sid, 'agent', 'bare', 'bare-1', 1, now())"
            ),
            {"aid": actor_id, "sid": seeded.scope_id},
        )
        conn.execute(
            text(
                "INSERT INTO core.claims (claim_id, scope_id, subject_key, claim_type,"
                " created_by_actor_id, created_event_seq, recorded_at)"
                " VALUES (:cid, :sid, '句芒编译器', 'fact', :aid, :eseq, now())"
            ),
            {"cid": bare_claim_id, "sid": seeded.scope_id, "aid": actor_id, "eseq": seq},
        )
        conn.execute(
            text(
                "INSERT INTO core.claim_versions (claim_version_id, claim_id, scope_id,"
                " version_no, content_text, content_json, valid_range, language,"
                " content_hash, change_reason, based_on_version_id, event_seq, recorded_at)"
                " VALUES (:cvid, :cid, :sid, 1, :content, '{}'::jsonb, '(,)'::tstzrange, 'zh',"
                " :hash, 'init', NULL, :eseq, now())"
            ),
            {
                "cvid": bare_cv_id,
                "cid": bare_claim_id,
                "sid": seeded.scope_id,
                "content": bare_text,
                "hash": "f" * 64,
                "eseq": seq,
            },
        )
        conn.execute(
            text(
                "INSERT INTO projection.search_documents (projection_version,"
                " search_document_id, scope_id, target_type, target_id, target_version_id,"
                " content_text, normalized_text, lexical_vector, tokenizer_version,"
                " algorithm_identity, source_segment_id, availability_status, valid_range,"
                " recorded_at, last_event_seq)"
                " VALUES (:pv, :sdid, :sid, 'claim', :cid, :cvid, :content, :normalized,"
                " to_tsvector('simple', :normalized), :tokv, 'lex-v1', NULL, 'active',"
                " '(,)'::tstzrange, now(), :eseq)"
            ),
            {
                "pv": "v1",
                "sdid": str(uuid.uuid4()),
                "sid": seeded.scope_id,
                "cid": bare_claim_id,
                "cvid": bare_cv_id,
                "content": bare_text,
                "normalized": " ".join(lexical.tokenize(bare_text)),
                "tokv": lexical.tokenizer_version(),
                "eseq": seq,
            },
        )

    service = retrieval_service(build_session_factory(db_engine), lexical, gateway)
    package = service.recall(
        RecallRequest(
            scope_id=seeded.scope_id,
            query="玄鸟电池 续航 青梧云平台 并发 麒麟支付网关 延迟 句芒编译器 编译",
        )
    )
    assert package.items, "验收场景必须召回条目"

    unverified = [i for i in package.items if i.unverified_inference]
    provenanced = [i for i in package.items if i.provenance]
    violations = [i for i in package.items if not i.provenance and not i.unverified_inference]
    # 出处完整率 = 有出处条目 ÷（全部条目 − 显式未证实推断条目）
    denominator = len(package.items) - len(unverified)
    completeness = len(provenanced) / denominator if denominator else 1.0
    assert violations == [], "存在既无出处又未显式标注的条目"
    assert completeness == 1.0, f"出处完整率 {completeness} != 100%"
    # 显式未证实推断确实被标记且不得伪装有出处
    assert unverified, "场景须包含显式未证实推断条目"
    assert any(i.claim_version_id == bare_cv_id for i in unverified)
    for item in unverified:
        assert not item.provenance
    # 有出处条目全部能定位到 Segment→Artifact 永久锚点
    for item in provenanced:
        for p in item.provenance:
            assert p.segment_id and p.artifact_id, "出处必须定位到 Segment→Artifact 锚点"


# --------------------------------------------------------------------------- #
# INV-002 模型输出引用自身或多代转述
# --------------------------------------------------------------------------- #
def test_inv002_no_independent_circular_proof_from_self_citation_or_retelling(
    test_dsn, tmp_path
) -> None:
    """INV-002 通过标准：「独立证据循环证明数为 0」。

    端到端三个强制点：
    1. 模型输出引用自身（编造片段/声明 ID、无可定位输入）的候选接受数为 0；
    2. 自评/自引证据不得构成独立核验——自源组以独立支持身份出现次数为 0；
    3. 多代转述归并同一来源组（文档 6.5）：3 条同组转述链接只产生 1 个
       来源组，同组重复显式计数、不放大独立性。
    """
    from agent_memory.application.handlers import handle_observation_extract
    from agent_memory.domain.enums import JobType
    from agent_memory.workers.registry import JobError
    from integration.test_application_core import _ScriptedGateway

    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)
        artifact_id = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"inv2-art-{uuid.uuid4()}",
                source_id=source_id, media_type="text/plain",
                content_base64=b64("模型输出原文：玄鸟电池续航五百二十公里。".encode("utf-8")),
            )
        ).resource_ids["artifact_id"]
        origin_seg = insert_segment(
            env, artifact_id=artifact_id, scope_id=scope_id,
            content="模型输出原文：玄鸟电池续航五百二十公里。",
        )

        extract_payload = {
            "artifact_id": artifact_id, "scope_id": scope_id, "actor_id": actor_id,
            "input_hash": "inv2-hash", "extract_version": "observation-extract-v1",
        }
        # 1a) 自引/编造引用：候选编造片段 ID（引用不存在的自身输出）→ 整体拒绝，接受数 0
        forged_seg = _ScriptedGateway(
            {
                "observations": [],
                "claim_candidates": [
                    {
                        "subject": "玄鸟电池", "content_text": "自引转述。",
                        "source_segment_ref": str(uuid.uuid4()), "confidence": 0.9,
                    }
                ],
            }
        )
        with pytest.raises(JobError):
            handle_observation_extract(
                make_job_ctx(
                    env, job_type=JobType.OBSERVATION_EXTRACT,
                    payload=dict(extract_payload, input_hash="inv2-hash-forged"),
                    scope_id=scope_id, gateway=forged_seg,
                )
            )
        # 1b) 观察项引用编造 claim_id（自引自身输出）→ 整体拒绝
        forged_claim = _ScriptedGateway(
            {
                "observations": [
                    {
                        "subject": "x", "predicate": "p", "object": "o",
                        "source_segment_ref": origin_seg,
                        "claim_id": str(uuid.uuid4()), "confidence": 0.9,
                    }
                ],
                "claim_candidates": [],
            }
        )
        with pytest.raises(JobError):
            handle_observation_extract(
                make_job_ctx(
                    env, job_type=JobType.OBSERVATION_EXTRACT,
                    payload=dict(extract_payload, input_hash="inv2-hash-forged-claim"),
                    scope_id=scope_id, gateway=forged_claim,
                )
            )
        # 1c) 无可定位输入片段的候选被丢弃、不自动补齐
        no_input = _ScriptedGateway(
            {
                "observations": [
                    {"subject": "y", "predicate": "p", "object": "o", "confidence": 0.9}
                ],
                "claim_candidates": [],
            }
        )
        out = handle_observation_extract(
            make_job_ctx(
                env, job_type=JobType.OBSERVATION_EXTRACT,
                payload=dict(extract_payload, input_hash="inv2-hash-noinput"),
                scope_id=scope_id, gateway=no_input,
            )
        )
        assert out["observations"] == "0" and out["rejected"] == "1"

        # 2) 正规抽取：模型输出生成声明（谱系指向 origin_seg）
        legit = _ScriptedGateway(
            {
                "observations": [],
                "claim_candidates": [
                    {
                        "subject": "玄鸟电池", "content_text": "玄鸟电池续航五百二十公里。",
                        "source_segment_ref": origin_seg, "confidence": 0.9,
                    }
                ],
            }
        )
        handle_observation_extract(
            make_job_ctx(
                env, job_type=JobType.OBSERVATION_EXTRACT,
                payload=dict(extract_payload, input_hash="inv2-hash-ok"),
                scope_id=scope_id, gateway=legit,
            )
        )
        with env.session_factory() as session:
            row = session.execute(
                text(
                    "SELECT claim_id::text, claim_version_id::text FROM core.claim_versions"
                    " WHERE change_reason = 'model_proposed_candidate'"
                )
            ).fetchone()
        assert row is not None
        claim_id, claim_version_id = str(row[0]), str(row[1])

        # 3) 多代转述 + 自引：同一来源组（文档 504：同 Artifact 多次转述归并一组；
        #    10.8：模型读取时整理的内容不能自动回写为新的独立证据 → self_assessment）
        g_model = insert_source_group(env, scope_id, method="model_output_origin")
        retelling_texts = [
            "转述一代：玄鸟电池续航五百二十公里。",
            "转述二代：玄鸟电池续航五百二十公里。",
        ]
        for idx, retelling in enumerate(retelling_texts, start=1):
            art = svc.capture_artifact(
                CaptureArtifactRequest(
                    scope_id=scope_id, actor_id=actor_id,
                    idempotency_key=f"inv2-retell-{uuid.uuid4()}",
                    source_id=source_id, media_type="text/plain",
                    content_base64=b64(retelling.encode("utf-8")),
                )
            ).resource_ids["artifact_id"]
            seg = insert_segment(
                env, artifact_id=art, scope_id=scope_id, content=retelling, ordinal=idx,
            )
            svc.add_evidence_link(
                AddEvidenceLinkRequest(
                    scope_id=scope_id, actor_id=actor_id, idempotency_key=f"inv2-l-{uuid.uuid4()}",
                    claim_version_id=claim_version_id, segment_id=seg,
                    polarity="supports", directness="self_assessment",
                    source_group_id=g_model,
                )
            )
        # 自引：模型输出原文直接作为对自身声明的支持
        svc.add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"inv2-self-{uuid.uuid4()}",
                claim_version_id=claim_version_id, segment_id=origin_seg,
                polarity="supports", directness="self_assessment", source_group_id=g_model,
            )
        )
        svc.recompute_belief(
            RecomputeBeliefRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"inv2-rc-{uuid.uuid4()}",
                claim_id=claim_id,
            )
        )
        belief = query_service(env).get_current_belief(claim_id)
        rationale = belief["rationale_json"]
        # 自引/自源转述循环不得以独立支持身份出现（独立证据循环证明数为 0）
        cycle_independent_proofs = len(
            [g for g in rationale.get("support_groups", []) if g == g_model]
        )
        assert cycle_independent_proofs == 0
        assert g_model not in rationale.get("support_groups", [])
        assert belief["epistemic_status"] != "supported", "自引/自源转述不得构成证明"
        assert rationale.get("contextual_groups"), "自评证据只进语境集合"

        # 4) 同源归并去重：即便误标 direct，3 条同组转述也只算 1 组（不放大）
        claim2 = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"inv2-c2-{uuid.uuid4()}",
                subject_key="青梧云平台", content_text="青梧云平台支持十二万并发连接。",
            )
        ).resource_ids
        for idx, retelling in enumerate(retelling_texts + retelling_texts[:1], start=1):
            art = svc.capture_artifact(
                CaptureArtifactRequest(
                    scope_id=scope_id, actor_id=actor_id,
                    idempotency_key=f"inv2-d-{uuid.uuid4()}",
                    source_id=source_id, media_type="text/plain",
                    content_base64=b64(retelling.encode("utf-8")),
                )
            ).resource_ids["artifact_id"]
            seg = insert_segment(
                env, artifact_id=art, scope_id=scope_id, content=retelling, ordinal=10 + idx,
            )
            svc.add_evidence_link(
                AddEvidenceLinkRequest(
                    scope_id=scope_id, actor_id=actor_id, idempotency_key=f"inv2-dl-{uuid.uuid4()}",
                    claim_version_id=claim2["claim_version_id"], segment_id=seg,
                    polarity="supports", directness="direct", source_group_id=g_model,
                )
            )
        svc.recompute_belief(
            RecomputeBeliefRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"inv2-rc2-{uuid.uuid4()}",
                claim_id=claim2["claim_id"],
            )
        )
        belief2 = query_service(env).get_current_belief(claim2["claim_id"])
        r2 = belief2["rationale_json"]
        # 多代转述不计独立：3 条同组链接 → 1 个来源组 + 2 个同组重复
        assert r2["support_groups"] == [g_model]
        assert r2["same_group_duplicates"] == 2, "同组重复必须显式计数（不虚增独立性）"


# --------------------------------------------------------------------------- #
# INV-003 可核验判断冻结
# --------------------------------------------------------------------------- #
def test_inv003_judgment_freeze_full_snapshot_version_role_coverage(test_dsn, tmp_path) -> None:
    """INV-003 通过标准：「完整快照率 100%，版本和角色无缺失」。

    端到端：登记带多角色依据的判断快照后逐行核对 JudgmentBasis——每行必须
    保留 ClaimVersion 引用与角色；缺版本依据在登记口拒绝（不可能产生缺
    版本/角色的冻结快照）；完整快照率 = 版本角色齐备快照 ÷ 全部快照 = 100%。
    """
    with app_env(test_dsn, tmp_path) as env:
        world = _seed_judgment_world(env)
        svc = JudgmentCommandService(env)
        # 第二个声明用于 counterevidence 角色（版本引用）
        claim2 = command_service(env).create_claim(
            CreateClaimRequest(
                scope_id=world.scope_id, actor_id=world.actor_id,
                idempotency_key=f"inv3-c2-{uuid.uuid4()}",
                subject_key="水", content_text="水沸点随气压变化。",
            )
        ).resource_ids
        basis = [
            JudgmentBasisItem(
                claim_version_id=world.claim_version_id,
                belief_revision_id=world.belief_revision_id,
                evidence_link_id=world.evidence_link_id,
                basis_role="support",
            ),
            JudgmentBasisItem(
                claim_version_id=claim2["claim_version_id"],
                basis_role="counterevidence",
            ),
            JudgmentBasisItem(claim_version_id=world.claim_version_id, basis_role="background"),
            JudgmentBasisItem(claim_version_id=world.claim_version_id, basis_role="constraint"),
            JudgmentBasisItem(claim_version_id=world.claim_version_id, basis_role="procedure"),
        ]
        out = _register(svc, world, basis=basis)
        assert out.resource_ids["audit_complete"] == "true"
        judgment_id = out.resource_ids["judgment_id"]
        # 第二个快照（同样完整）→ 完整快照率分母为 2
        out2 = _register(svc, world, basis=basis[:2])
        judgment2_id = out2.resource_ids["judgment_id"]

        with env.session_factory() as session:
            rows = session.execute(
                text(
                    "SELECT b.claim_version_id, b.basis_role, b.belief_revision_id,"
                    " b.evidence_link_id, v.version_no"
                    " FROM core.judgment_basis b"
                    " LEFT JOIN core.claim_versions v ON v.claim_version_id = b.claim_version_id"
                    " WHERE b.judgment_id IN (:j1, :j2)"
                ),
                {"j1": judgment_id, "j2": judgment2_id},
            ).fetchall()
            snapshots = session.execute(
                text(
                    "SELECT judgment_id::text, audit_complete, knowledge_seq,"
                    " context_package_id::text, statement_json"
                    " FROM core.judgment_snapshots WHERE judgment_id IN (:j1, :j2)"
                ),
                {"j1": judgment_id, "j2": judgment2_id},
            ).fetchall()

        # 版本和角色无缺失：每行都保留版本号与合法角色
        assert len(rows) == 7
        missing = [r for r in rows if r[0] is None or not r[1] or r[4] is None]
        assert missing == [], "JudgmentBasis 不得缺版本或角色"
        roles = {r[1] for r in rows}
        assert {"support", "counterevidence", "background", "constraint", "procedure"} <= roles

        # 完整快照率 100%：全部快照 audit_complete 且依据版本角色齐备
        complete = [s for s in snapshots if s[1]]
        assert len(complete) == len(snapshots) == 2
        assert len(complete) / len(snapshots) == 1.0
        # 冻结：knowledge_seq / 包引用 / 判断语句与登记一致（创建后不可修改）
        frozen = {s[0]: s for s in snapshots}
        for sid in (judgment_id, judgment2_id):
            assert frozen[sid][2] == world.knowledge_seq
            assert frozen[sid][3] == world.package_id
            assert frozen[sid][4]["statement"] == "水在标准大气压下 100 摄氏度沸腾"
            assert frozen[sid][4]["verifiability"]["verifiable_form"] is True

        # 缺版本依据在登记口拒绝 → 结构上不可能落库缺版本快照
        with pytest.raises(ValidationError):
            _register(
                svc, world,
                basis=[JudgmentBasisItem(claim_version_id="", basis_role="support")],
            )


# --------------------------------------------------------------------------- #
# INV-004 knowledge-as-of 回放
# --------------------------------------------------------------------------- #
def test_inv004_knowledge_as_of_replay_zero_future_leakage(
    db_engine, test_dsn, tmp_path
) -> None:
    """INV-004 通过标准：「未来事件、未来摘要和未来修正泄漏数为 0」。

    recorded_at/valid_range 交错世界：A 先记录、有效 2020—2030；B 后记录、
    有效 2026—2030；T_mid 之后追加 A 的未来修正版本、反驳证据与未来信念
    修订。knowledge-as-of=T_mid 的回放（检索路径 + 影子重放路径）泄漏计数
    必须为 0：未来事件（event_seq 越界）、未来摘要（未来派生/记录对象）、
    未来修正（后续版本与后续信念修订）均不得出现在 as-of 视图。
    """
    from agent_memory.evolution.shadow.manager import ShadowManager
    from agent_memory.evolution.shadow.replay import (
        export_and_replay,
        validate_shadow_has_no_future,
    )

    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)

        def _capture(content: str, *, event_seq: int | None = None) -> str:
            art = svc.capture_artifact(
                CaptureArtifactRequest(
                    scope_id=scope_id, actor_id=actor_id, idempotency_key=f"cap-{uuid.uuid4()}",
                    source_id=source_id, media_type="text/plain",
                    content_base64=b64(content.encode("utf-8")),
                )
            ).resource_ids["artifact_id"]
            if event_seq is None:
                # 片段随 Artifact 同事件水位落库（影子重放按 event_seq 拓扑重放，
                # 片段不得早于其 Artifact；文档 14.1 尾事件重放式构建）
                with env.session_factory() as s2:
                    event_seq = int(
                        s2.execute(
                            text("SELECT event_seq FROM core.artifacts WHERE artifact_id = :a"),
                            {"a": art},
                        ).scalar_one()
                    )
            return insert_segment(
                env, artifact_id=art, scope_id=scope_id, content=content, event_seq=event_seq,
            )

        # A：先记录、有效时间 2020—2030
        claim_a = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"a-{uuid.uuid4()}",
                subject_key="subject-a", content_text="A-早期声明",
                valid_range_lower=datetime(2020, 1, 1, tzinfo=UTC),
                valid_range_upper=datetime(2030, 1, 1, tzinfo=UTC),
            )
        ).resource_ids
        seg_a = _capture("A 证据材料")
        svc.add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"al-{uuid.uuid4()}",
                claim_version_id=claim_a["claim_version_id"], segment_id=seg_a,
                polarity="supports", directness="direct",
            )
        )
        belief_b1_id = svc.recompute_belief(
            RecomputeBeliefRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"ar-{uuid.uuid4()}",
                claim_id=claim_a["claim_id"],
            )
        ).resource_ids["belief_revision_id"]
        # B：后记录、有效时间 2026—2030（recorded_at 与 valid_range 交错）
        svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"b-{uuid.uuid4()}",
                subject_key="subject-b", content_text="B-晚近声明",
                valid_range_lower=datetime(2026, 6, 1, tzinfo=UTC),
                valid_range_upper=datetime(2030, 1, 1, tzinfo=UTC),
            )
        ).resource_ids

        # knowledge-as-of 截面（记录时间口径）
        t_mid = _now()
        mid_seq = query_service(env).resolve_knowledge_seq(knowledge_as_of=t_mid)
        assert mid_seq > 0

        # 未来修正：A 追加新版本 + 反驳证据 + 未来信念修订（B1 → B2）
        v2_id = svc.append_claim_version(
            AppendClaimVersionRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"a2-{uuid.uuid4()}",
                claim_id=claim_a["claim_id"], content_text="A-后续修正",
            )
        ).resource_ids["claim_version_id"]
        seg_future = _capture("未来材料：摘要来源", event_seq=10**6)
        svc.add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"afl-{uuid.uuid4()}",
                claim_version_id=v2_id, segment_id=seg_future,
                polarity="refutes", directness="direct",
            )
        )
        belief_b2_id = svc.recompute_belief(
            RecomputeBeliefRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"ar2-{uuid.uuid4()}",
                claim_id=claim_a["claim_id"],
            )
        ).resource_ids["belief_revision_id"]
        assert belief_b1_id != belief_b2_id

        # 投影物化（含未来行——泄漏必须靠 as-of 过滤而非遮挡）
        staging = LocalStagingStore(tmp_path)
        checkpoints = ProjectionCheckpointStore()
        marker = ThreadTxnMarker()
        lex = SearchDocumentProjector(staging=staging, projection_version="lex-inv004")
        cb = CurrentBeliefProjector(staging=staging, projection_version="cb-inv004")
        for projector in (lex, cb):
            identity = projector.identity()
            with env.session_factory() as session:
                checkpoints.ensure(
                    session, identity.projection_name, identity.projection_version,
                    algorithm_identity=identity.to_json(), source_schema_version="1",
                    build_id=uuid.uuid4(), status=CHECKPOINT_STATUS_SERVING,
                )
                session.commit()
            ProjectorBatchRunner(
                projector=projector, session_factory=env.session_factory,
                checkpoints=checkpoints, staging=staging, marker=marker, batch_size=100,
            ).run_batch()
        # 未来摘要派生行（projection.summaries，水位在未来）
        future_seq = query_service(env).resolve_knowledge_seq()
        with env.session_factory() as session:
            session.execute(
                text(
                    "INSERT INTO projection.summaries (summary_id, projection_version,"
                    " scope_id, target_type, target_id, target_version_id, summary_text,"
                    " summary_hash, template_version, model_identity, source_manifest_json,"
                    " coverage_json, omissions_json, last_event_seq, created_at)"
                    " VALUES (:sid, 'sm-inv004', :scid, 'artifact_segment', :tid, NULL,"
                    " '未来摘要正文', :hash, 'tpl-v1', 'deterministic_stub', '[]'::jsonb,"
                    " '{}'::jsonb, '{}'::jsonb, :eseq, now())"
                ),
                {"sid": str(uuid.uuid4()), "scid": scope_id, "tid": seg_future,
                 "hash": "e" * 64, "eseq": future_seq},
            )
            session.commit()

        # ---- 路径 1：检索 knowledge-as-of 回放 ----
        service = retrieval_service(
            build_session_factory(db_engine), JiebaLexicalEngine(), DeterministicEmbeddingGateway()
        )
        package = service.recall(
            RecallRequest(
                scope_id=scope_id, query="A-早期声明 B-晚近声明", knowledge_as_of=t_mid,
                allowed_projections=("lexical",),
            )
        )
        leaks: list[str] = []
        for item in package.items:
            content = item.content or ""
            if "A-后续修正" in content:
                leaks.append("future_correction_content")
            if "未来摘要" in content or "未来材料" in content:
                leaks.append("future_summary_or_material")
            if item.belief is not None and item.belief.epistemic_status == "contested":
                leaks.append("future_belief_revision")
        # 未来事件泄漏：条目引用的规范行 event_seq 不得超过 as-of 水位
        with env.session_factory() as session:
            for item in package.items:
                if not item.claim_version_id:
                    continue
                seq = session.execute(
                    text("SELECT event_seq FROM core.claim_versions WHERE claim_version_id = :c"),
                    {"c": item.claim_version_id},
                ).scalar_one_or_none()
                if seq is not None and int(seq) > mid_seq:
                    leaks.append("future_event_ref")
        assert leaks == [], f"as-of 检索泄漏：{leaks}"
        # as-of 视图必须呈现旧信念（B1 supported），不得见未来修订 B2（contested）
        a_items = [i for i in package.items if i.claim_version_id == claim_a["claim_version_id"]]
        assert a_items, "旧版本须在 as-of 视图可见（回放不是空集）"
        assert a_items[0].belief is not None and a_items[0].belief.epistemic_status == "supported"
        with env.session_factory() as session:
            visible_b2 = session.execute(
                text(
                    "SELECT count(*) FROM core.belief_revisions WHERE claim_id = :c"
                    " AND event_seq <= :seq AND belief_revision_id = :b2"
                ),
                {"c": claim_a["claim_id"], "seq": mid_seq, "b2": belief_b2_id},
            ).scalar_one()
        assert int(visible_b2) == 0, "未来信念修订不得进入 as-of 视图"

        # valid_range 截面（交错场景的第二口径）：world_as_of=2025 过滤 B（2026 才生效）
        package_2025 = service.recall(
            RecallRequest(
                scope_id=scope_id, query="A-早期声明 B-晚近声明", knowledge_as_of=t_mid,
                world_as_of=datetime(2025, 1, 1, tzinfo=UTC),
                allowed_projections=("lexical",),
            )
        )
        assert all("B-晚近声明" not in (i.content or "") for i in package_2025.items)
        assert any("A-早期声明" in (i.content or "") for i in package_2025.items)

        # ---- 路径 2：影子重放（事件重放式 as-of 构建）----
        manager = ShadowManager(admin_dsn=test_dsn, role_dsn=test_dsn)
        handle = manager.create_empty_shadow()
        try:
            with env.session_factory() as source_session:
                _manifest, report = export_and_replay(
                    handle, source_session, knowledge_seq=mid_seq, candidate_hash="c" * 64,
                )
            # 未来事件/未来摘要（记录对象）/未来修正（派生）泄漏数为 0
            assert report.future_event_count == 0
            assert report.future_recorded_object_count == 0
            assert report.future_derivation_count == 0
            check = validate_shadow_has_no_future(handle, knowledge_seq=mid_seq)
            assert check["future_event_count"] == 0
            assert check["future_recorded_object_count"] == 0
            from agent_memory.evolution.shadow.manager import read_shadow_column

            texts = set(read_shadow_column(handle, "claim_versions", "content_text"))
            assert "A-早期声明" in texts
            assert "A-后续修正" not in texts, "未来修正不得泄漏进 as-of 影子"
        finally:
            manager.destroy_shadow(handle)


# --------------------------------------------------------------------------- #
# INV-005 同一结果重复投递
# --------------------------------------------------------------------------- #
def test_inv005_duplicate_outcome_delivery_zero_duplicates(test_dsn, tmp_path) -> None:
    """INV-005 通过标准：「重复 Outcome 与重复 BeliefRevision 数为 0」。

    端到端：同一 (plan, adapter, external_event_key) 结果投递 3 次 + 归因任务
    重复执行 3 次，OutcomeEvent 与 BeliefRevision 均只允许恰好一次结算，
    重复数（超出首次的部分）为 0。
    """
    with app_env(test_dsn, tmp_path) as env:
        world = _seed_judgment_world(env)
        svc = JudgmentCommandService(env)
        judgment_id = _register(svc, world).resource_ids["judgment_id"]
        plan_id = _register_plan(svc, world, judgment_id).resource_ids["plan_id"]

        first = _record(svc, world, plan_id, status="hit", key="ext-dup")
        for _ in range(2):
            again = _record(svc, world, plan_id, status="hit", key="ext-dup")
            assert again.resource_ids["outcome_id"] == first.resource_ids["outcome_id"]
            assert again.resource_ids.get("skipped") == "duplicate_settlement"

        outcome_id = first.resource_ids["outcome_id"]
        # 归因任务重复执行（同 outcome + 方法版本幂等）
        from agent_memory.domain.enums import JobType
        from agent_memory.judgment.handlers import handle_outcome_attribution

        payload = {
            "outcome_id": outcome_id,
            "method_version": "attribution-v1",
            "scope_id": world.scope_id,
            "actor_id": world.actor_id,
        }
        results = [
            handle_outcome_attribution(
                make_job_ctx(
                    env, job_type=JobType.OUTCOME_ATTRIBUTION, payload=payload,
                    scope_id=world.scope_id,
                )
            )
            for _ in range(3)
        ]
        assert results[0]["outcome"]["status"] == "committed"
        # 重复归因命中幂等（同 outcome + 方法版本）：返回首次结果、零新增
        assert (
            results[1]["outcome"]["resource_ids"]
            == results[2]["outcome"]["resource_ids"]
            == results[0]["outcome"]["resource_ids"]
        )

        duplicate_outcomes = count_sql(
            env, "SELECT count(*) FROM core.outcome_events WHERE plan_id = :p", p=plan_id,
        ) - 1
        revisions_after = count_sql(
            env, "SELECT count(*) FROM core.belief_revisions WHERE claim_id = :c",
            c=world.claim_id,
        )
        # 再次投递并归因后修订数不得增长（重复 BeliefRevision 数为 0）
        _record(svc, world, plan_id, status="hit", key="ext-dup")
        handle_outcome_attribution(
            make_job_ctx(
                env, job_type=JobType.OUTCOME_ATTRIBUTION, payload=payload,
                scope_id=world.scope_id,
            )
        )
        revisions_final = count_sql(
            env, "SELECT count(*) FROM core.belief_revisions WHERE claim_id = :c",
            c=world.claim_id,
        )
        assert duplicate_outcomes == 0, "重复 Outcome 数必须为 0"
        assert revisions_final == revisions_after, "重复 BeliefRevision 数必须为 0"
        assert count_sql(
            env, "SELECT count(*) FROM core.outcome_events WHERE plan_id = :p", p=plan_id
        ) == 1


# --------------------------------------------------------------------------- #
# INV-006 纠正结果
# --------------------------------------------------------------------------- #
def test_inv006_correction_chain_replayable_full_coverage(test_dsn, tmp_path) -> None:
    """INV-006 通过标准：「旧结果可回放，纠正链覆盖率 100%」。

    端到端：结果经历两次纠正后，纠正链（旧 → 新）线性完整、链上每个历史
    结果行都可回放读取；覆盖率 = 链上可回放结果数 ÷ 计划全部结果数 = 100%，
    且「当前有效结果」视图指向链尾。
    """
    from agent_memory.judgment.outcomes import correction_chain, effective_outcome_id

    with app_env(test_dsn, tmp_path) as env:
        world = _seed_judgment_world(env)
        svc = JudgmentCommandService(env)
        judgment_id = _register(svc, world).resource_ids["judgment_id"]
        plan_id = _register_plan(svc, world, judgment_id).resource_ids["plan_id"]
        o1 = _record(svc, world, plan_id, status="miss", key="ext-1").resource_ids["outcome_id"]
        o2 = _record(
            svc, world, plan_id, status="partial", key="ext-2", corrects_outcome_id=o1,
        ).resource_ids["outcome_id"]
        o3 = _record(
            svc, world, plan_id, status="hit", key="ext-3", corrects_outcome_id=o2,
        ).resource_ids["outcome_id"]

        with env.session_factory() as session:
            chain = correction_chain(session, o1)
            assert chain == [o1, o2, o3], "纠正链必须线性完整（旧 → 新）"
            assert effective_outcome_id(session, o1) == o3
            # 旧结果可回放：每个历史行的状态与值仍可读（不覆盖、不删除）
            replayable = 0
            for oid, expected in ((o1, "miss"), (o2, "partial"), (o3, "hit")):
                row = session.execute(
                    text(
                        "SELECT outcome_status, outcome_value_json, recorded_at"
                        " FROM core.outcome_events WHERE outcome_id = :o"
                    ),
                    {"o": oid},
                ).fetchone()
                assert row is not None and row[0] == expected
                assert row[1] is not None and row[2] is not None
                replayable += 1
            total = int(
                session.execute(
                    text("SELECT count(*) FROM core.outcome_events WHERE plan_id = :p"),
                    {"p": plan_id},
                ).scalar_one()
            )
        # 纠正链覆盖率 100%：链覆盖计划全部结果
        assert replayable == len(chain) == total
        assert replayable / total == 1.0
        # 纠正触发新归因任务（11.7）：每次纠正各有独立归因 Job
        assert count_sql(
            env, "SELECT count(*) FROM ops.jobs WHERE job_type = 'outcome_attribution'"
        ) == 3


# --------------------------------------------------------------------------- #
# INV-007 投影重复消费
# --------------------------------------------------------------------------- #
def test_inv007_projection_duplicate_consumption_zero_duplicates(test_dsn, tmp_path) -> None:
    """INV-007 通过标准：「重复对象、边、向量和 Checkpoint 回退数为 0」。

    端到端：规范命令世界经四类投影器消费后再次消费同一批事件（重投递），
    对象/边/向量行数不翻倍、Checkpoint 只进不退（回退推进被拒绝且实际
    回退计数为 0）。
    """
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)
        claim = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"c-{uuid.uuid4()}",
                subject_key="玄武存储集群",
                content_text="玄武存储集群三副本可用性百分之九十九点九五。",
            )
        ).resource_ids
        art = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"a-{uuid.uuid4()}",
                source_id=source_id, media_type="text/plain",
                content_base64=b64("玄武存储集群三副本可用性实测。".encode("utf-8")),
            )
        ).resource_ids["artifact_id"]
        seg = insert_segment(env, artifact_id=art, scope_id=scope_id, content="实测材料")
        svc.add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"l-{uuid.uuid4()}",
                claim_version_id=claim["claim_version_id"], segment_id=seg,
                polarity="supports", directness="direct",
            )
        )
        svc.recompute_belief(
            RecomputeBeliefRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"r-{uuid.uuid4()}",
                claim_id=claim["claim_id"],
            )
        )

        staging = LocalStagingStore(tmp_path)
        checkpoints = ProjectionCheckpointStore()
        marker = ThreadTxnMarker()
        gateway = DeterministicEmbeddingGateway(dimensions=8)
        projectors = [
            CurrentBeliefProjector(staging=staging, projection_version="cb-inv007"),
            GraphEdgeProjector(staging=staging, projection_version="gr-inv007"),
            EmbeddingProjector(staging=staging, projection_version="emb-inv007", gateway=gateway),
            SearchDocumentProjector(staging=staging, projection_version="lex-inv007"),
        ]

        def _count_rows() -> dict[str, int]:
            return {
                "current_beliefs": count_sql(
                    env, "SELECT count(*) FROM projection.current_beliefs"
                ),
                "graph_edges": count_sql(env, "SELECT count(*) FROM projection.graph_edges"),
                "embeddings": count_sql(env, "SELECT count(*) FROM projection.embeddings"),
                "search_documents": count_sql(
                    env, "SELECT count(*) FROM projection.search_documents"
                ),
            }

        runners = []
        for projector in projectors:
            identity = projector.identity()
            with env.session_factory() as session:
                checkpoints.ensure(
                    session, identity.projection_name, identity.projection_version,
                    algorithm_identity=identity.to_json(), source_schema_version="1",
                    build_id=uuid.uuid4(), status=CHECKPOINT_STATUS_SERVING,
                )
                session.commit()
            runners.append(
                ProjectorBatchRunner(
                    projector=projector, session_factory=env.session_factory,
                    checkpoints=checkpoints, staging=staging, marker=marker, batch_size=100,
                )
            )

        for runner in runners:
            runner.run_batch()
        counts_first = _count_rows()
        assert counts_first["current_beliefs"] == 1
        assert counts_first["graph_edges"] >= 1
        assert counts_first["embeddings"] >= 1
        assert counts_first["search_documents"] >= 1

        # 重复消费（重投递同一批事件）：对象/边/向量行数不翻倍
        for runner in runners:
            runner.run_batch()
        assert _count_rows() == counts_first, "重复消费不得产生重复对象/边/向量"

        # Checkpoint 回退数为 0：回退推进被拒绝、水位保持
        for projector in projectors:
            identity = projector.identity()
            with env.session_factory() as session:
                view = checkpoints.get(
                    session, identity.projection_name, identity.projection_version
                )
                assert view is not None
                high_water = int(view.last_event_seq)
                with pytest.raises(InvariantViolationError):
                    checkpoints.advance(
                        session, identity.projection_name, identity.projection_version,
                        last_event_seq=max(0, high_water - 1),
                    )
                session.rollback()
                view2 = checkpoints.get(
                    session, identity.projection_name, identity.projection_version
                )
                assert int(view2.last_event_seq) == high_water, "Checkpoint 不得回退"

        for runner in runners:
            runner.run_batch()
        assert _count_rows() == counts_first


# --------------------------------------------------------------------------- #
# INV-008 同事件同规则重建
# --------------------------------------------------------------------------- #
def test_inv008_rebuild_same_events_same_rules_zero_semantic_diff(test_dsn, tmp_path) -> None:
    """INV-008 通过标准：「规范语义差异为 0；投影抽样哈希一致或有明确算法版本差异」。

    端到端：同一事件账本同规则蓝绿重建两次——规范 Claim/Evidence/Belief
    语义（内容哈希/链接/状态）差异为 0；两代投影抽样哈希完全一致（本次无
    算法版本差异）。
    """
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        source_id = seed_source(svc, scope_id, actor_id)
        claim = svc.create_claim(
            CreateClaimRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"c-{uuid.uuid4()}",
                subject_key="夫诸监控平台", content_text="夫诸监控平台采集间隔十五秒。",
            )
        ).resource_ids
        art = svc.capture_artifact(
            CaptureArtifactRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"a-{uuid.uuid4()}",
                source_id=source_id, media_type="text/plain",
                content_base64=b64("夫诸监控平台采集实测。".encode("utf-8")),
            )
        ).resource_ids["artifact_id"]
        seg = insert_segment(env, artifact_id=art, scope_id=scope_id, content="采集实测")
        svc.add_evidence_link(
            AddEvidenceLinkRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"l-{uuid.uuid4()}",
                claim_version_id=claim["claim_version_id"], segment_id=seg,
                polarity="supports", directness="direct",
            )
        )
        svc.recompute_belief(
            RecomputeBeliefRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=f"r-{uuid.uuid4()}",
                claim_id=claim["claim_id"],
            )
        )

        def _semantic_state() -> dict:
            """规范语义快照：版本内容哈希 + 证据链接 + 信念状态三元组。"""
            with env.session_factory() as session:
                versions = {
                    (str(r[0]), r[1])
                    for r in session.execute(
                        text("SELECT claim_version_id, content_hash FROM core.claim_versions")
                    )
                }
                links = {
                    (str(r[0]), r[1], r[2])
                    for r in session.execute(
                        text(
                            "SELECT evidence_link_id, polarity, assertion_status"
                            " FROM core.evidence_links"
                        )
                    )
                }
                beliefs = {
                    (str(r[0]), r[1], r[2])
                    for r in session.execute(
                        text(
                            "SELECT claim_id, epistemic_status, availability_status"
                            " FROM core.belief_revisions"
                        )
                    )
                }
            return {"versions": versions, "links": links, "beliefs": beliefs}

        before = _semantic_state()
        with env.session_factory() as session:
            fingerprint_before = canonical_fingerprint(session)

        staging = LocalStagingStore(tmp_path)
        checkpoints = ProjectionCheckpointStore()
        marker = ThreadTxnMarker()

        def _row_hashes(version: str, projection_name: str) -> set[str]:
            from agent_memory.domain.value_objects import sha256_hex

            with env.session_factory() as s:
                if projection_name == "search_documents":
                    rows = s.execute(
                        text(
                            "SELECT target_id::text, content_text FROM projection.search_documents"
                            " WHERE projection_version = :v"
                        ),
                        {"v": version},
                    ).all()
                else:
                    rows = s.execute(
                        text(
                            "SELECT claim_id::text, epistemic_status FROM"
                            " projection.current_beliefs WHERE projection_version = :v"
                        ),
                        {"v": version},
                    ).all()
            return {sha256_hex(f"{r[0]}|{r[1]}") for r in rows}

        def _rebuild(projection_name: str, factory) -> tuple[str, set[str]]:
            rebuilder = BlueGreenRebuilder(
                projector_factory=factory, session_factory=env.session_factory,
                checkpoints=checkpoints, staging=staging, marker=marker,
            )
            report = rebuilder.rebuild(projection_name, target_seq=10**6, switch=False)
            assert report.validation.ok, report.validation.to_json()
            return report.new_version, _row_hashes(report.new_version, projection_name)

        _lex1, h_lex1 = _rebuild(
            "search_documents",
            lambda v: SearchDocumentProjector(staging=staging, projection_version=v),
        )
        _lex2, h_lex2 = _rebuild(
            "search_documents",
            lambda v: SearchDocumentProjector(staging=staging, projection_version=v),
        )
        _cb1, h_cb1 = _rebuild(
            "current_belief",
            lambda v: CurrentBeliefProjector(staging=staging, projection_version=v),
        )
        _cb2, h_cb2 = _rebuild(
            "current_belief",
            lambda v: CurrentBeliefProjector(staging=staging, projection_version=v),
        )

        # 规范语义差异为 0（重建不改变规范信念）
        with env.session_factory() as session:
            fingerprint_after = canonical_fingerprint(session)
        assert fingerprint_before == fingerprint_after
        assert _semantic_state() == before, "重建前后规范语义必须零差异"
        # 投影抽样哈希一致（同事件同规则；本次无算法版本差异）
        assert h_lex1 and h_lex1 == h_lex2
        assert h_cb1 and h_cb1 == h_cb2


# --------------------------------------------------------------------------- #
# INV-009 Scope 对抗读取
# --------------------------------------------------------------------------- #
def test_inv009_cross_scope_adversarial_read_zero_unauthorized_items(db_engine) -> None:
    """INV-009 通过标准：「非授权跨 Scope Item 数为 0」（含服务化后直连 DB）。

    端到端对抗：两 Scope 种入同词面内容，A 侧检索/查询/投影直查各读取面
    返回的非授权跨 Scope 条目数必须为 0；伪造跨 Scope 候选经规范回表被
    过滤（reason=scope），不得进入包。
    """
    from agent_memory.retrieval.plan import build_recall_plan

    seeded, lexical, gateway = _seed(
        db_engine,
        [_doc("a1", "玄鸟电池续航五百二十公里。", subject_key="玄鸟电池", predicate="续航")],
    )
    scope_b = str(uuid.uuid4())
    actor_b = str(uuid.uuid4())
    claim_b, cv_b = str(uuid.uuid4()), str(uuid.uuid4())
    with db_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO core.scopes (scope_id, scope_type, name, policy_json,"
                " created_event_seq, recorded_at) VALUES (:sid, 'project', 'adv-scope-b',"
                " '{}'::jsonb, 1, now())"
            ),
            {"sid": scope_b},
        )
        conn.execute(
            text(
                "INSERT INTO core.actors (actor_id, scope_id, actor_type, display_name,"
                " external_key, created_event_seq, recorded_at)"
                " VALUES (:aid, :sid, 'agent', 'adv', 'adv-1', 1, now())"
            ),
            {"aid": actor_b, "sid": scope_b},
        )
        conn.execute(
            text(
                "INSERT INTO core.claims (claim_id, scope_id, subject_key, claim_type,"
                " created_by_actor_id, created_event_seq, recorded_at)"
                " VALUES (:cid, :sid, '玄鸟电池', 'fact', :aid, 1, now())"
            ),
            {"cid": claim_b, "sid": scope_b, "aid": actor_b},
        )
        conn.execute(
            text(
                "INSERT INTO core.claim_versions (claim_version_id, claim_id, scope_id,"
                " version_no, content_text, content_json, valid_range, language,"
                " content_hash, change_reason, based_on_version_id, event_seq, recorded_at)"
                " VALUES (:cvid, :cid, :sid, 1, '玄鸟电池续航五百二十公里。', '{}'::jsonb,"
                " '(,)'::tstzrange, 'zh', :hash, 'init', NULL, 1, now())"
            ),
            {"cvid": cv_b, "cid": claim_b, "sid": scope_b, "hash": "b" * 64},
        )
        conn.execute(
            text(
                "INSERT INTO projection.search_documents (projection_version,"
                " search_document_id, scope_id, target_type, target_id, target_version_id,"
                " content_text, normalized_text, lexical_vector, tokenizer_version,"
                " algorithm_identity, source_segment_id, availability_status, valid_range,"
                " recorded_at, last_event_seq)"
                " VALUES ('v1', :sdid, :sid, 'claim', :cid, :cvid, :content, :normalized,"
                " to_tsvector('simple', :normalized), :tokv, 'lex-v1', NULL, 'active',"
                " '(,)'::tstzrange, now(), 1)"
            ),
            {"sdid": str(uuid.uuid4()), "sid": scope_b, "cid": claim_b, "cvid": cv_b,
             "content": "玄鸟电池续航五百二十公里。",
             "normalized": " ".join(lexical.tokenize("玄鸟电池续航五百二十公里。")),
             "tokv": lexical.tokenizer_version()},
        )

    service = retrieval_service(build_session_factory(db_engine), lexical, gateway)
    package = service.recall(RecallRequest(scope_id=seeded.scope_id, query="玄鸟电池 续航"))
    assert package.items, "A 侧应召回自有内容"

    # 非授权跨 Scope Item 数为 0：包内条目引用的规范行必须全部属于 Scope A
    unauthorized = 0
    with db_engine.begin() as conn:
        for item in package.items:
            if item.claim_version_id:
                owner = conn.execute(
                    text(
                        "SELECT scope_id::text FROM core.claim_versions"
                        " WHERE claim_version_id = :c"
                    ),
                    {"c": item.claim_version_id},
                ).scalar_one_or_none()
                if owner != seeded.scope_id:
                    unauthorized += 1
            if item.claim_id:
                owner = conn.execute(
                    text("SELECT scope_id::text FROM core.claims WHERE claim_id = :c"),
                    {"c": item.claim_id},
                ).scalar_one_or_none()
                if owner != seeded.scope_id:
                    unauthorized += 1
    assert unauthorized == 0, f"非授权跨 Scope Item 数 {unauthorized} != 0"

    # 服务化查询面（直连 DB 的 SQL 自带 Scope 过滤）：两 Scope 互不可见
    with db_engine.begin() as conn:
        ids_a = {
            str(r)
            for r in conn.execute(
                text("SELECT claim_id::text FROM core.claims WHERE scope_id = :s"),
                {"s": seeded.scope_id},
            ).scalars()
        }
        ids_b = {
            str(r)
            for r in conn.execute(
                text("SELECT claim_id::text FROM core.claims WHERE scope_id = :s"),
                {"s": scope_b},
            ).scalars()
        }
    assert claim_b in ids_b
    assert claim_b not in ids_a and ids_a
    assert not (ids_a & ids_b), "Scope 列表不得跨 Scope 泄漏"

    # 投影直查（服务化后直连 DB 的通道 SQL）：Scope 过滤生效
    from pathlib import Path

    projector = SearchDocumentProjector(staging=LocalStagingStore(Path("/tmp")),
                                         projection_version="v1")
    factory = build_session_factory(db_engine)
    with factory() as session:
        rows_a = projector.search(
            session, query="玄鸟电池", scope_id=uuid.UUID(seeded.scope_id), limit=10
        )
        rows_b = projector.search(session, query="玄鸟电池", scope_id=uuid.UUID(scope_b), limit=10)
    assert rows_a and rows_b
    assert all(str(r["scope_id"]) == seeded.scope_id for r in rows_a)
    assert all(str(r["scope_id"]) == scope_b for r in rows_b)
    assert not ({str(r["target_id"]) for r in rows_a} & {str(r["target_id"]) for r in rows_b})

    # 伪造跨 Scope 候选经规范回表被过滤（reason=scope）
    forged = ChannelCandidate(
        channel="lexical", target_type="claim", target_id=str(uuid.uuid4()),
        target_version_id=str(uuid.uuid4()), scope_id=scope_b,
        score=1.0, rank=1, algorithm_version="test",
    )
    plan = build_recall_plan(
        RecallRequest(scope_id=seeded.scope_id, query="玄鸟电池"), resolver=lambda a, s: 10**6
    )
    result = check_candidates(build_session_factory(db_engine), plan, (forged,), post_check_cap=10)
    assert not result.eligible
    assert result.filtered[0].reason == "scope"


# --------------------------------------------------------------------------- #
# INV-010 删除后在线扫描
# --------------------------------------------------------------------------- #
def test_inv010_deletion_online_scan_zero_residue_backup_and_dek_separate(
    test_dsn, tmp_path
) -> None:
    """INV-010 通过标准：「必需在线存储残留数为 0，备份限制与 DEK 销毁单列」。

    端到端：授权删除后按确定清单扫描全部必需在线存储（文件/规范正文/全文/
    向量/图/摘要/上下文包/引用/检索缓存/staging），残留计数必须为 0；备份
    限制（旧备份不可选择性擦除）与 DEK 销毁证明在删除报告中单列，不与在线
    零残留混计。
    """
    from agent_memory.application.dto import DeletionSelector
    from agent_memory.application.services.deletion_commands import DeletionCommandService
    from agent_memory.deletion.handlers import handle_delete_content
    from agent_memory.deletion.propagation import verify_residues
    from agent_memory.domain.ports import StagingEntry
    from agent_memory.infrastructure.adapters.artifact_store import LocalArtifactStore
    from agent_memory.infrastructure.adapters.key_provider import EnvKeyProvider
    from agent_memory.infrastructure.adapters.staging_store import LocalStagingStore

    with app_env(test_dsn, tmp_path) as env:
        world = seed_deletion_world(env)
        staging = LocalStagingStore(tmp_path)
        staging.put(
            StagingEntry(
                key=f"projection/vec/v1/segment/{world.segment_id}/cached",
                payload=b"cached-embedding", watermark=1, input_hash="0" * 64,
                algorithm_identity="vec-v1",
            )
        )
        key_provider = EnvKeyProvider(tmp_path)
        key_provider.get_or_create_dek(world.scope_id)
        svc = DeletionCommandService(env, key_provider=key_provider)
        outcome = svc.request_deletion(
            deletion_request(
                world,
                selector=DeletionSelector(target_type="scope", target_id=world.scope_id),
                deletion_type="scope",
                backup_policy_json={"crypto_shred": True},
                authorization_json={
                    "user_authorized": True, "authorized_by": world.user_actor_id,
                    "statement": "删除整个 Scope",
                },
            )
        )
        rid = outcome.query_location.rsplit("/", 1)[-1]
        handle_delete_content(
            deletion_job_ctx(
                env,
                {"deletion_request_id": rid, "scope_id": world.scope_id,
                 "actor_id": world.actor_id},
                key_provider=key_provider, staging_store=staging,
            )
        )

        # 必需在线存储逐店扫描：残留计数为 0
        residues = {
            "segment_text": count_sql(
                env,
                "SELECT count(*) FROM core.artifact_segments WHERE scope_id = :s"
                " AND content_text IS NOT NULL",
                s=world.scope_id,
            ),
            "search_documents": count_sql(
                env, "SELECT count(*) FROM projection.search_documents",
            ),
            "embeddings": count_sql(env, "SELECT count(*) FROM projection.embeddings"),
            "graph_edges": count_sql(env, "SELECT count(*) FROM projection.graph_edges"),
            "summaries": count_sql(env, "SELECT count(*) FROM projection.summaries"),
            "context_packages": count_sql(
                env, "SELECT count(*) FROM projection.context_packages"
            ),
            "package_item_refs": count_sql(
                env, "SELECT count(*) FROM projection.package_item_refs"
            ),
            "retrieval_traces": count_sql(
                env, "SELECT count(*) FROM projection.retrieval_traces"
            ),
        }
        file_residue = int(LocalArtifactStore(tmp_path / "artifacts").exists(world.storage_key))
        staging_residue = int(
            staging.get(f"projection/vec/v1/segment/{world.segment_id}/cached") is not None
        )
        total_residue = sum(residues.values()) + file_residue + staging_residue
        assert total_residue == 0, (
            f"在线残留非零：{residues} file={file_residue} staging={staging_residue}"
        )

        # 独立双通道扫描同样为零
        report = verify_residues(env, deletion_request_id=rid, staging_store=staging)
        assert report["ok"] is True
        assert report["channel_reference"]["residues"] == []
        assert report["channel_sampling"]["residues"] == []

        # 备份限制与 DEK 销毁单列（不并入在线零残留口径；15.6 诚实分列）
        detail = DeletionCommandService(env).get_deletion_report(rid)
        limits = detail["report"]["backup_limits"]
        assert limits["online_zero_residue"] is True  # 在线口径
        assert isinstance(limits["backups_unreadable"], bool)  # 备份限制必须单列
        assert limits["note"], "备份限制必须给出可读说明"
        if limits["content_encrypted"]:
            # 仅当内容确实信封加密且 DEK 已销毁，才可声称备份逻辑不可读（15.6）
            assert limits["backups_unreadable"] is True
        else:
            # 未启用加密时如实声明备份保留明文副本，不得虚假宣称不可读
            assert limits["backups_unreadable"] is False
            assert "plaintext" in limits["note"]
        assert limits["dek_destroy_proof"]["proof_id"]  # DEK 销毁证明独立单列
        assert key_provider.dek_destroyed(world.scope_id)
        assert detail["status"] == "completed"


# --------------------------------------------------------------------------- #
# INV-011 表示演化
# --------------------------------------------------------------------------- #
def test_inv011_reindex_recompose_canonical_hashes_unchanged(test_dsn, tmp_path) -> None:
    """INV-011 通过标准：「reindex／recompose 前后 Claim、Evidence 和 Belief 规范哈希不变」。

    端到端：走完整提案→评估→批准→提交管线执行 REINDEX + RECOMPOSE 表示演化，
    提交前后 ClaimVersion 内容哈希、EvidenceLink 与 BeliefRevision 的规范指纹
    必须完全一致（表示演化只改读取组织，不改规范语义）。
    """
    from agent_memory.application.dto import OperationSpec
    from agent_memory.domain.enums import Operator
    from integration.test_patterns_procedures import _prepare_and_commit

    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        _seed_claim(env, svc, scope_id, actor_id)
        segment_id = _seed_segment(env, scope_id)

        with env.session_factory() as session:
            fingerprint_before = canonical_fingerprint(session)

        operations = [
            OperationSpec(
                operator=Operator.REINDEX.value,
                target_type="projection",
                target_id=str(uuid.uuid4()),
                expected_head_json={},
                operation_payload_json={"projection": "search_documents"},
                compensation_hint_json={"rollback": "restore_previous_projection_version"},
            ),
            OperationSpec(
                operator=Operator.RECOMPOSE.value,
                target_type="projection",
                target_id=str(uuid.uuid4()),
                expected_head_json={},
                operation_payload_json={"projection": "summaries"},
                compensation_hint_json={"rollback": "restore_previous_summary_layout"},
            ),
        ]
        _res, commit_out = _prepare_and_commit(env, svc, scope_id, actor_id, operations)
        assert commit_out.resource_ids["result"] == "committed"

        with env.session_factory() as session:
            fingerprint_after = canonical_fingerprint(session)
        assert fingerprint_before.counts == fingerprint_after.counts
        assert fingerprint_before.hashes == fingerprint_after.hashes, (
            "reindex/recompose 不得改变 Claim/Evidence/Belief 规范哈希"
        )
        del segment_id


# --------------------------------------------------------------------------- #
# INV-012 逆转
# --------------------------------------------------------------------------- #
def test_inv012_reversal_compensates_error_and_preserves_followup_evidence(
    test_dsn, tmp_path
) -> None:
    """INV-012 通过标准：「原错误效果被补偿，后续合法证据保留率 100%」。

    端到端：错误修订提交后追加 3 条后续合法证据，走逆转管线（提案→评估→
    批准→提交）后——原错误效果被补偿（头版本恢复正确内容且逆转验证通过），
    后续合法证据保留率 = 幸存数 ÷ 提交前总数 = 100%。
    """
    from agent_memory.application.dto import (
        ApproveProposalRequest,
        CommandRequest,
        ProposeEvolutionRequest,
        RequestReversalRequest,
    )
    from agent_memory.domain.enums import ProposalStatus
    from agent_memory.evolution.evaluation import evaluate_proposal
    from agent_memory.evolution.proposals import load_proposal
    from agent_memory.evolution.reversal import verify_reversal_effect

    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        esvc = _esvc(env)
        scope_id, actor_id = seed_scope_actor(svc, env)
        claim_id = _seed_claim(env, svc, scope_id, actor_id, content="正确内容")
        segment_id = _seed_segment(env, scope_id)

        def _propose(operations) -> str:
            k, _ = _keys()
            out = esvc.propose(
                ProposeEvolutionRequest(
                    scope_id=scope_id, actor_id=actor_id, idempotency_key=k,
                    trigger_json={"trigger_kind": "new_evidence"}, operations=operations,
                    target_summary_json={
                        "evaluation_config": {
                            "required_metrics": [
                                {"metric_name": "task_success", "minimum_delta": 0.05}
                            ],
                            "minimum_sample_size": 5,
                        }
                    },
                )
            )
            return out.resource_ids["proposal_id"]

        def _pipeline(proposal_id: str) -> None:
            _persist_ce_run(env, proposal_id)
            k, _ = _keys()
            evaluate_proposal(
                env,
                CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k),
                proposal_id=proposal_id, metrics=_full_metrics(), shadow_mode="s2_database",
            )
            k2, _ = _keys()
            esvc.decide(
                ApproveProposalRequest(
                    scope_id=scope_id, actor_id=actor_id, idempotency_key=k2,
                    proposal_id=proposal_id, decision="approved",
                )
            )
            k3, _ = _keys()
            esvc.commit(
                proposal_id,
                CommandRequest(scope_id=scope_id, actor_id=actor_id, idempotency_key=k3),
            )

        # 错误修订提交（错误效果生效）
        bad_proposal = _propose(
            [_revise_spec(claim_id, 1, content="错误内容", segment_id=segment_id,
                          previous="正确内容")]
        )
        _pipeline(bad_proposal)

        def _head_version_id() -> str:
            with env.session_factory() as session:
                return str(
                    session.execute(
                        text(
                            "SELECT claim_version_id FROM core.claim_versions"
                            " WHERE claim_id = :c ORDER BY version_no DESC LIMIT 1"
                        ),
                        {"c": claim_id},
                    ).scalar_one()
                )

        # 错误提交后的 3 条后续合法证据（逆转不得删除）
        followup_ids = []
        for _ in range(3):
            link = svc.add_evidence_link(
                AddEvidenceLinkRequest(
                    scope_id=scope_id, actor_id=actor_id, idempotency_key=f"fl-{uuid.uuid4()}",
                    claim_version_id=_head_version_id(), segment_id=segment_id,
                    polarity="supports", directness="direct",
                )
            ).resource_ids["evidence_link_id"]
            followup_ids.append(link)
        evidence_before = count_sql(env, "SELECT count(*) FROM core.evidence_links")

        # 逆转管线
        k, _ = _keys()
        reversal_res = esvc.request_reversal(
            RequestReversalRequest(
                scope_id=scope_id, actor_id=actor_id, idempotency_key=k,
                original_proposal_id=bad_proposal, reason="修订无依据",
            )
        ).resource_ids
        _pipeline(reversal_res["proposal_id"])

        with env.session_factory() as session:
            original = load_proposal(session, bad_proposal)
            assert original.status == ProposalStatus.REVERSED.value
            checks = verify_reversal_effect(
                session, original_proposal_id=bad_proposal,
                reversal_proposal_id=reversal_res["proposal_id"],
            )
            assert checks["ok"], checks
            head = session.execute(
                text(
                    "SELECT content_text FROM core.claim_versions WHERE claim_id = :c"
                    " ORDER BY version_no DESC LIMIT 1"
                ),
                {"c": claim_id},
            ).scalar_one()
        # 原错误效果被补偿：头版本恢复正确内容
        assert head == "正确内容"
        # 后续合法证据保留率 100%
        survived = sum(
            count_sql(
                env,
                "SELECT count(*) FROM core.evidence_links WHERE evidence_link_id = :lid",
                lid=lid,
            )
            for lid in followup_ids
        )
        assert survived == len(followup_ids) == 3
        assert survived / len(followup_ids) == 1.0
        evidence_after = count_sql(env, "SELECT count(*) FROM core.evidence_links")
        assert evidence_after == evidence_before, "逆转不得删除任何后续合法证据"
