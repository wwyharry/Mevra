"""检索扩展 Pattern/Procedure 规范回表回归测试（文档 6.10、10.7、5.3）。

P1-B：Pattern/Procedure 扩展条目此前未经规范回表——Pattern 显式丢弃 Scope、
两者都缺少 Tombstone 校验，导致已删除对象或跨 Scope 对象经扩展路径泄漏进包。
修复后 Pattern 需 join Pattern 校验 Scope，两者均校验 Tombstone 并记 unknown。
"""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import text

from agent_memory.retrieval.expansion import _procedure_items
from integration import app_env, seed_scope_actor, truncate_all
from integration.test_retrieval_evidence_chain import _expand, _load_facts, _setup_claim

pytestmark = pytest.mark.integration

_LARGE_SEQ = 10**9


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    truncate_all(db_engine)
    yield


def _seed_episode(env, scope_id: str, actor_id: str) -> str:
    episode_id = str(uuid.uuid4())
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.episodes"
                " (episode_id, scope_id, episode_type, started_at, ended_at,"
                "  environment_json, agent_actor_id, parent_episode_id, event_seq, recorded_at)"
                " VALUES (:eid, :sid, 'task', now(), NULL, '{}'::jsonb, :aid, NULL, 1, now())"
            ),
            {"eid": episode_id, "sid": scope_id, "aid": actor_id},
        )
        session.commit()
    return episode_id


def _seed_pattern(
    env, *, scope_id: str, actor_id: str, claim_version_id: str
) -> tuple[str, str]:
    """落 Pattern / PatternVersion / PatternSupport（返回 (pattern_id, pv_id)）。"""
    episode_id = _seed_episode(env, scope_id, actor_id)
    pattern_id = str(uuid.uuid4())
    pv_id = str(uuid.uuid4())
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.patterns"
                " (pattern_id, scope_id, pattern_type, created_by_actor_id,"
                "  created_event_seq, recorded_at)"
                " VALUES (:p, :s, 'generalization', :a, 1, now())"
            ),
            {"p": pattern_id, "s": scope_id, "a": actor_id},
        )
        session.execute(
            text(
                "INSERT INTO core.pattern_versions"
                " (pattern_version_id, pattern_id, version_no, statement_json,"
                "  observation_coverage_json, claimed_coverage_json, unknown_regions_json,"
                "  exceptions_json, valid_range, event_seq, recorded_at)"
                " VALUES (:pv, :p, 1, '{\"text\": \"抽象陈述\"}'::jsonb,"
                "  '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb,"
                "  tstzrange(NULL, NULL, '[)'), 2, now())"
            ),
            {"pv": pv_id, "p": pattern_id},
        )
        session.execute(
            text(
                "INSERT INTO core.pattern_supports"
                " (pattern_support_id, pattern_version_id, support_type, claim_version_id,"
                "  episode_id, source_group_id, support_role, counterexample_status,"
                "  event_seq, recorded_at)"
                " VALUES (:ps, :pv, 'observed', :cv, :e, NULL, 'support', NULL, 3, now())"
            ),
            {
                "ps": str(uuid.uuid4()),
                "pv": pv_id,
                "cv": claim_version_id,
                "e": episode_id,
            },
        )
        session.commit()
    return pattern_id, pv_id


def _seed_procedure(env, *, scope_id: str, actor_id: str) -> tuple[str, str]:
    """落 Procedure / ProcedureVersion（返回 (procedure_id, pv_id)）。"""
    procedure_id = str(uuid.uuid4())
    pv_id = str(uuid.uuid4())
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.procedures"
                " (procedure_id, scope_id, created_by_actor_id, created_event_seq, recorded_at)"
                " VALUES (:p, :s, :a, 1, now())"
            ),
            {"p": procedure_id, "s": scope_id, "a": actor_id},
        )
        session.execute(
            text(
                "INSERT INTO core.procedure_versions"
                " (procedure_version_id, procedure_id, version_no, preconditions_json,"
                "  required_tools_json, steps_json, expected_outcome_json,"
                "  completion_criteria_json, contraindications_json, failure_handling_json,"
                "  stop_conditions_json, human_checkpoints_json, permission_ceiling_json,"
                "  compatible_environment_json, promotion_level, event_seq, recorded_at)"
                " VALUES (:pv, :p, 1, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb,"
                "  '{\"text\": \"预期结果\"}'::jsonb, '{}'::jsonb,"
                "  '[\"禁用于生产\"]'::jsonb, '{}'::jsonb, '[\"异常即停\"]'::jsonb,"
                "  '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, 'candidate', 2, now())"
            ),
            {"pv": pv_id, "p": procedure_id},
        )
        session.commit()
    return procedure_id, pv_id


def _tombstone(env, *, scope_id: str, target_type: str, target_token: str) -> None:
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.tombstones"
                " (tombstone_id, scope_id, target_type, target_token, deletion_type,"
                "  deleted_at, deletion_request_id, event_seq)"
                " VALUES (:tid, :sid, :tt, :tok, 'target', now(), :dr, 4)"
            ),
            {
                "tid": str(uuid.uuid4()),
                "sid": scope_id,
                "tt": target_type,
                "tok": target_token,
                "dr": str(uuid.uuid4()),
            },
        )
        session.commit()


def _pattern_items_of(expanded):
    return [it for it in expanded.items if it.facts.target_type == "pattern"]


def test_deleted_pattern_not_in_expansion(test_dsn, tmp_path):
    """删除 Pattern 后其条目不再进入扩展/包，并记 pattern_deleted unknown（6.10）。"""
    with app_env(test_dsn, tmp_path) as env:
        _svc, scope_id, actor_id, _source_id, claim = _setup_claim(env)
        pattern_id, pv_id = _seed_pattern(
            env, scope_id=scope_id, actor_id=actor_id, claim_version_id=claim["claim_version_id"]
        )
        facts, _ = _load_facts(env, scope_id=scope_id, claim=claim)
        assert facts is not None
        before = _expand(env, facts, scope_id)
        assert [it.facts.target_id for it in _pattern_items_of(before)] == [pattern_id]

        _tombstone(env, scope_id=scope_id, target_type="pattern", target_token=pattern_id)

        after = _expand(env, facts, scope_id)
        assert _pattern_items_of(after) == []
        assert any(u.startswith(f"pattern_deleted:{pv_id}") for u in after.unknowns)


def test_cross_scope_pattern_not_leaked(test_dsn, tmp_path):
    """其他 Scope 的 Pattern 不得进入本 Scope 的扩展/包（10.7 不泄露存在性）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc, scope_id, actor_id, _source_id, claim = _setup_claim(env)
        other_scope_id, other_actor_id = seed_scope_actor(
            svc, env, scope_name="other-scope"
        )
        # Pattern 属于 other Scope，但其支撑链接挂在主 Scope 的 claim_version 上
        pattern_id, _pv_id = _seed_pattern(
            env,
            scope_id=other_scope_id,
            actor_id=other_actor_id,
            claim_version_id=claim["claim_version_id"],
        )
        facts, _ = _load_facts(env, scope_id=scope_id, claim=claim)
        assert facts is not None
        expanded = _expand(env, facts, scope_id)
        assert all(it.facts.target_id != pattern_id for it in _pattern_items_of(expanded))
        # 不泄露对方 Scope 存在性：不得出现任何 pattern 条目
        assert _pattern_items_of(expanded) == []


def test_deleted_procedure_not_in_expansion(test_dsn, tmp_path):
    """删除 Procedure 后其条目不再进入扩展，并记 procedure_deleted unknown（6.10）。"""
    with app_env(test_dsn, tmp_path) as env:
        _svc, scope_id, actor_id, _source_id, _claim = _setup_claim(env)
        procedure_id, pv_id = _seed_procedure(
            env, scope_id=scope_id, actor_id=actor_id
        )
        edge_targets = {("procedure", procedure_id)}
        with env.session_factory() as session:
            items, unknowns = _procedure_items(
                session,
                edge_targets=edge_targets,
                target_seq=_LARGE_SEQ,
                scope_id=scope_id,
            )
        assert [it.facts.target_id for it in items] == [procedure_id]
        assert unknowns == []

        _tombstone(env, scope_id=scope_id, target_type="procedure", target_token=procedure_id)

        with env.session_factory() as session:
            items_after, unknowns_after = _procedure_items(
                session,
                edge_targets=edge_targets,
                target_seq=_LARGE_SEQ,
                scope_id=scope_id,
            )
        assert items_after == []
        assert any(u.startswith(f"procedure_deleted:{pv_id}") for u in unknowns_after)


def test_cross_scope_procedure_not_leaked(test_dsn, tmp_path):
    """其他 Scope 的 Procedure 不得进入本 Scope 的扩展（5.3、10.7）。"""
    with app_env(test_dsn, tmp_path) as env:
        svc, scope_id, _actor_id, _source_id, _claim = _setup_claim(env)
        other_scope_id, other_actor_id = seed_scope_actor(
            svc, env, scope_name="other-scope"
        )
        procedure_id, _pv_id = _seed_procedure(
            env, scope_id=other_scope_id, actor_id=other_actor_id
        )
        with env.session_factory() as session:
            items, _unknowns = _procedure_items(
                session,
                edge_targets={("procedure", procedure_id)},
                target_seq=_LARGE_SEQ,
                scope_id=scope_id,
            )
        assert items == []
