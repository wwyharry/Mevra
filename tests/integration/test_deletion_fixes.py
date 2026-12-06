"""删除子系统缺陷回归（C3/C4/C7/C8/C13；文档 8.2、15.4、15.6、7.6）。

每个用例对应一个对抗评审确认缺陷：修复前失败、修复后通过的行为断言。
"""

from __future__ import annotations

import hashlib
import os
import subprocess
import sys
import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import text

from agent_memory.application.dto import (
    CaptureArtifactRequest,
    DeletionSelector,
    RequestDeletionRequest,
)
from agent_memory.application.services.deletion_commands import DeletionCommandService
from agent_memory.deletion.handlers import handle_delete_content
from agent_memory.deletion.orphans import sweep_orphan_artifacts
from agent_memory.deletion.propagation import verify_residues
from agent_memory.domain.errors import ContentDeletedError
from agent_memory.infrastructure.adapters.artifact_store import LocalArtifactStore
from agent_memory.infrastructure.adapters.key_provider import (
    EnvKeyProvider,
    decrypt_artifact_content,
)
from agent_memory.platform import paths
from agent_memory.workers.registry import JobContext, JobType
from integration import (
    app_env,
    b64,
    command_service,
    register_user_actor,
    seed_scope_actor,
    seed_source,
    truncate_all,
)

pytestmark = pytest.mark.integration

HASH64 = "0" * 64
SHARED_TEXT = "跨 Scope 共享内容：冷却塔巡检记录 C3。"
SECRET_TEXT = "加密正文：实验编号 C4-secret-0001。"


@pytest.fixture(autouse=True)
def _clean_tables(db_engine):
    """前置清库 + 用例后自动清库（隔离）。"""
    truncate_all(db_engine)
    yield


# --------------------------------------------------------------------------- #
# 测试辅助
# --------------------------------------------------------------------------- #
def _count(env, sql: str, **params) -> int:
    with env.session_factory() as session:
        return int(session.execute(text(sql), params).scalar_one())


def _new_scope(svc, env, name: str) -> tuple[str, str, str]:
    scope_id, actor_id = seed_scope_actor(svc, env, scope_name=name, actor_key=f"key-{name}")
    source_id = seed_source(svc, scope_id, actor_id)
    return scope_id, actor_id, source_id


def _capture(
    svc, env, scope_id: str, actor_id: str, source_id: str, content: str
) -> tuple[str, str]:
    artifact_id = svc.capture_artifact(
        CaptureArtifactRequest(
            scope_id=scope_id,
            actor_id=actor_id,
            idempotency_key=f"art-{uuid.uuid4()}",
            source_id=source_id,
            media_type="text/plain",
            content_base64=b64(content.encode("utf-8")),
            original_name="note.txt",
        )
    ).resource_ids["artifact_id"]
    with env.session_factory() as session:
        storage_key = str(
            session.execute(
                text("SELECT storage_key FROM core.artifacts WHERE artifact_id = :a"),
                {"a": artifact_id},
            ).scalar_one()
        )
    return artifact_id, storage_key


def _delete(
    env,
    svc,
    *,
    scope_id: str,
    actor_id: str,
    selector: DeletionSelector,
    deletion_type: str,
    key_provider=None,
    backup_policy_json: dict | None = None,
    authorization_json: dict | None = None,
) -> dict:
    req = RequestDeletionRequest(
        scope_id=scope_id,
        actor_id=actor_id,
        idempotency_key=f"del-{uuid.uuid4()}",
        selector=selector,
        deletion_type=deletion_type,
        backup_policy_json=backup_policy_json or {},
        authorization_json=authorization_json or {},
    )
    rid = DeletionCommandService(env).request_deletion(req).query_location.rsplit("/", 1)[-1]
    services = {"staging_store": None}
    if key_provider is not None:
        services["key_provider"] = key_provider
    report = handle_delete_content(
        _job_ctx(
            env,
            {"deletion_request_id": rid, "scope_id": scope_id, "actor_id": actor_id},
            **services,
        )
    )
    detail = DeletionCommandService(env).get_deletion_report(rid)
    return {"deletion_request_id": rid, "handler_report": report, "detail": detail}


def _job_ctx(env, payload: dict, *, job_type: JobType = JobType.DELETE_CONTENT, **services):
    class _Q:
        def heartbeat(self, handle, *, extend_seconds):  # noqa: ANN001
            return True

    from agent_memory.domain.ports import LeaseHandle

    handle = LeaseHandle(
        job_id=str(uuid.uuid4()),
        attempt_id=str(uuid.uuid4()),
        fence_token=1,
        worker_id="w-regression",
    )
    return JobContext(
        handle=handle,
        job_id=handle.job_id,
        job_type=job_type,
        job_version=1,
        payload=payload,
        scope_id=payload.get("scope_id"),
        correlation_id=None,
        attempt_no=1,
        queue=_Q(),
        model_gateway=None,
        services={"app_env": env, **services},
    )


def _insert_segment(env, *, artifact_id: str, scope_id: str, content: str) -> str:
    segment_id = str(uuid.uuid4())
    sha = hashlib.sha256(content.encode("utf-8")).hexdigest()
    with env.session_factory() as session:
        session.execute(
            text(
                "INSERT INTO core.artifact_segments"
                " (segment_id, artifact_id, scope_id, segment_ordinal, locator_json,"
                "  content_text, content_sha256, normalization_version, event_seq, recorded_at)"
                " VALUES (:sid, :aid, :scid, 1, '{}'::jsonb, :content, :hash,"
                "  'segment-norm-v1', 1, now())"
            ),
            {"sid": segment_id, "aid": artifact_id, "scid": scope_id,
             "content": content, "hash": sha},
        )
        session.commit()
    return segment_id


# --------------------------------------------------------------------------- #
# C13：全新解释器导入不再循环导入
# --------------------------------------------------------------------------- #
def test_c13_fresh_interpreter_import_smoke() -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from agent_memory.deletion.handlers import register_handlers; "
            "print('ok')",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "ok" in result.stdout


# --------------------------------------------------------------------------- #
# C3：跨 Scope 共享物理对象按引用计数删除（8.2）
# --------------------------------------------------------------------------- #
def test_c3_shared_storage_key_survives_until_last_reference(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_a, actor_a, source_a = _new_scope(svc, env, "c3-a")
        scope_b, actor_b, source_b = _new_scope(svc, env, "c3-b")
        art_a, key_a = _capture(svc, env, scope_a, actor_a, source_a, SHARED_TEXT)
        art_b, key_b = _capture(svc, env, scope_b, actor_b, source_b, SHARED_TEXT)
        assert key_a == key_b  # 内容寻址：跨 Scope 共享同一物理对象（8.2）

        _delete(
            env, svc,
            scope_id=scope_a, actor_id=actor_a,
            selector=DeletionSelector(target_type="artifact", target_id=art_a),
            deletion_type="artifact",
        )
        # 仍有 Scope B 合法引用：物理对象保留且可校验读取，A 仅清元数据
        store = LocalArtifactStore(tmp_path / "artifacts")
        assert store.open_verified(key_b) == SHARED_TEXT.encode("utf-8")
        assert _count(
            env,
            "SELECT count(*) FROM core.artifacts WHERE artifact_id = :a AND storage_key = :k",
            a=art_a, k=key_a,
        ) == 0
        assert _count(
            env,
            "SELECT count(*) FROM core.artifacts WHERE artifact_id = :a AND storage_key = :k",
            a=art_b, k=key_b,
        ) == 1

        _delete(
            env, svc,
            scope_id=scope_b, actor_id=actor_b,
            selector=DeletionSelector(target_type="artifact", target_id=art_b),
            deletion_type="artifact",
        )
        # 最后一个引用清除后物理对象才消失
        assert not store.exists(key_b)


# --------------------------------------------------------------------------- #
# C4：备份口径如实——未加密（默认配置）不谎称不可读
# --------------------------------------------------------------------------- #
def test_c4_unencrypted_backup_report_is_truthful(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id, source_id = _new_scope(svc, env, "c4-plain")
        user_actor_id = register_user_actor(
            svc, scope_id=scope_id, acting_actor_id=actor_id
        )
        _artifact_id, storage_key = _capture(
            svc, env, scope_id, actor_id, source_id, SHARED_TEXT
        )
        provider = EnvKeyProvider(tmp_path / "keys")
        result = _delete(
            env, svc,
            scope_id=scope_id, actor_id=actor_id,
            selector=DeletionSelector(target_type="scope", target_id=scope_id),
            deletion_type="scope",
            key_provider=provider,
            backup_policy_json={"crypto_shred": True},
            authorization_json={
                "user_authorized": True,
                "authorized_by": user_actor_id,
                "statement": "删除整个 Scope",
            },
        )
        limits = result["detail"]["report"]["backup_limits"]
        assert limits["online_zero_residue"] is True
        assert limits["backups_unreadable"] is False
        assert "plaintext copy" in limits["note"]
        assert not LocalArtifactStore(tmp_path / "artifacts").exists(storage_key)


# --------------------------------------------------------------------------- #
# C4（方案 A）：开启信封加密走全链路，DEK 销毁后不可解包
# --------------------------------------------------------------------------- #
def test_c4_encrypted_capture_and_crypto_shred_chain(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        provider = EnvKeyProvider(tmp_path / "keys")
        env.key_provider = provider
        env.encryption_enabled = True
        svc = command_service(env)
        scope_id, actor_id, source_id = _new_scope(svc, env, "c4-enc")
        user_actor_id = register_user_actor(
            svc, scope_id=scope_id, acting_actor_id=actor_id
        )
        artifact_id, storage_key = _capture(
            svc, env, scope_id, actor_id, source_id, SECRET_TEXT
        )

        store = LocalArtifactStore(tmp_path / "artifacts")
        ciphertext = store.open_verified(storage_key)
        assert SECRET_TEXT.encode("utf-8") not in ciphertext  # 落盘为密文
        with env.session_factory() as session:
            metadata = session.execute(
                text("SELECT encryption_json FROM core.artifacts WHERE artifact_id = :a"),
                {"a": artifact_id},
            ).scalar_one()
        assert metadata and metadata["wrapped_dek_b64"]
        plaintext = decrypt_artifact_content(provider, scope_id, metadata, ciphertext)
        assert plaintext.decode("utf-8") == SECRET_TEXT

        # 读取路径（ARTIFACT_PARSE 经 open_verified + KeyProvider 解密）走通全链路
        from agent_memory.application.handlers import handle_artifact_parse

        handle_artifact_parse(
            _job_ctx(
                env,
                {
                    "artifact_id": artifact_id,
                    "scope_id": scope_id,
                    "actor_id": actor_id,
                    "parser_version": "text-split-v1",
                },
                job_type=JobType.ARTIFACT_PARSE,
            )
        )
        with env.session_factory() as session:
            parsed = session.execute(
                text(
                    "SELECT content_text FROM core.artifact_segments"
                    " WHERE artifact_id = :a ORDER BY segment_ordinal"
                ),
                {"a": artifact_id},
            ).scalars().all()
        assert parsed and "".join(parsed) == SECRET_TEXT

        result = _delete(
            env, svc,
            scope_id=scope_id, actor_id=actor_id,
            selector=DeletionSelector(target_type="scope", target_id=scope_id),
            deletion_type="scope",
            key_provider=provider,
            backup_policy_json={"crypto_shred": True},
            authorization_json={
                "user_authorized": True,
                "authorized_by": user_actor_id,
                "statement": "删除整个 Scope",
            },
        )
        limits = result["detail"]["report"]["backup_limits"]
        assert limits["backups_unreadable"] is True
        assert limits["content_encrypted"] is True
        assert limits["dek_destroy_proof"]["proof_id"]
        assert provider.dek_destroyed(scope_id)
        with pytest.raises(ContentDeletedError):
            decrypt_artifact_content(provider, scope_id, metadata, ciphertext)


# --------------------------------------------------------------------------- #
# C7：BeliefRevision / TransformationLineage 规范正文化清
# --------------------------------------------------------------------------- #
def test_c7_belief_revision_and_lineage_payload_cleared(test_dsn, tmp_path) -> None:
    from integration.test_deletion import _seed_world

    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        svc = command_service(env)
        actor_id = world.actor_id
        # 引用被删 Segment 的转换谱系（参数含可逆表示）
        with env.session_factory() as session:
            session.execute(
                text(
                    "INSERT INTO core.transformation_lineage"
                    " (lineage_id, scope_id, output_type, output_id, input_type, input_id,"
                    "  transformation_type, algorithm_or_model_version, prompt_version,"
                    "  parameters_json, actor_id, event_seq, recorded_at)"
                    " VALUES (:lid, :sid, 'observation', :out, 'claim_version', :inp,"
                    "  'extract', 'stub-v1', NULL, :params, :actor, 1, now())"
                ),
                {
                    "lid": str(uuid.uuid4()),
                    "sid": world.scope_id,
                    "out": str(uuid.uuid4()),
                    "inp": world.claim_version_id,
                    "params": '{"raw": "lineage-secret-C7"}',
                    "actor": actor_id,
                },
            )
            session.commit()

        _delete(
            env, svc,
            scope_id=world.scope_id, actor_id=world.actor_id,
            selector=DeletionSelector(target_type="claim", target_id=world.claim_id),
            deletion_type="claim",
        )

        # BeliefRevision.rationale_json 不残留（C7）
        assert _count(
            env,
            "SELECT count(*) FROM core.belief_revisions"
            " WHERE claim_id = :c AND rationale_json <> '{}'::jsonb",
            c=world.claim_id,
        ) == 0
        # TransformationLineage.parameters_json 不残留
        assert _count(
            env,
            "SELECT count(*) FROM core.transformation_lineage"
            " WHERE input_id = :s AND parameters_json <> '{}'::jsonb",
            s=world.claim_version_id,
        ) == 0


# --------------------------------------------------------------------------- #
# C7：双通道补全（current_beliefs / 幸存转述文本 / 冻结后新写入）
# --------------------------------------------------------------------------- #
def test_c7_dual_channel_covers_beliefs_paraphrase_and_post_freeze(
    test_dsn, tmp_path
) -> None:
    from integration.test_deletion import _seed_world

    with app_env(test_dsn, tmp_path) as env:
        world = _seed_world(env)
        svc = command_service(env)
        # 仅删 Claim1：Claim2 及其派生副本存活，作为「幸存转述」载体
        result = _delete(
            env, svc,
            scope_id=world.scope_id, actor_id=world.actor_id,
            selector=DeletionSelector(target_type="claim", target_id=world.claim_id),
            deletion_type="claim",
        )
        rid = result["deletion_request_id"]
        watermark = int(
            result["detail"]["report"]["frozen_watermark"]
        )

        with env.session_factory() as session:
            # 通道 A：current_beliefs 残留行
            session.execute(
                text(
                    "INSERT INTO projection.current_beliefs"
                    " (projection_version, scope_id, claim_id, claim_version_id,"
                    "  belief_revision_id, epistemic_status, verification_status,"
                    "  availability_status, confidence, last_event_seq, built_at)"
                    " VALUES ('cb-attack', :sid, :cid, :cvid, :brid, 'supported',"
                    "  'verified', 'active', NULL, 1, now())"
                ),
                {
                    "sid": world.scope_id,
                    "cid": world.claim_id,
                    "cvid": world.claim_version_id,
                    "brid": world.belief_revision_id,
                },
            )
            # 通道 B：幸存 SearchDocument 正文转述被删目标 id
            session.execute(
                text(
                    "INSERT INTO projection.search_documents"
                    " (projection_version, search_document_id, scope_id, target_type, target_id,"
                    "  target_version_id, content_text, normalized_text, lexical_vector,"
                    "  tokenizer_version, algorithm_identity, source_segment_id,"
                    "  availability_status, valid_range, recorded_at, last_event_seq)"
                    " VALUES ('lex-paraphrase', :sdid, :sid, 'claim', :survivor, NULL,"
                    "  :content, :content, to_tsvector('simple', :content), 'jieba-v1',"
                    "  'lex-v1', NULL, 'active', '(,)'::tstzrange, now(), 1)"
                ),
                {
                    "sdid": uuid.uuid4(),
                    "sid": world.scope_id,
                    "survivor": world.claim2_id,
                    "content": f"转述副本仍引用 {world.claim_id}",
                },
            )
            # 通道 B：幸存 Summary 来源清单仍引用被删目标
            session.execute(
                text(
                    "INSERT INTO projection.summaries"
                    " (summary_id, projection_version, scope_id, target_type, target_id,"
                    "  target_version_id, summary_text, summary_hash, template_version,"
                    "  model_identity, source_manifest_json, coverage_json, omissions_json,"
                    "  last_event_seq, created_at)"
                    " VALUES (:mid, 'sum-paraphrase', :sid, 'claim', :survivor, NULL,"
                    "  '摘要保留旧引用', :hash, 'tpl-v1', 'stub-model', :manifest,"
                    "  '{}'::jsonb, '{}'::jsonb, 1, now())"
                ),
                {
                    "mid": uuid.uuid4(),
                    "sid": world.scope_id,
                    "survivor": world.claim2_id,
                    "hash": HASH64,
                    "manifest": '{"targets": ["%s"]}' % world.claim_id,
                },
            )
            # 冻结后新写入：last_event_seq 高于冻结水位
            session.execute(
                text(
                    "INSERT INTO projection.search_documents"
                    " (projection_version, search_document_id, scope_id, target_type, target_id,"
                    "  target_version_id, content_text, normalized_text, lexical_vector,"
                    "  tokenizer_version, algorithm_identity, source_segment_id,"
                    "  availability_status, valid_range, recorded_at, last_event_seq)"
                    " VALUES ('lex-post-freeze', :sdid, :sid, 'claim_version', :tid, NULL,"
                    "  '冻结后写入', '冻结后写入', to_tsvector('simple', '冻结后写入'),"
                    "  'jieba-v1', 'lex-v1', NULL, 'active', '(,)'::tstzrange, now(), :seq)"
                ),
                {
                    "sdid": uuid.uuid4(),
                    "sid": world.scope_id,
                    "tid": world.claim_version_id,
                    "seq": watermark + 100,
                },
            )
            session.commit()

        report = verify_residues(env, deletion_request_id=rid)
        assert report["ok"] is False
        stores_a = {r["store"] for r in report["channel_reference"]["residues"]}
        stores_b = {r["store"] for r in report["channel_sampling"]["residues"]}
        assert "current_beliefs" in stores_a or "post_freeze:current_beliefs" in stores_a
        assert "post_freeze:search_documents" in stores_a
        assert "search_documents_text" in stores_b
        assert "summaries_source_manifest" in stores_b


# --------------------------------------------------------------------------- #
# C8：孤儿清理——DB 引用清单 + 哈希校验 + 宽限期
# --------------------------------------------------------------------------- #
def _write_object(root, data: bytes, *, age_seconds: int) -> str:
    digest = hashlib.sha256(data).hexdigest()
    objects_dir = paths.ensure_data_layout(root)["artifacts_objects"]
    path = objects_dir / digest[:2] / digest
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    stamp = datetime.now(UTC).timestamp() - age_seconds
    os.utime(path, (stamp, stamp))
    return f"objects/{digest[:2]}/{digest}"


def test_c8_orphan_sweep_reference_hash_and_grace(test_dsn, tmp_path) -> None:
    with app_env(test_dsn, tmp_path) as env:
        svc = command_service(env)
        scope_id, actor_id, source_id = _new_scope(svc, env, "c8")
        _artifact_id, referenced_key = _capture(
            svc, env, scope_id, actor_id, source_id, SHARED_TEXT
        )
        root = tmp_path / "artifacts"
        store = LocalArtifactStore(root)

        old_orphan = _write_object(root, b"old-orphan-c8", age_seconds=7200)
        young_orphan = _write_object(root, b"young-orphan-c8", age_seconds=5)
        # 哈希不匹配文件：文件名使用错误摘要，绝不按孤儿静默删除
        wrong_digest = "f" * 64
        bad_dir = paths.ensure_data_layout(root)["artifacts_objects"] / wrong_digest[:2]
        bad_dir.mkdir(parents=True, exist_ok=True)
        bad_path = bad_dir / wrong_digest
        bad_path.write_bytes(b"corrupted-content")
        old = datetime.now(UTC).timestamp() - 7200
        os.utime(bad_path, (old, old))

        result = sweep_orphan_artifacts(
            session_factory=env.session_factory,
            artifact_store=store,
            data_root=root,
            grace_seconds=60,
        )
        assert result["deleted"] == 1
        assert result["deleted_keys"] == [old_orphan]
        assert result["retained_by_grace"] == 1
        assert result["retained_by_grace_keys"] == [young_orphan]
        assert result["hash_mismatch"] == 1
        assert store.exists(referenced_key)  # 有 DB 引用：保留
        assert store.exists(young_orphan)  # 宽限期内：保留
        assert bad_path.is_file()  # 哈希不匹配：保留待人工处置

        # dry-run 不删除
        dry_orphan = _write_object(root, b"dry-run-c8", age_seconds=7200)
        dry = sweep_orphan_artifacts(
            session_factory=env.session_factory,
            artifact_store=store,
            data_root=root,
            grace_seconds=60,
            dry_run=True,
        )
        assert dry["would_delete"] == 1
        assert dry["would_delete_keys"] == [dry_orphan]
        assert store.exists(dry_orphan)
