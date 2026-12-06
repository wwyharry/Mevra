"""备份与恢复演练测试（文档 17.4—17.6、3.5；标记 recovery）。

覆盖：
- 小数据集 → 备份 → 恢复到独立库：对象计数与事件水位一致；
- 恢复后 Tombstone 应用：被删内容不复活（17.6）；
- BackupManifest 校验：篡改哈希被检出（17.4 自校验 + 校验文件）；
- DEK 销毁状态核对路径（15.6、17.6）；
- 备份期间正常规范写入不被长时间阻塞（3.5 维护锁语义）。

真实 PostgreSQL + 临时数据根；恢复库名唯一化防冲突（conftest.db_engine 为源库）。
"""

from __future__ import annotations

import threading
import time
import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine, make_url

from agent_memory.domain.errors import InvariantViolationError
from agent_memory.domain.event_types import (
    ACTOR_REGISTERED,
    ARTIFACT_CAPTURED,
    ARTIFACT_DELETED,
    CLAIM_CREATED,
    CLAIM_VERSION_APPENDED,
    SCOPE_CREATED,
)
from agent_memory.infrastructure.adapters.artifact_store import LocalArtifactStore
from agent_memory.infrastructure.adapters.key_provider import EnvKeyProvider
from agent_memory.infrastructure.backup import (
    ArtifactHashEntry,
    BackupManifest,
    finalize_backup_files,
    run_backup,
    run_restore,
    verify_backup_dir,
    write_checksum_file,
)
from agent_memory.infrastructure.backup.manifest import MANIFEST_FILENAME
from agent_memory.infrastructure.backup.restore import (
    count_objects,
    drop_restore_database,
    new_restore_database_name,
)
from agent_memory.infrastructure.db.maintenance_lock import MaintenanceLock

from agent_memory.platform import fs as platform_fs

def _alembic_head() -> str:
    """当前迁移头（随迁移演进；备份清单 schema_version 应与之一致）。"""
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    repo_root = Path(__file__).resolve().parents[2]
    cfg = Config(str(repo_root / "alembic.ini"))
    return str(ScriptDirectory.from_config(cfg).get_current_head())


pytestmark = [pytest.mark.recovery, pytest.mark.integration]

#: 通用 64 位十六进制哈希占位（CHAR(64)）
HASH = "0" * 64

#: 规范写入延迟上限（秒）：维护锁不得长时间阻塞正常写入（文档 3.5）
WRITE_LATENCY_LIMIT = 2.0


# --------------------------------------------------------------------------- #
# 夹具
# --------------------------------------------------------------------------- #
@pytest.fixture()
def data_root(tmp_path: Path) -> Path:
    root = tmp_path / "data_root"
    root.mkdir(parents=True, exist_ok=True)
    return root


@pytest.fixture()
def restore_root(tmp_path: Path) -> Path:
    root = tmp_path / "restore_root"
    root.mkdir(parents=True, exist_ok=True)
    return root


@pytest.fixture()
def restore_db(test_dsn: str) -> Iterator[tuple[str, str]]:
    """自建恢复库夹具：唯一库名防冲突；测试中不预建，由 run_restore 创建。

    返回 (database_name, admin_dsn)；收尾强制删除隔离库。
    """
    admin_url = make_url(test_dsn).set(database="postgres")
    admin_dsn = admin_url.render_as_string(hide_password=False)
    name = new_restore_database_name()
    yield name, admin_dsn
    drop_restore_database(admin_dsn, name)


def _target_dsn(test_dsn: str, dbname: str) -> str:
    return make_url(test_dsn).set(database=dbname).render_as_string(hide_password=False)


# --------------------------------------------------------------------------- #
# 数据集构造（scope/actor/artifact/claim/事件，文档 6.3—6.7）
# --------------------------------------------------------------------------- #
def _insert_event(
    conn,
    *,
    event_seq: int,
    event_type: str,
    aggregate_type: str,
    aggregate_id: uuid.UUID,
    scope_id: uuid.UUID,
    actor_id: uuid.UUID,
) -> None:
    conn.execute(
        text(
            "INSERT INTO core.domain_events "
            "(event_seq, event_id, event_type, event_version, aggregate_type, aggregate_id, "
            " scope_id, actor_id, occurred_at, recorded_at, correlation_id, causation_id, "
            " idempotency_key, payload_json, payload_sha256, commit_kind) "
            "VALUES (:eseq, :eid, :etype, 1, :atype, :aid, :sid, :actor, now(), now(), "
            " NULL, NULL, :idem, '{}'::jsonb, NULL, 'normal')"
        ),
        {
            "eseq": event_seq,
            "eid": uuid.uuid4(),
            "etype": event_type,
            "atype": aggregate_type,
            "aid": aggregate_id,
            "sid": scope_id,
            "actor": actor_id,
            "idem": f"idem-{event_seq}",
        },
    )


def _seed_dataset(conn, store: LocalArtifactStore) -> dict[str, object]:
    """小数据集：scope/actor/artifact/claim/claim_versions/事件 + 账本检查点。

    规范行先落库、事件后登记：domain_events.actor_id 外键要求主体行在场
    （一次原子规范提交的语义等价；文档 7.1）。
    """
    scope_id = uuid.uuid4()
    actor_id = uuid.uuid4()
    artifact_id = uuid.uuid4()
    claim_id = uuid.uuid4()
    cv1_id = uuid.uuid4()
    cv2_id = uuid.uuid4()

    conn.execute(
        text(
            "INSERT INTO core.scopes "
            "(scope_id, scope_type, name, policy_json, created_event_seq, recorded_at) "
            "VALUES (:sid, 'user', 'backup-test-scope', '{}'::jsonb, 1, now())"
        ),
        {"sid": scope_id},
    )
    conn.execute(
        text(
            "INSERT INTO core.actors "
            "(actor_id, scope_id, actor_type, display_name, external_key, "
            " created_event_seq, recorded_at) "
            "VALUES (:aid, :sid, 'agent', 'backup-tester', 'backup-tester-1', 2, now())"
        ),
        {"aid": actor_id, "sid": scope_id},
    )

    content = "量子计算实验记录与验证".encode()
    stored = store.put_bytes(content)
    conn.execute(
        text(
            "INSERT INTO core.artifacts "
            "(artifact_id, scope_id, artifact_type, media_type, sha256, size_bytes, "
            " storage_key, encryption_json, original_name, captured_at, parser_version, "
            " event_seq, recorded_at) "
            "VALUES (:aid, :sid, 'file', 'text/plain', :sha, :size, :key, NULL, "
            " 'experiment.txt', now(), NULL, 3, now())"
        ),
        {
            "aid": artifact_id,
            "sid": scope_id,
            "sha": stored.sha256,
            "size": stored.size_bytes,
            "key": stored.storage_key,
        },
    )
    conn.execute(
        text(
            "INSERT INTO core.claims "
            "(claim_id, scope_id, subject_key, claim_type, created_by_actor_id, "
            " created_event_seq, recorded_at) "
            "VALUES (:cid, :sid, 'subject_quantum', 'fact', :aid, 4, now())"
        ),
        {"cid": claim_id, "sid": scope_id, "aid": actor_id},
    )
    _insert_claim_version(
        conn,
        claim_version_id=cv1_id,
        claim_id=claim_id,
        scope_id=scope_id,
        version_no=1,
        content_text="量子计算实验记录与验证",
        based_on=None,
        event_seq=5,
    )
    _insert_claim_version(
        conn,
        claim_version_id=cv2_id,
        claim_id=claim_id,
        scope_id=scope_id,
        version_no=2,
        content_text="修订后的量子计算结论",
        based_on=cv1_id,
        event_seq=6,
    )

    # 事件账本（6.7）：每个规范动作一条事件，event_seq 与规范行一一对应
    _insert_event(
        conn,
        event_seq=1,
        event_type=SCOPE_CREATED,
        aggregate_type="scope",
        aggregate_id=scope_id,
        scope_id=scope_id,
        actor_id=actor_id,
    )
    _insert_event(
        conn,
        event_seq=2,
        event_type=ACTOR_REGISTERED,
        aggregate_type="actor",
        aggregate_id=actor_id,
        scope_id=scope_id,
        actor_id=actor_id,
    )
    _insert_event(
        conn,
        event_seq=3,
        event_type=ARTIFACT_CAPTURED,
        aggregate_type="artifact",
        aggregate_id=artifact_id,
        scope_id=scope_id,
        actor_id=actor_id,
    )
    _insert_event(
        conn,
        event_seq=4,
        event_type=CLAIM_CREATED,
        aggregate_type="claim",
        aggregate_id=claim_id,
        scope_id=scope_id,
        actor_id=actor_id,
    )
    _insert_event(
        conn,
        event_seq=5,
        event_type=CLAIM_VERSION_APPENDED,
        aggregate_type="claim_version",
        aggregate_id=cv1_id,
        scope_id=scope_id,
        actor_id=actor_id,
    )
    _insert_event(
        conn,
        event_seq=6,
        event_type=CLAIM_VERSION_APPENDED,
        aggregate_type="claim_version",
        aggregate_id=cv2_id,
        scope_id=scope_id,
        actor_id=actor_id,
    )
    conn.execute(
        text(
            "INSERT INTO ops.ledger_checkpoints "
            "(checkpoint_name, last_committed_event_seq, updated_at) "
            "VALUES ('canonical', 6, now())"
        )
    )
    # 显式 event_seq 之后推进全局序列，避免后续默认分配冲突
    conn.execute(text("SELECT setval('ops.ledger_event_seq', 6)"))
    return {
        "scope_id": scope_id,
        "actor_id": actor_id,
        "artifact_id": artifact_id,
        "claim_id": claim_id,
        "cv1_id": cv1_id,
        "cv2_id": cv2_id,
        "artifact_sha256": stored.sha256,
        "artifact_storage_key": stored.storage_key,
        "artifact_content": content,
        "watermark": 6,
    }


def _insert_claim_version(
    conn,
    *,
    claim_version_id: uuid.UUID,
    claim_id: uuid.UUID,
    scope_id: uuid.UUID,
    version_no: int,
    content_text: str,
    based_on: uuid.UUID | None,
    event_seq: int,
) -> None:
    conn.execute(
        text(
            "INSERT INTO core.claim_versions "
            "(claim_version_id, claim_id, scope_id, version_no, content_text, content_json, "
            " valid_range, language, content_hash, change_reason, based_on_version_id, "
            " event_seq, recorded_at) "
            "VALUES (:cvid, :cid, :sid, :vno, :content, '{}'::jsonb, '(,)'::tstzrange, 'zh', "
            " :hash, 'init', :based_on, :eseq, now())"
        ),
        {
            "cvid": claim_version_id,
            "cid": claim_id,
            "sid": scope_id,
            "vno": version_no,
            "content": content_text,
            "hash": HASH,
            "based_on": based_on,
            "eseq": event_seq,
        },
    )


def _insert_deletion(
    conn,
    *,
    scope_id: uuid.UUID,
    actor_id: uuid.UUID,
    target_token: str,
    event_seq: int,
) -> tuple[uuid.UUID, uuid.UUID]:
    """Tombstone + 删除清单（文档 6.10、6.13）：模拟一次已完成的删除。"""
    request_id = uuid.uuid4()
    item_id = uuid.uuid4()
    conn.execute(
        text(
            "INSERT INTO ops.deletion_requests "
            "(deletion_request_id, scope_id, requested_by_actor_id, authorization_json, "
            " selector_json, deletion_policy, status, backup_policy_json, created_at, "
            " approved_at, completed_at, report_json) "
            "VALUES (:rid, :sid, :aid, '{}'::jsonb, '{}'::jsonb, 'erase', 'completed', "
            " '{}'::jsonb, now(), now(), now(), NULL)"
        ),
        {"rid": request_id, "sid": scope_id, "aid": actor_id},
    )
    conn.execute(
        text(
            "INSERT INTO ops.deletion_items "
            "(deletion_item_id, deletion_request_id, target_type, target_token, "
            " storage_location, action, status, error_json, processed_at) "
            "VALUES (:iid, :rid, 'artifact', :token, NULL, 'erase', 'completed', NULL, now())"
        ),
        {"iid": item_id, "rid": request_id, "token": target_token},
    )
    conn.execute(
        text(
            "INSERT INTO core.tombstones "
            "(tombstone_id, scope_id, target_type, target_token, deletion_type, "
            " deleted_at, deletion_request_id, event_seq) "
            "VALUES (:tid, :sid, 'artifact', :token, 'artifact', now(), :rid, :eseq)"
        ),
        {
            "tid": uuid.uuid4(),
            "sid": scope_id,
            "token": target_token,
            "rid": request_id,
            "eseq": event_seq,
        },
    )
    return request_id, item_id


# --------------------------------------------------------------------------- #
# 1. 备份 → 恢复往返：计数与水位一致
# --------------------------------------------------------------------------- #
def test_backup_restore_roundtrip_counts_and_watermark(
    db_engine: Engine,
    data_root: Path,
    restore_root: Path,
    restore_db: tuple[str, str],
    test_dsn: str,
) -> None:
    store = LocalArtifactStore(data_root)
    with db_engine.begin() as conn:
        seeded = _seed_dataset(conn, store)

    result = run_backup(engine=db_engine, data_root=data_root)
    manifest = result.manifest

    # 备份目录结构（17.4：dump + 引用清单 + 内容对象 + 清单 + 校验文件 + 恢复说明）
    assert (result.backup_dir / "dump.sql").is_file()
    assert (result.backup_dir / "artifact_refs.json").is_file()
    assert (result.backup_dir / MANIFEST_FILENAME).is_file()
    assert (result.backup_dir / "SHA256SUMS.json").is_file()
    assert (result.backup_dir / "RESTORE.txt").is_file()
    art_rel = Path(*str(seeded["artifact_storage_key"]).split("/"))
    assert (result.backup_dir / "artifacts" / art_rel).is_file()

    assert manifest.event_watermark == seeded["watermark"]
    assert manifest.schema_version == _alembic_head()
    assert manifest.requires_rebuild is True  # 投影正文未包含（17.4）
    assert any(e["name"] == "vector" for e in manifest.extensions)
    assert len(manifest.artifact_hashes) == 1
    assert manifest.artifact_hashes[0].sha256 == seeded["artifact_sha256"]
    assert manifest.ledger_checkpoint == seeded["watermark"]
    assert manifest.body_sha256 == manifest.compute_body_sha256()
    # 扩展标注（17.4/17.6）：btree_gist 为负载必需；vector 仅投影正文用（已排除）
    ext_by_name = {e["name"]: e for e in manifest.extensions}
    assert ext_by_name["btree_gist"]["required_by_payload"] is True
    assert ext_by_name["vector"]["required_by_payload"] is False
    # JSON 往返 + 自校验
    assert BackupManifest.from_json(manifest.to_json()).event_watermark == seeded["watermark"]

    name, admin_dsn = restore_db
    report = run_restore(
        backup_dir=result.backup_dir,
        target_dsn=_target_dsn(test_dsn, name),
        restore_data_root=restore_root,
        admin_dsn=admin_dsn,
        create_database=True,
        sample_query="量子",
    )
    assert report.success, report.failures
    assert report.max_event_seq == seeded["watermark"]
    assert report.event_watermark == manifest.event_watermark
    assert report.artifact_missing_count == 0
    assert report.artifacts_restored == 1
    assert report.future_leak_detected is False
    assert report.samples["retrieval"]["query"] == "量子"
    assert report.samples["retrieval"]["hits"] >= 1
    assert report.samples["scope"]["count"] == 1
    assert report.samples["replay"]["events"] == seeded["watermark"]
    # 投影在恢复流程中按 17.6 重建：恢复库补齐 projection schema 后从规范事件重建
    assert report.projection["performed"] is True
    assert report.projection["requires_rebuild"] is False

    # 对象计数与源库一致（投影表由重建生成，逐表对账非投影部分）
    src_counts = count_objects(db_engine)
    non_projection = {k: v for k, v in src_counts.items() if not k.startswith("projection.")}
    for key, value in non_projection.items():
        assert report.object_counts.get(key) == value, key


# --------------------------------------------------------------------------- #
# 2. 恢复后 Tombstone 应用：被删内容不复活
# --------------------------------------------------------------------------- #
def test_restored_tombstone_keeps_deleted_content_dead(
    db_engine: Engine,
    data_root: Path,
    restore_root: Path,
    restore_db: tuple[str, str],
    test_dsn: str,
) -> None:
    store = LocalArtifactStore(data_root)
    with db_engine.begin() as conn:
        seeded = _seed_dataset(conn, store)

    # 删除：claim_version/claim/artifact 行清除、内容对象删除、Tombstone + 删除清单登记
    deleted_claim_id = seeded["claim_id"]
    deleted_sha = seeded["artifact_sha256"]
    with db_engine.begin() as conn:
        conn.execute(
            text("DELETE FROM core.claim_versions WHERE claim_id = :cid"),
            {"cid": deleted_claim_id},
        )
        conn.execute(
            text("DELETE FROM core.claims WHERE claim_id = :cid"), {"cid": deleted_claim_id}
        )
        conn.execute(
            text("DELETE FROM core.artifacts WHERE artifact_id = :aid"),
            {"aid": seeded["artifact_id"]},
        )
        store.delete(str(seeded["artifact_storage_key"]))
        _insert_deletion(
            conn,
            scope_id=seeded["scope_id"],  # type: ignore[arg-type]
            actor_id=seeded["actor_id"],  # type: ignore[arg-type]
            target_token=str(deleted_sha),
            event_seq=7,
        )
        _insert_event(
            conn,
            event_seq=7,
            event_type=ARTIFACT_DELETED,
            aggregate_type="artifact",
            aggregate_id=seeded["artifact_id"],  # type: ignore[arg-type]
            scope_id=seeded["scope_id"],  # type: ignore[arg-type]
            actor_id=seeded["actor_id"],  # type: ignore[arg-type]
        )

    result = run_backup(engine=db_engine, data_root=data_root)
    name, admin_dsn = restore_db
    report = run_restore(
        backup_dir=result.backup_dir,
        target_dsn=_target_dsn(test_dsn, name),
        restore_data_root=restore_root,
        admin_dsn=admin_dsn,
        create_database=True,
    )
    assert report.success, report.failures
    assert report.samples["deletion"]["deleted_targets_absent"] is True
    assert report.tombstones_applied >= 1

    target_engine = create_engine(_target_dsn(test_dsn, name))
    try:
        with target_engine.connect() as conn:
            # 被删内容不复活：行不存在、Tombstone 在场
            assert (
                conn.execute(
                    text("SELECT count(*) FROM core.claims WHERE claim_id = :cid"),
                    {"cid": deleted_claim_id},
                ).scalar()
                == 0
            )
            assert (
                conn.execute(
                    text("SELECT count(*) FROM core.claim_versions WHERE claim_id = :cid"),
                    {"cid": deleted_claim_id},
                ).scalar()
                == 0
            )
            assert conn.execute(text("SELECT count(*) FROM core.tombstones")).scalar() == 1
    finally:
        target_engine.dispose()
    # 内容对象未随备份（快照引用清单无该条目），恢复数据根不得出现被删对象
    live_keys = [e.sha256 for e in result.manifest.artifact_hashes]
    assert deleted_sha not in live_keys
    obj_rel = Path("objects") / str(deleted_sha)[:2] / str(deleted_sha)
    assert not (restore_root / "artifacts" / obj_rel).exists()


# --------------------------------------------------------------------------- #
# 3. 备份注入过期对象 → 恢复时 Tombstone 应用清除（故障注入）
# --------------------------------------------------------------------------- #
def test_restore_applies_tombstone_scrub(
    db_engine: Engine,
    data_root: Path,
    restore_root: Path,
    restore_db: tuple[str, str],
    test_dsn: str,
) -> None:
    store = LocalArtifactStore(data_root)
    with db_engine.begin() as conn:
        seeded = _seed_dataset(conn, store)

    deleted_sha = str(seeded["artifact_sha256"])
    content = seeded["artifact_content"]
    with db_engine.begin() as conn:
        conn.execute(
            text("DELETE FROM core.claim_versions WHERE claim_id = :cid"),
            {"cid": seeded["claim_id"]},
        )
        conn.execute(
            text("DELETE FROM core.claims WHERE claim_id = :cid"), {"cid": seeded["claim_id"]}
        )
        conn.execute(
            text("DELETE FROM core.artifacts WHERE artifact_id = :aid"),
            {"aid": seeded["artifact_id"]},
        )
        store.delete(str(seeded["artifact_storage_key"]))
        _insert_deletion(
            conn,
            scope_id=seeded["scope_id"],  # type: ignore[arg-type]
            actor_id=seeded["actor_id"],  # type: ignore[arg-type]
            target_token=deleted_sha,
            event_seq=7,
        )
        _insert_event(
            conn,
            event_seq=7,
            event_type=ARTIFACT_DELETED,
            aggregate_type="artifact",
            aggregate_id=seeded["artifact_id"],  # type: ignore[arg-type]
            scope_id=seeded["scope_id"],  # type: ignore[arg-type]
            actor_id=seeded["actor_id"],  # type: ignore[arg-type]
        )

    result = run_backup(engine=db_engine, data_root=data_root)

    # 故障注入：把「删除竞态残留」的过期内容对象塞进备份（清单同步更新，保持备份自洽）
    manifest = BackupManifest.load(result.backup_dir / MANIFEST_FILENAME)
    rel = f"objects/{deleted_sha[:2]}/{deleted_sha}"
    injected = result.backup_dir.joinpath("artifacts", *rel.split("/"))
    injected.parent.mkdir(parents=True, exist_ok=True)
    platform_fs.write_bytes_atomic(injected, content)
    manifest.artifact_hashes.append(
        ArtifactHashEntry(
            artifact_id=str(uuid.uuid4()),
            scope_id=str(seeded["scope_id"]),
            sha256=deleted_sha,
            storage_key=rel,
            size_bytes=len(content),  # type: ignore[arg-type]
            event_seq=7,
        )
    )
    manifest.files = finalize_backup_files(result.backup_dir)
    manifest.finalize()
    manifest.write(result.backup_dir / MANIFEST_FILENAME)
    write_checksum_file(result.backup_dir, manifest)
    verify_backup_dir(result.backup_dir)  # 注入后的备份仍自洽

    name, admin_dsn = restore_db
    report = run_restore(
        backup_dir=result.backup_dir,
        target_dsn=_target_dsn(test_dsn, name),
        restore_data_root=restore_root,
        admin_dsn=admin_dsn,
        create_database=True,
    )
    assert report.success, report.failures
    # Tombstone 应用：过期对象被清除且计入应用数
    assert report.tombstones_applied >= 1
    scrubbed = restore_root.joinpath(*rel.split("/"))
    assert not scrubbed.exists()


# --------------------------------------------------------------------------- #
# 4. BackupManifest 校验：篡改哈希被检出
# --------------------------------------------------------------------------- #
def test_manifest_detects_tampering(
    db_engine: Engine, data_root: Path, tmp_path: Path
) -> None:
    store = LocalArtifactStore(data_root)
    with db_engine.begin() as conn:
        seeded = _seed_dataset(conn, store)
    result = run_backup(engine=db_engine, data_root=data_root)
    backup_dir = result.backup_dir

    # 4a. 篡改 dump 内容 → 文件摘要不符，立即检出
    dump = backup_dir / "dump.sql"
    dump.write_bytes(dump.read_bytes() + b"\n-- tampered\n")
    with pytest.raises(InvariantViolationError):
        verify_backup_dir(backup_dir)

    # 修复回原内容后进入下一项
    result2 = run_backup(engine=db_engine, data_root=data_root)
    b2 = result2.backup_dir

    # 4b. 篡改清单主体（不更新自校验值）→ 载入即检出
    manifest_path = b2 / MANIFEST_FILENAME
    doc = manifest_path.read_bytes()
    tampered = doc.replace(
        f'"event_watermark": {result2.watermark}'.encode(),
        b'"event_watermark": 999999',
    )
    assert tampered != doc
    manifest_path.write_bytes(tampered)
    with pytest.raises(InvariantViolationError):
        BackupManifest.load(manifest_path)

    # 4c. 篡改内容对象副本 → 摘要复算检出
    result3 = run_backup(engine=db_engine, data_root=data_root)
    b3 = result3.backup_dir
    art_rel = Path(*str(seeded["artifact_storage_key"]).split("/"))
    obj = b3 / "artifacts" / art_rel
    obj.write_bytes(obj.read_bytes() + b"X")
    with pytest.raises(InvariantViolationError):
        verify_backup_dir(b3)
    # 恢复入口同样拒收被篡改的备份
    with pytest.raises(InvariantViolationError):
        run_restore(
            backup_dir=b3,
            target_dsn="postgresql://agent_memory_migrator:agent_memory_dev@127.0.0.1:5432/never",
            restore_data_root=tmp_path / "restore_unused",
            create_database=False,
        )


# --------------------------------------------------------------------------- #
# 5. DEK 销毁状态核对路径
# --------------------------------------------------------------------------- #
def test_dek_destroy_status_verified(
    db_engine: Engine,
    data_root: Path,
    restore_root: Path,
    restore_db: tuple[str, str],
    test_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("AGENT_MEMORY_KEK", "ab" * 32)  # 32 字节 KEK（测试/开发后端）
    scope_a = str(uuid.uuid4())
    scope_b = str(uuid.uuid4())
    provider = EnvKeyProvider(data_root)
    provider.get_or_create_dek(scope_a)
    provider.get_or_create_dek(scope_b)
    proof_id = provider.destroy_dek(scope_b)
    assert proof_id.startswith("dekp-1:")

    store = LocalArtifactStore(data_root)
    with db_engine.begin() as conn:
        _seed_dataset(conn, store)
    result = run_backup(engine=db_engine, data_root=data_root)
    manifest = result.manifest

    # DEK 状态清单（17.4）：哪些已销毁 + 销毁证明
    status = {e.scope_id: e for e in manifest.dek_status}
    assert status[scope_b].status == "destroyed"
    assert status[scope_b].proof_id == proof_id
    assert status[scope_a].status == "active"

    name, admin_dsn = restore_db

    def factory(root: Path) -> EnvKeyProvider:
        return EnvKeyProvider(root)

    report = run_restore(
        backup_dir=result.backup_dir,
        target_dsn=_target_dsn(test_dsn, name),
        restore_data_root=restore_root,
        admin_dsn=admin_dsn,
        create_database=True,
        key_provider_factory=factory,
    )
    assert report.success, report.failures
    assert report.dek_check["checked"] == 2
    assert report.dek_check["mismatches"] == []

    # 不一致路径：deks.json 与清单 DEK 状态不符（销毁状态丢失，但备份文件自洽）
    # → 由 DEK 核对路径检出（17.6「核对 DEK 销毁状态」）
    result_b = run_backup(engine=db_engine, data_root=data_root)
    deks_doc = (result_b.backup_dir / "deks.json").read_bytes()
    tampered = deks_doc.replace(b'"status": "destroyed"', b'"status": "active"')
    assert tampered != deks_doc
    (result_b.backup_dir / "deks.json").write_bytes(tampered)
    manifest_b = BackupManifest.load(result_b.backup_dir / MANIFEST_FILENAME)
    manifest_b.files = finalize_backup_files(result_b.backup_dir)
    manifest_b.finalize()
    manifest_b.write(result_b.backup_dir / MANIFEST_FILENAME)
    write_checksum_file(result_b.backup_dir, manifest_b)
    name_b = new_restore_database_name()
    try:
        report_b = run_restore(
            backup_dir=result_b.backup_dir,
            target_dsn=_target_dsn(test_dsn, name_b),
            restore_data_root=tmp_path / "restore_root_b",
            admin_dsn=admin_dsn,
            create_database=True,
            key_provider_factory=factory,
        )
        assert report_b.success is False
        assert report_b.dek_check["mismatches"]
    finally:
        drop_restore_database(admin_dsn, name_b)


# --------------------------------------------------------------------------- #
# 6. 备份期间正常规范写入不被长时间阻塞（3.5 锁语义）
# --------------------------------------------------------------------------- #
def test_backup_lock_does_not_block_canonical_writes(
    db_engine: Engine, data_root: Path
) -> None:
    store = LocalArtifactStore(data_root)
    with db_engine.begin() as conn:
        seeded = _seed_dataset(conn, store)

    # 6a. 持有备份维护锁（模拟备份进行中）时，正常规范写入照常提交
    with db_engine.begin() as conn:
        handle = MaintenanceLock(conn).try_acquire("backup", owner_id="owner-a", ttl_seconds=60)
    assert handle is not None
    try:
        started = time.monotonic()
        with db_engine.begin() as conn:
            _insert_event(
                conn,
                event_seq=8,
                event_type=CLAIM_VERSION_APPENDED,
                aggregate_type="claim_version",
                aggregate_id=seeded["cv1_id"],  # type: ignore[arg-type]
                scope_id=seeded["scope_id"],  # type: ignore[arg-type]
                actor_id=seeded["actor_id"],  # type: ignore[arg-type]
            )
        assert time.monotonic() - started < WRITE_LATENCY_LIMIT

        # 互斥语义：第二个备份者拿不到锁（文档 3.5 维护互斥）
        with db_engine.begin() as conn:
            assert (
                MaintenanceLock(conn).try_acquire("backup", owner_id="owner-b", ttl_seconds=60)
                is None
            )
    finally:
        with db_engine.begin() as conn:
            assert MaintenanceLock(conn).release(handle)

    # 释放后可再获取
    with db_engine.begin() as conn:
        handle2 = MaintenanceLock(conn).try_acquire("backup", owner_id="owner-c", ttl_seconds=60)
        assert handle2 is not None
        MaintenanceLock(conn).release(handle2)

    # 6b. 完整备份运行期间，并发规范写入不被阻塞且与备份窗口重叠
    stop = threading.Event()
    latencies: list[float] = []
    intervals: list[tuple[float, float]] = []
    errors: list[BaseException] = []

    def writer() -> None:
        while not stop.is_set():
            t0 = time.monotonic()
            try:
                with db_engine.begin() as conn:
                    _insert_event(
                        conn,
                        event_seq=_counter(),
                        event_type=CLAIM_VERSION_APPENDED,
                        aggregate_type="claim_version",
                        aggregate_id=seeded["cv1_id"],  # type: ignore[arg-type]
                        scope_id=seeded["scope_id"],  # type: ignore[arg-type]
                        actor_id=seeded["actor_id"],  # type: ignore[arg-type]
                    )
            except BaseException as exc:
                errors.append(exc)
                return
            t1 = time.monotonic()
            latencies.append(t1 - t0)
            intervals.append((t0, t1))

    thread = threading.Thread(target=writer, daemon=True)
    thread.start()
    time.sleep(0.05)  # 写者先跑起来，确保与备份窗口重叠
    backup_start = time.monotonic()
    run_backup(engine=db_engine, data_root=data_root)
    backup_end = time.monotonic()
    stop.set()
    thread.join(timeout=30)

    assert not errors, errors
    assert latencies, "写者应至少完成一次写入"
    assert max(latencies) < WRITE_LATENCY_LIMIT
    assert any(t0 < backup_end and t1 > backup_start for t0, t1 in intervals), (
        "备份期间应有并发规范写入发生"
    )


class _SeqCounter:
    """线程安全事件序号分配（测试写者并发用；序列已 setval 推进）。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._value = 8

    def __call__(self) -> int:
        with self._lock:
            self._value += 1
            return self._value


_counter = _SeqCounter()
