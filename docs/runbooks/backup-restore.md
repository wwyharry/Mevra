# Runbook：备份与恢复演练（文档 17.5/17.6）

## 备份（一致性九步）

```python
from agent_memory.infrastructure.backup.backup import run_backup
result = run_backup(engine=engine, data_root=data_root)   # 或 JobType.BACKUP
print(result.backup_dir, result.manifest.event_watermark)
```

产物目录：`dump.sql`（REPEATABLE READ 快照 + pg_export_snapshot）、`artifact_refs.json`、
`artifacts/objects/ab/<sha256>`（逐一校验）、`deks.json` + `secrets/deks/*.wrapped`、
`manifest.json`（SHA-256 自校验）、`SHA256SUMS.json`、`RESTORE.txt`。

要求：备份目标优先另一物理介质；仅复制到同目录不算有效灾难备份（17.1）。

## 恢复演练（隔离环境，17.6）

```python
from agent_memory.infrastructure.backup.restore import run_restore
report = run_restore(
    backup_dir=backup_dir, target_dsn=restore_dsn,
    restore_data_root=restore_data_root, admin_dsn=admin_dsn, create_database=True,
)
assert report.success, report.failures
```

步骤与检查：恢复数据库 → 恢复 Artifact 并校验哈希 → 校验事件水位与版本链 →
应用最新 Tombstone 与删除清单、核对 DEK 销毁状态 → 补齐 projection schema 并从规范
事件重建投影 → 运行 Scope/回放/删除/检索样例 → 生成报告。

恢复失败判定：任何原始材料缺失、未来信息泄漏（超过备份水位的 event_seq/created_event_seq）、
Tombstone 未应用导致内容复活。

## 常见问题

| 现象 | 处置 |
| --- | --- |
| `引用的 Artifact 对象不在磁盘上` | 检查备份复制的哈希校验；删除占位行（storage_key='deleted'）已被跳过 |
| 恢复后能力缺失 | 投影按需重建；扩展缺位按 `extension_warnings` 提示处理 |
| DEK 状态不一致 | 恢复实例禁止读取，重新核对 deks.json 后再开放 |
| 恢复库无 pgvector | 迁移账号需 SUPERUSER 安装扩展；否则 embeddings 降级并标记 |

## 保留与销毁

备份按 `retention_policies` 到期销毁；删除证明 = DEK 销毁记录 + 在线清理报告 +
备份保留到期清单。对外口径如实分列「在线零残留」与「备份逻辑不可读」。
