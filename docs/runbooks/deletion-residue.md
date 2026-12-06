# Runbook：删除残留（文档 22.5）

## 症状

- 删除请求 `status` 长期未 completed；
- 残留扫描报告非零（引用表驱动核对或抽样扫描）；
- Windows 下删除因文件句柄占用反复失败；
- 旧备份恢复后已删内容复活。

## 诊断步骤

1. 查看请求与条目：

```sql
SELECT deletion_request_id, scope_id, status, created_at, approved_at, completed_at
FROM ops.deletion_requests WHERE status <> 'completed';

SELECT deletion_item_id, target_type, action, status, error_json
FROM ops.deletion_items WHERE deletion_request_id = :rid AND status <> 'done';
```

2. 查看报告与冻结水位：`deletion_requests.report_json`（每类存储状态、失败项、
   备份限制与 DEK 销毁证明）；
3. 核对 `core.tombstones` 与 `ContentDeleted` 事件是否写入。

## 处置

1. 保持请求为未完成状态，**不得标记完成**；
2. 停止相关投影重建与影子实验；
3. 按 DeletionItem 与 `projection.package_item_refs` 定位残留类型，逐类清理：
   全文/向量/图/摘要/上下文包/检索缓存/staging/影子副本；
4. 句柄占用（Windows）：释放占用后重试同一 DeletionItem（幂等续跑）；
5. 旧备份恢复导致复活：立即下线恢复实例，重新应用 Tombstone 与 DEK 状态，
   再允许读取；
6. 扫描器 `deletion_resume` / `verify_residues` 会周期续跑失败请求（max_attempts
   耗尽后仍可被扫描捞起）。

## 验证（双通道）

- 通道 A：引用表驱动完整性核对（package_item_refs、EvidenceLink、TransformationLineage、
  GraphEdge、JudgmentBasis）；
- 通道 B：抽样文件/全文/向量/缓存扫描；
- 投影重建后内容不复活；
- 报告如实分列「在线零残留」与「备份逻辑不可读」（未加密时不得声称不可读）。
