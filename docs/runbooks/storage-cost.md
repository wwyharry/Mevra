# Runbook：存储或成本超预算（文档 22.6）

## 症状

- 数据根/备份目录增长超预算；影子库与 staging 堆积；
- 模型/评估成本超 Scope 预算；低价值离线任务挤占资源。

## 处置优先级

1. 执行 `retention_sweep`（按策略分批，短事务，可恢复）：

```sql
SELECT policy_id, target_type, retention_days FROM ops.retention_policies;
SELECT * FROM ops.retention_runs ORDER BY started_at DESC LIMIT 10;
```

   审计豁免：被 `audit_complete=true` 的 JudgmentSnapshot 引用的 ContextPackage 保留
   （经 package_item_refs 与 JudgmentBasis 精确判定）。

2. 暂停低价值影子实验、重复提案与非关键摘要（`evolution` 预算上限、影子并发）；
3. 清理到期 staging / 导出 / 影子（`shadow_destroy`、`artifact-orphan-sweep`）；
4. 保留规范写入、安全隔离、删除与关键投影——**不得通过删除规范历史或减少反证搜索
   来隐藏成本问题**（22.6）。

## 诊断 SQL

```sql
SELECT job_type, count(*) FROM ops.jobs WHERE status IN ('queued','retry_wait')
GROUP BY 1 ORDER BY 2 DESC;
SELECT proposal_id, status, created_at FROM evolution.proposals
WHERE status IN ('proposed','validating','evaluation_pending') ORDER BY created_at;
```

## 验证

- 预算回到阈值内；retention_runs 记录范围/数量/豁免/失败项；
- 关键能力（规范写入、删除、检索）未降级；能力矩阵如实更新。
