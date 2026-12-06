# Runbook：投影落后（文档 22.1）

## 症状

- `/admin/consistency` 显示某投影 `last_event_seq` 长期落后 `ledger_checkpoints.last_committed_event_seq`；
- `read_your_writes` 请求超时报 `PROJECTION_NOT_READY`；
- `/health/worker` 出现重复失败的 `projection_catch_up` / `embedding_prepare` 任务。

## 诊断步骤

1. 查看水位与失败任务（运行角色可读）：

```sql
SELECT checkpoint_name, last_committed_event_seq
FROM ops.ledger_checkpoints WHERE checkpoint_name = 'canonical';

SELECT projection_name, projection_version, last_event_seq, status, validation_json
FROM ops.projection_checkpoints ORDER BY projection_name, started_at DESC;

SELECT job_type, status, count(*), max(last_error_code)
FROM ops.jobs GROUP BY 1, 2 ORDER BY 3 DESC;
```

2. 确认 Worker 是否在跑：`GET /health/worker`（`expired_leases`、`dead_jobs`）。
3. 若缺口集中在 `embeddings`：检查 Embedding 网关能力（`/admin/capability-matrix`），
   密钥缺失时按 0.4 应显式降级而不是卡住其他投影。
4. 若某投影持续失败：查看 `ops.job_attempts.error_detail_json` 与投影
   `validation_json`（索引存在性、抽样哈希）。

## 处置

1. **可恢复失败**（模型超时、临时连接中断）：任务按指数退避自动重试；可手动 requeue
   毒任务（保留旧失败历史，不覆盖 Attempt）。
2. **索引未建成**（INV-019）：投影应停留 `building`、不切流。重跑
   `INDEX_MAINTENANCE` 任务（`CREATE INDEX CONCURRENTLY`），完成后查 `pg_indexes` 确认存在。
3. **版本损坏或算法身份漂移**：禁止手工推进 Checkpoint。执行蓝绿重建
   （`agent_memory.projection.rebuild.rebuild_projections` 或恢复流程内的重建），
   校验通过后维护事务切流，旧版本保留观察窗。
4. **暂停高影响演化提交**：投影落后期间暂停依赖该投影的演化与高价值任务读取。

## 验证

- 投影追平到同一水位；`/admin/consistency` 无落后项；
- 抽样检索包含反证/冲突（不能只看 top-k 相似）；
- `read_your_writes` 等待恢复 ≤ 2s（附录 B 默认）。
