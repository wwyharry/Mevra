# Runbook：基线冲突增多（文档 22.2）

## 症状

- 演化提交返回 `BASELINE_CONFLICT` 的频率上升；
- `evolution.runs` 中 `run_type=commit` 的失败记录增多；
- 控制台出现重复提案或频繁重评估。

## 诊断步骤

1. 统计冲突来源：

```sql
SELECT status, count(*) FROM evolution.proposals GROUP BY 1 ORDER BY 2 DESC;
SELECT proposal_id, run_type, status, failure_code, failure_detail_json
FROM evolution.runs WHERE failure_code = 'BASELINE_CONFLICT'
ORDER BY completed_at DESC LIMIT 50;
```

2. 判断是否由**无关事件**引起（全库水位前进但相关头未变）→ 应走确定性 rebase；
3. 判断是否相关变化（目标头/依赖闭包、pin、隔离、稳定性策略）→ 必须重估，不得改数字继续提交；
4. 检查影响闭包是否过宽（`evolution.impact_analyses.truncated=true` 会强制 R2+ 人工批准）；
5. 检查自动提案是否重复（`dedupe_key`、冷却窗口、StabilityPolicy）。

## 处置

1. 无关水位前进：允许确定性 rebase（代码内已记录 rebase run），继续提交；
2. 相关变化：重新执行受影响验证/评估，必要时回到反证搜索；
3. 目标被用户固定：除安全 quarantine 外取消自动演化；
4. 无法判断影响：按保守策略重新评估；
5. 重复提案：合并运行、降低调度优先级，不得放宽相关头与评估哈希检查。

## 验证

- 冲突率回到基线；无「修改数字后继续提交」的审计记录；
- 被批准提案的候选哈希与评估/审批哈希一致。
