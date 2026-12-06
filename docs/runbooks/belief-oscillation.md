# Runbook：信念振荡（文档 22.3）

## 症状

- 同一 Claim 在 `supported ↔ contested ↔ refuted` 间高频反转；
- `evolution.runs` 出现大量自动修订或 `promote/demote` 反复；
- 监控「高频状态反转」信号触发。

## 诊断步骤

1. 查看修订时间线：

```sql
SELECT claim_version_id, epistemic_status, verification_status, availability_status,
       reason_code, event_seq, recorded_at
FROM core.belief_revisions
WHERE claim_id = :claim_id ORDER BY event_seq DESC LIMIT 50;
```

2. 检查同源重复：多个 EvidenceLink 是否来自同一 `source_group_id`（同源转载不得放大）；
3. 检查结果归因：`core.attribution_records` 是否重复结算/错误级联；
4. 检查进入/退出 contested 门槛（StabilityPolicy 非对称门槛）与冷却窗口；
5. 检查任务顺序是否导致证据到达剧烈波动。

## 处置

1. 暂停同类自动修订（StabilityPolicy 振荡检测会默认暂停同类自动提案）；
2. 保留 `contested`/`needs_review`，不强行给确定答案（18.5）；
3. 人工确认争议来源（口径/时间/单位差异），必要时新增解释性证据 → 退出 contested；
4. 调整门槛后升版本并留档（属于 Scope 策略，不是通用常量）。

## 验证

- 观察窗内不再出现同族高频翻转；
- 退出 contested 有足够证据解释，而非仅靠冷却期结束。
