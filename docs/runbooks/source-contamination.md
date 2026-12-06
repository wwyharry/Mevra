# Runbook：来源污染（文档 22.4）

## 症状

- 收到安全/污染信号（注入、伪造授权、不可复现来源）；
- 隔离来源后仍出现派生内容；
- 检索包中带出可疑出处或摘要「洗白」迹象。

## 处置顺序（先止损，后审计）

1. **立即 quarantine**：

```bash
# 经 API
curl -X POST http://127.0.0.1:8760/memory/sources/quarantine -d '{
  "scope_id": "...", "actor_id": "...", "idempotency_key": "...",
  "source_id": "...", "reason": "不可复现/注入信号"
}'
```

2. 停止相关 Procedure 与候选读取（`promotion_level` demote/quarantine）；
3. 计算有限影响闭包（`source_quarantine_propagate` 任务）：直接 Segment、Observation、
   ClaimVersion、EvidenceLink、Pattern、Procedure、Summary，按来源组识别同源派生；
4. 对仍有独立支持的 Claim 重新汇总证据；唯一依据被隔离者追加 `needs_review`/`quarantined`；
5. 重建受影响投影并清理缓存；
6. 历史 `JudgmentSnapshot` 保持原样，追加审计提示；
7. 输出未处理、截断和失败项；必要时保持自动化暂停。

## 禁止

- 删除历史 JudgmentSnapshot；
- 用摘要覆盖原始分析痕迹；
- 简单把来源标签改回后让旧派生物自动恢复（恢复同样需要事件与重估）。

## 验证

- 隔离来源的 Segment 不进入普通召回（含向量通道）；
- 同源组派生内容不再作为独立支持；
- 幸存声明仍有出处且状态可解释。
