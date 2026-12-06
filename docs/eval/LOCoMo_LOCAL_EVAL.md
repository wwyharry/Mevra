# LoCoMo 本地评分卡（AML 同契约 · 抽样快速测试）

> 实现：`deploy/eval/locomo_runner.py`；报告：`tests/evaluation/_reports/locomo_local_v1.json`。

## 1. 数据集与口径

- **数据**：LoCoMo-10（snap-research/locomo），10 段长对话，**1,986 题**：
  single-hop 841 / temporal 321 / multi-hop 282 / open-domain 96 / **adversarial 446**。
- 常见口径：**全量 1,986**；**可答子集 1,540**（去掉对抗题，多数论文/榜单只报 1–4 类）；
  成本敏感时可用分层抽样。**本次为 500 题分层抽样（约 25%）快速测试**，不是冲榜评测。
- 对抗题（cat5）：无金标答案，只有 `adversarial_answer`（误导项）；正确行为是拒绝/说明未提及，
  生成包含误导项即判错。

## 2. 流程（与 AML 契约同构）

Add（会话→Artifact→Segment，应用层规范命令，每段对话独立 Scope）→ 投影（GIN + ONNX
MiniLM 向量）→ Search（词法+向量 RRF → 会话级组装：相关性预算 48K 字符、最多 12 会话、
时间顺序展示）→ Answer/Judge（AML 官方 locomo-refined 提示词与判定解析，异步并发 16）。

## 3. 结果（500 题，DeepSeek-Flash）

| 指标 | 数值 |
| --- | --- |
| **总体准确率（含对抗题）** | **0.552** |
| **可答子集（cat1–4，对应 1,540 口径）** | **0.691** |
| single-hop / temporal / multi-hop / open-domain | 0.854 / 0.605 / 0.366 / 0.500 |
| adversarial（应拒绝） | 0.071 |
| 证据 dia 召回 @top-k | 0.895 |
| 会话召回 @top-k | 0.901 |
| 每题记忆体积 / 检索延迟 | 43.6K 字符 / 29 ms |

**判定鲁棒性**（同一批答案换 deepseek-v4-pro 判定）：总体 0.518、可答 0.657；
结论结构不变（单跳最强、对抗题最弱），判定敏感度约 3–5pp。

## 4. 成本

500 题 ≈ 6–7M 输入 tokens + 少量输出（按 flash 价位约 ¥8–15）；
全量 1,986 题预估约 25–27M tokens（约 ¥30–70）。

## 5. 限制

- 非 AML 官方评测（公开数据 + 本地模型；官方为私有契约 6,000+ 实例），**不可换算官方名次**；
- 抽样 500 题，存在采样方差；对抗题判定偏严（本地通过率 3.6–7.1%）；
- 复用全量摄入数据（10 段对话），可随时以 `--skip-add` 扩大样本或跑全量。

## 6. 改进消融（负结果）

查询分解与实体存在性门控在 200 题消融中净效果为负（门控对抗 +31pp 但可答 −17pp；
分解多跳 −7pp），默认关闭，保留 `--decompose` / `--gate` 实验开关。详见
`docs/eval/EVALUATION_REPORT_2026-11-29.md` §10。

