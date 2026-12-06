# 评测汇总报告（2026-11-29）

> 本文整合 2026-11-29 当日完成的相关评测与结果：AML 同契约本地评分卡（LongMemEval-S、
> LoCoMo）、BM25 变体对比评审、真实 Embedding 冒烟，以及既有内部基准的对照摘要。
> 所有结果均为**本地可复现口径**，不代表 AML 官方榜单名次。

## 0. 摘要

| 评测 | 设置 | 主要结果 |
| --- | --- | --- |
| LongMemEval-S（63 题） | DeepSeek-Flash 作答/判定，完整历史 | 端到端 **0.460**（flash 判定）/ **0.556**（v4-pro 交叉判定）；检索召回 0.886/0.895 |
| LongMemEval-S oracle 上界 | 仅证据会话（完美检索） | **0.556**；同题集对照见 §6 修正说明 |
| LongMemEval-S（63 题） | 本地 Qwen2.5-3B | 0.333 / oracle 0.381（3B 模型上限） |
| LoCoMo（500 题分层抽样） | DeepSeek-Flash 作答/判定，异步并发 16 | 总体 **0.552**；可答子集（cat1–4）**0.691**；dia 召回 0.895 |
| BM25 变体对比 | 同中文基准 GIN vs pg_textsearch | 召回持平、延迟 +8% → 删除路径（ADR-0015） |
| 真实 Embedding 冒烟 | 本地 ONNX（BGE 中文 / MiniLM 英文） | 语义排序通过（相似 0.574 vs 无关 0.245） |

## 1. 评测体系选择

经调研（2026-11），Agent Memory 评测分两层：

- **学术事实标准**：LongMemEval（ICLR 2025，500 题，五项能力）、LoCoMo（ACL 2024，10 段对话/
  1,986 QA）、BEAM（1M–10M 长上下文压力档）；
- **统一评分标准/榜单**：**AML（Agent Memory Leaderboard，记忆之巅排行榜）**——参评系统只实现
  Add/Search，平台统一作答、评分与复核；数据由 LongMemEval-S、LoCoMo-refined、BEAM、
  PersonaMem 等 + 私有盲测集组成。AML 公开仓库提供了各数据集的官方 pipeline
  （提示词与判定解析），本报告复用其口径做本地评测。

> 参考：AML Cycle 2（2026-11-19）文本赛道公开成绩为复合分：开源组 61.22/60.81/60.56，
> 闭源组 69.26/64.32/63.65。该分值与本报告准确率**量纲不同，不能换算名次**。

## 2. 方法与工具链

```text
数据集（LongMemEval-S / LoCoMo-10）
  │ Add：会话 → Artifact → Segment（应用层规范命令 + 解析 handler；每实例独立 Scope）
  ▼
投影：词法 GIN（jieba + simple + ts_rank_cd）+ ONNX 向量（精确扫描）
  │ Search：词法/向量召回 → 段级 RRF → 会话级组装（相关性预算 + 时间顺序展示）
  ▼
AML 官方提示词/判定解析 → Answer → Judge（OpenAI 兼容接口，可异步并发）
  ▼
评分卡：总体/分能力准确率 + 检索级召回 + 延迟/体积
```

- 工具：`deploy/eval/aml_runner.py`（LongMemEval）、`deploy/eval/locomo_runner.py`（LoCoMo，
  支持 `--skip-add` 复用摄入、`--sample` 分层抽样、异步并发）；
- 判定：复用 AML 官方 `render_answer_prompt` / `render_accuracy_prompt` / `parse_judge_label`；
- 对抗题（LoCoMo cat5）：金标为不可回答，生成包含 `adversarial_answer` 直接判错；
- 键安全：模型 API Key 仅保存在本机 `~/.config/agent-memory/`（权限 600），不入库、不入仓库。

## 3. 环境与配置

| 项 | 值 |
| --- | --- |
| 主机 | macOS（18 核 / 48GB），PostgreSQL 19（Homebrew）+ pgvector 0.8.7 |
| 词法 | `lexical:gin:jieba-0.42.1-dictv1:simple:rank=ts_rank_cd` |
| 向量 | ONNX all-MiniLM-L6-v2（英文，384 维）/ bge-small-zh-v1.5（中文，512 维） |
| 作答/判定 | DeepSeek-Flash（V4.1-Flash）；交叉判定：DeepSeek-V4-Pro；本地对照：Qwen2.5-3B-Instruct Q4 |
| 检索预算 | top_k=100；每题记忆 48K 字符；最多 12 会话；会话级组装 |
| 切片 | LongMemEval-S：63 题（每型 8 + abstention 15）；LoCoMo：500 题分层抽样（seed 20261129） |

## 4. 结果

### 4.1 LongMemEval-S（63 题）

| 后端 / 设置 | 总体 | knowledge-update | multi-session | single-assistant | single-user | temporal | preference | abstention |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Qwen2.5-3B 完整历史 | 0.333 | 0.500 | 0.059 | 0.625 | 0.429 | 0.250 | 0.375 | — |
| Qwen2.5-3B oracle | 0.381 | 0.455 | 0.214 | 0.750 | 0.750 | 0.071 | 0.375 | — |
| DeepSeek-Flash 完整历史（flash 判定） | **0.460** | 0.750 | 0.294 | 0.875 | 0.571 | 0.375 | 0.000 | 0.333 |
| DeepSeek-Flash 完整历史（v4-pro 判定） | **0.556** | 0.875 | 0.353 | 0.875 | 0.786 | 0.375 | 0.125 | — |
| DeepSeek-Flash oracle（flash 判定） | **0.556** | 0.636 | 0.429 | 0.875 | 1.000 | 0.500 | 0.000 | 0.067 |

检索：完整历史会话/证据轮召回 **0.886 / 0.895**（oracle 0.992/0.992）；检索延迟约 128ms；
每题记忆约 48K 字符。

### 4.2 LoCoMo（500 题分层抽样，DeepSeek-Flash）

| 指标 | 数值 |
| --- | --- |
| 总体（含对抗题） | **0.552** |
| 可答子集（cat1–4，对应 1,540 口径） | **0.691** |
| single-hop (841*) | 0.854 |
| temporal (321*) | 0.605 |
| multi-hop (282*) | 0.366 |
| open-domain (96*) | 0.500 |
| adversarial (446*) | 0.071 |
| 证据 dia 召回 @top-k | 0.895 |
| 会话召回 @top-k | 0.901 |
| 每题记忆 / 检索延迟 | 43.6K 字符 / 29ms |

（*全量类别规模，抽样按比例分配：多跳 71 / 时序 81 / 开放域 24 / 单跳 212 / 对抗 112。）

判定鲁棒性：同批答案换 DeepSeek-V4-Pro 判定 → 总体 0.518、可答 0.657，结论结构一致
（敏感度 3–5pp）。

### 4.3 BM25 变体对比（2026-11-29，ADR-0015）

本机原生编译 `pg_textsearch`（PostgreSQL 19，无 Docker；应用侧 jieba + simple text config），
在 zh-retrieval-v1（128 文档/47 查询）同口径对比：

| 指标 | GIN（ts_rank_cd） | BM25 |
| --- | --- | --- |
| 关键证据/反证/冲突/过滤后召回 | 1.000 | 1.000 |
| 平均延迟 | 57.6ms | 62.0ms（+7.8%） |

预登记规则（提升 ≥5pp 或同召回且延迟 ≤70%）未满足 → **删除 BM25 代码路径**，
能力矩阵保持 unavailable。详见 `docs/adr/0015-bm25-variant-decision.md`。

### 4.4 真实 Embedding 冒烟（ONNX，ADR-012）

- 本地 `bge-small-zh-v1.5`（512 维，24MB 量化）语义冒烟通过：相似对 0.5737 vs 无关 0.2449；
- 英文 LoCoMo 使用 `all-MiniLM-L6-v2`（384 维）；
- 模型身份由文件 SHA-256 生成（如 `vector:bge-small-zh-v1.5:onnx-sha256-…:512:l2-v1`）。

### 4.5 既有内部基准（对照，非当日新增）

- **检索基准 zh-retrieval-v1**（128 文档 / 47 查询）：关键证据、反证、冲突、过滤后召回均 1.000；
- **长时程消融**（48 任务 × 3 顺序置换 × 5 基线组）：完整方案显著优于简单基线；
- **INV-001—INV-023 验收套件**：23 条通过（INV-022 三平台项为部分，CI 未执行）；
- **M2 早期价值对比**（40 任务三臂）：append-only 与最小演化闭环的差异已留档。

## 5. 成本与耗时

| 评测 | 规模 | 输入 tokens（估） | 成本（估） | 耗时 |
| --- | --- | --- | --- | --- |
| LongMemEval-S 63 题 | 63×2 调用 | ~1M | 极低 | ~40 分钟（3B 本地）/ 数分钟（API） |
| LoCoMo 500 题抽样 | 500×2 调用 | ~6–7M | ≈¥8–15 | ~4 分钟（并发 16） |
| LoCoMo 全量 1,986 | 1,986×2 调用 | ~25–27M | ≈¥30–70 | 约 15–20 分钟（并发 16） |

（价格以实际账单为准；全量数据摄入已保留，可用 `--skip-add` 复用。）

## 6. 判读与局限

1. **非官方排名**：数据为公开切片/抽样、本地作答与判定模型；AML 官方为 6,000+ 实例 +
   私有盲测 + 平台模型，分值为复合分，**不可换算名次**；
2. **判定敏感度**：LongMemEval 上 flash/v4-pro 判定差约 9.5pp，LoCoMo 差约 3–5pp，
   与文献一致；偏好类（rubric）问题本地判定偏严（LoCoMo 无此题型，LongMemEval preference 0–1/8）；
3. **能力结构**：单跳/抽取强（0.85–0.88）、知识更新与时序中上、**多跳最弱（0.37）**、
   对抗/拒答最弱（0.07）——与 LongMemEval/LoCoMo 文献结论一致；
4. **采样方差**：LoCoMo 为 25% 分层抽样；LongMemEval 为 63 题切片；
5. **答案/判定模型是主要上限**：见下方修正后的同题集对照。

## 7. 复现

```bash
# 数据准备（一次性）
#   LongMemEval-S: data/eval/longmemeval/longmemeval_s_cleaned.json
#   LoCoMo:        data/eval/locomo/locomo10.json
#   AML pipelines: data/eval/aml/{api_config.py,data/{longmemeval-s,locomo-refined}/pipeline.py}
# 模型（一次性）
#   python deploy/models/download_embedding.py           # 中文 BGE ONNX
#   models/all-MiniLM-L6-v2（英文，Xenova/all-MiniLM-L6-v2）

# LongMemEval（API 后端示例；key 从本机受保护文件读取）
set -a; . ~/.config/agent-memory/deepseek.env; set +a
python deploy/eval/aml_runner.py run \
  --per-type 8 --abstention-limit 15 --with-vector --skip-add \
  --stub-url https://api.deepseek.com/v1 \
  --answer-model deepseek-flash --judge-model deepseek-flash \
  --api-key "$DEEPSEEK_API_KEY" --workdir data/eval/runs/lme-s-deepseek-flash

# LoCoMo（500 题分层抽样）
python deploy/eval/locomo_runner.py run --sample 500 --skip-add --with-vector \
  --base-url https://api.deepseek.com/v1 \
  --answer-model deepseek-flash --judge-model deepseek-flash \
  --api-key "$DEEPSEEK_API_KEY" --concurrency 16 \
  --workdir data/eval/runs/locomo-sample500
```

## 8. 数字修正（2026-11-29 复核）

此前报告将 oracle 与完整历史的**不同题集**直接对比（63 题中仅 46 题相同、题型分布不同），
该比较不成立。以 46 题交集重算（DeepSeek-Flash 判定）：

| 设置 | 准确率 |
| --- | --- |
| 完整历史 | 0.522（24/46） |
| Oracle 上界 | 0.609（28/46） |
| 记忆/检索层损失 | **8.7pp**（此前报告的 4.8pp / 10pp 已作废） |

同题集上：oracle 对而完整历史错 = 7 题（真实记忆/检索损失），反向 3 题（模型噪声）。
多会话检索召回 0.833（低于单会话的 0.886）→ 跨会话检索本身存在缺口。

## 9. 后续建议

1. 如需**可宣称的名次**：部署 Add/Search 接口并按赛期提交 AML Smoke/Full（官方唯一可比口径）；
2. 提升作答侧：换更强模型（v4-pro 或 GPT-4o 级）复跑；对 multi-hop 增加跨会话聚合/计数提示；
3. 扩大样本：LoCoMo `--sample 1000/1540` 或全量（成本见 §5）；
4. 保留评测证据：报告均在 `tests/evaluation/_reports/`，每次运行记录配置与逐题结果。

## 10. 改进消融（2026-11-29 晚，负结果）

针对核验出的两个短板（多跳检索、拒答），实现了两项通用改进并做 200 题分层抽样消融
（同种子、同数据、DeepSeek-Flash，答案+判定）：

| 配置（200 题） | 总体 | 可答 cat1–4 | multi-hop | temporal | open-domain | single-hop | adversarial |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 基线（无分解/无门控） | **0.530** | **0.658** | 0.429 | 0.563 | 0.800 | 0.753 | 0.089 |
| 仅门控（词法实体匹配） | 0.470 | 0.490 | 0.286 | 0.469 | 0.300 | 0.588 | **0.400** |
| 仅查询分解 | 0.520 | 0.645 | 0.357 | 0.563 | 0.800 | 0.753 | 0.089 |
| 两者 | 0.465 | 0.503 | 0.214 | 0.438 | 0.400 | 0.635 | 0.333 |
| 基线 + v4-pro 作答（flash 判定） | 0.520 | 0.626 | 0.357 | 0.531 | 0.600 | 0.753 | 0.156 |

补充：更严格的离线门控 v2（实体型问题 + 对象词缺失）仍净损失——触发 42/200，
总体 0.510、可答 0.555、对抗 0.356（对抗 +27pp，但可答 −10pp）。

**结论（诚实记录）**：

1. **词法实体门控不可行**：对抗题显著改善（+31pp），但可答问题被过度拒答
   （同义/改写导致“实体缺失”误判，开放域 0.80→0.30），净效果为负；
2. **查询分解不可行**：子查询引入噪声，多跳反而 −7pp，dia 召回略降；
3. 两项改进默认关闭，保留 `--decompose` / `--gate` 实验开关与离线模拟脚本结果；
4. 语义阈值门控也已验证不可行：dev 集选阈值退化为「几乎不门控」（0.10），
   held-out 集无稳健提升（最好仅 +1.1pp，属噪声）；abstain 答案整体仅 22.5% 会被判对，
   相似但不匹配的对抗内容无法靠相似度区分；
5. **换更强作答模型（v4-pro）也未提升**（200 题：0.520/0.626，略低于 flash 基线
   0.530/0.658）——在固定 AML 提示词与 flash 判定下，模型升级不是有效杠杆；
6. **结论**：当前基线配置在该管线与样本上接近局部最优；±2–4pp 差异在 200 题样本
   噪声范围内（二项标准误约 3.5pp）。后续应转向**架构级改进**：完整检索服务
   （图/冲突扩展、跨会话聚合）、结构化抽取（Observation/Claim 记忆），而不是
   词法启发式或单纯换模型。

## 11. 安全提醒

本轮调试中出现过一次 API Key 进入本地日志与工具输出（已删除日志）；建议尽快在
DeepSeek 控制台**轮换该 Key**，并使用 `--api-key-env`（从环境变量读取）运行评测。

> 改进方案见 `docs/eval/IMPROVEMENT_SOLUTION.md`（结构化记忆表示 → 多阶段检索规划 →
> 校准充分性判定 → 复评与 AML 提交）。
