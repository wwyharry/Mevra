# AML 对齐本地评分卡（LongMemEval-S）

> 方法论与复现说明。对应实现：`deploy/eval/aml_runner.py`、
> `deploy/eval/local_llm_stub.py`；评测证据：`tests/evaluation/_reports/aml_longmemeval_s_local_v1.json`。

## 1. 为什么是 AML

Agent Memory Leaderboard（AML，记忆之巅排行榜）是当前最接近「一套统一评分标准」的
Agent 记忆评测体系（CSIG 主办，2026 两届赛事）：参评系统只实现 **Add（写入）/
Search（检索）**，平台统一作答、评分、复核与发榜；数据由 LongMemEval-S、
LoCoMo-refined、BEAM、PersonaMem-v2 等公开基准 + 私有盲测集组成。

本评分卡在该契约下做**本地对齐评测**：不复刻官方私有数据，只用公开数据与
AML 官方公开 pipeline 的提示词/判定口径，产出可复现报告。

## 2. 评测流程

```text
LongMemEval-S 实例（多会话历史 + 问题 + 金标）
  │  Add：逐会话捕获为 Artifact → ARTIFACT_PARSE → Segment（应用层规范命令）
  ▼
投影：词法 GIN（jieba+simple+ts_rank_cd；可选 ONNX 向量 bge/MiniLM）
  │  Search：词法 + 向量通道召回 → 段级 RRF → **会话级组装**
  ▼
AML pipeline 输入（speaker_1_memories）→ Answer → Judge（LLM 接口）
  ▼
评分卡：总分 + 分能力准确率 + 检索级指标（会话/证据轮召回）+ 延迟/体积
```

关键实现点：

- **Add 走真实应用层**：`MemoryCommandService.capture_artifact` + `ARTIFACT_PARSE`
  handler + 投影批处理（不是直接灌投影表），每实例独立 Scope（5.3 隔离）；
- **Search 会话级组装**：段级 RRF 按 `(session_id, turn_index)` 聚合，取 top 会话后
  按**时间顺序**纳入全部轮次（受轮数/字符预算约束，默认 60K 字符/题，可配置），
  与常见记忆系统「会话块/摘要」输出口径一致；时间顺序保留「以最新记忆为准」
  所需的线索（AML 答案提示词要求冲突时偏好最新记忆）；
- **AML 官方口径复用**：直接加载其公开 `data/longmemeval-s/pipeline.py` 的
  `render_answer_prompt` / `render_accuracy_prompt` / `parse_judge_label` /
  `gold_answer`（提示词与判定规则一致）。其 CLI 在 Python 3.14 因
  `async with 文件句柄` 不兼容无法直接执行，运行器以同步方式编排同一模块的纯函数，
  口径不变。

## 3. 作答 / 判定后端

两种后端，同一流程：

1. **本机真实小模型（推荐）**：`llama.cpp` + Qwen2.5-3B-Instruct（Q4_K_M GGUF），
   `llama-server` 提供 OpenAI 兼容接口（127.0.0.1:8799）。端到端分数具备参考意义，
   但受 3B 规模限制（多跳/计数/拒答能力弱）。
2. **确定性模型桩**：`deploy/eval/local_llm_stub.py`，用于无模型环境下的管线验证
   与检索诊断（分数不代表记忆系统能力）。

两种后端可通过 `--stub-url` 与模型名切换；官方 AML 使用平台侧真实 LLM 作答与复核。

### 3.1 模型桩（answer / judge）说明

`deploy/eval/local_llm_stub.py` 提供 OpenAI 兼容接口：

- **answer**：按问题与记忆的词汇重合度挑选证据句；对常见问法做结构化抽取
  （学历/日期/名称/数字），知识更新类问题优先最新会话；无证据时弃答；
- **judge**：按 AML 判定提示词的「包含 + 不矛盾」规则做确定性判定；拒答题金标
  （"You did not mention…"）接受明确弃答表述。

**这是启发式桩，不是语言模型**：其分数用于**管线验证与检索质量诊断**，
不代表官方 AML 榜单成绩。接入真实 OpenAI 兼容接口时设置
`ANSWER_API_BASE / ANSWER_API_KEY / ANSWER_MODEL / JUDGE_*` 即可同流程复跑。

## 4. 复现

```bash
# 1) 下载数据（镜像可达）
mkdir -p data/eval/longmemeval
curl -L -o data/eval/longmemeval/longmemeval_s_cleaned.json \
  https://hf-mirror.com/datasets/xiaowu0162/longmemeval-cleaned/resolve/main/longmemeval_s_cleaned.json

# 2) 下载 AML 公开 pipeline（api_config.py + longmemeval-s/pipeline.py）
#    目录：data/eval/aml/{api_config.py,data/longmemeval-s/pipeline.py}

# 3)（可选）英文向量模型
python - <<'PY'
# Xenova/all-MiniLM-L6-v2 → models/all-MiniLM-L6-v2/{config.json,tokenizer.json,onnx/model_quantized.onnx}
PY

# 4) 本地模型桩
python deploy/eval/local_llm_stub.py &

# 5) 评分卡（中切片；--per-type 可调）
python deploy/eval/aml_runner.py run \
  --per-type 3 --abstention-limit 6 --top-k 100 \
  --with-vector --embedding-dir models/all-MiniLM-L6-v2 \
  --workdir data/eval/runs/lme-s-v1
```

## 5. 结果

### 5.1 最新一轮：DeepSeek-Flash（V4.1-Flash）后端，63 题

作答与判定均用 `deepseek-flash`（OpenAI 兼容接口）；判定鲁棒性另用 `deepseek-v4-pro`
交叉复核。完整数据：`tests/evaluation/_reports/aml_longmemeval_s_deepseek_flash_v2.json`。

| 设置 | 端到端准确率 | 分能力（要点） | 检索召回 |
| --- | --- | --- | --- |
| 完整历史（我们的记忆系统） | **0.460**（flash 判定） / **0.556**（v4-pro 判定） | knowledge-update 0.75/0.88；single-session-assistant 0.875；single-session-user 0.571/0.786；temporal 0.375；multi-session 0.294/0.353；abstention 0.333；**preference 0/8（本地判定过严，见注）** | 会话 0.886 / 证据轮 0.895 |
| Oracle（仅证据会话，完美检索） | **0.556**（flash 判定） | single-session-user 1.0；assistant 0.875；knowledge-update 0.636；temporal 0.5；multi-session 0.429 | 0.992 / 0.992 |

**判定鲁棒性**：同一批答案换 `deepseek-v4-pro` 判定，总分 0.460 → 0.556（+9.5pp），
与文献报告的 judge sensitivity 一致。偏好类（rubric）问题的金标是长偏好描述，
本地判定要求逐项包含，通过率 0–1/8，属于判定口径偏严，可能低估真实能力。

### 5.2 历史运行（本地 Qwen2.5-3B / 启发式桩）

环境：本机 macOS（18 核），PostgreSQL 19；作答/判定 = llama.cpp + Qwen2.5-3B-Instruct
Q4_K_M（本地 OpenAI 兼容接口）；检索 = GIN（jieba+simple+ts_rank_cd）+ ONNX
all-MiniLM-L6-v2 向量（精确扫描）+ 会话级组装（48K 字符预算）。
完整数据（逐题结果、配置、可复现信息）：`tests/evaluation/_reports/aml_longmemeval_s_local_v1.json`。

| 指标 | 数值 |
| --- | --- |
| 题目数（per-type 8 + abstention 15） | 63 |
| **端到端准确率（总体）** | **0.3333** |
| single-session-user / assistant | 0.4286 / 0.6250 |
| single-session-preference | 0.3750 |
| temporal-reasoning | 0.2500 |
| knowledge-update | 0.5000 |
| multi-session | 0.0588 |
| abstention | 0.0000 |
| **会话召回 @top-k** | **0.8862** |
| **证据轮召回 @top-k** | **0.8951** |
| 每题记忆体积（字符）/ 检索延迟 | 47,916 / 128 ms |

对照运行（同管线，仅后端/预算不同）：

| 运行 | 后端 | 准确率 | 说明 |
| --- | --- | --- | --- |
| 24 题（60K 字符） | 确定性启发式桩 | 0.083 | 仅管线验证 |
| 24 题（24K 字符） | Qwen2.5-3B | 0.250 | 预算截断缺陷修复前 |
| 63 题（48K 字符） | Qwen2.5-3B | **0.333** | 本报告（预算按相关性分配） |

**上界对照修正**：oracle 与完整历史的题集不同（63 题中仅 46 题相同），不能直接相减。
同题集（46 题，DeepSeek-Flash 判定）重算：完整历史 0.522、oracle 0.609，记忆/检索层损失
**8.7pp**。此前写的 4.8pp 已作废。

解读：
- **检索层是强项**：会话/证据轮召回 ~89%（48K 字符预算内），远高于端到端准确率；
- **端到端受本地 3B 模型限制**：multi-session（聚合/计数）与 abstention（拒答）
  是公认最难能力（LongMemEval 论文同样报告拒答最弱）；temporal/knowledge-update
  在 3B 模型下明显低于前沿 LLM；
- 预算截断缺陷（按时间顺序截断先吃掉证据会话）已修复：按相关性分配预算、
  展示时保留时间顺序，召回从 0.49 → 0.89。

## 6. 与官方榜单的关系与限制

- 本地评分卡与 AML 官方榜单**不可直接比较**（数据切片/回答模型/判定模型不同）；
- 未包含 AML 私有盲测集（防过拟合），也未提交正式 Smoke/Full；
- 若要正式参评：部署 Add/Search API → 按赛期规则提交 Smoke → Full 评测；
  本适配层即为该工作的基础；
- 后续扩展：LoCoMo-refined、BEAM 切片；真实模型接口下的端到端分数；
  治理评测面板（AOEP）作为补充。
