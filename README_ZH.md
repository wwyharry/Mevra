<div align="center">

# Mevra

**Memory + Vera · 面向长周期 AI Agent 的可验证、可回放、受治理认识论记忆引擎**

[![License](https://img.shields.io/badge/License-AGPL--3.0-blue.svg)](LICENSE)
[![Python](https://img.shields.io/badge/Python-3.13%2B-3776AB.svg?logo=python&logoColor=white)](pyproject.toml)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%2B%20%2F%20pgvector-336791.svg?logo=postgresql&logoColor=white)](deploy/compose.yaml)
[![Governed Benchmark](https://img.shields.io/badge/Governed%20Benchmark%20v1-100%25%20(100%2F100)-10B981.svg)](docs/eval/GOVERNED_BENCHMARK.md)
[![LoCoMo 证据召回率](https://img.shields.io/badge/LoCoMo%20dia__recall-94.9%25%20%40%20250ms-6366F1.svg)](docs/eval/EVALUATION_REPORT_2026-12-05.md)
[![Tests](https://img.shields.io/badge/PostgreSQL%20测试-1%2C075%20全部通过-16A34A.svg)](docs/ACCEPTANCE.md)

[English](README.md) · [简体中文](README_ZH.md) · [技术白皮书 (EN)](docs/paper/MEVRA_WHITEPAPER.md) · [架构概览 (EN)](docs/design/ARCHITECTURE_EN.md) · [完整评测报告](docs/eval/EVALUATION_REPORT_2026-12-05.md) · [安全边界](SECURITY.md)

</div>

---

## 为什么需要 Mevra？

绝大多数 Agent 记忆方案将长期记忆简化为「扁平向量库」或「只增不改的聊天日志」。在跨越数周、多工具协同的长周期自治运行中，纯语义相似度方案会在五个关键环节系统性失效：

| 朴素记忆方案的典型失效 | Mevra 的工程解法 |
| --- | --- |
| **记忆投毒（OWASP ASI06）**——不可信网页、邮件或工具输出被静默写入，污染事实或劫持可执行流程 | **六级信任区**（`user_confirmed` → `quarantined`）+ **流程晋级门禁（`INV-013`）**，阻断外部文本与模型自评单独晋级可执行 `Procedure` |
| **回音室自我强化**——Agent 在后续会话反复引用自己早先的幻觉，将重复次数误判为高置信度 | **确定性信念状态机（`belief-rules-v2`）**按独立来源组 `source_group_id` 去重，模型自评仅入 `contextual` 集合，永不虚增独立性（`INV-002`） |
| **静默覆写与冲突不可见**——冲突信息要么覆盖历史破坏审计，要么全量堆进上下文让大模型瞎猜 | **三维正交状态**（`epistemic × verification × availability`）显式暴露 `contested` 冲突与 `unknowns`，严禁用检索相似度或模型语气伪造置信度 |
| **无法回放与安全回滚**——出事故后无法复原当时到底知道什么，直接删库又会误伤后续合法证据 | **零未来泄漏 `knowledge-as-of` 影子回放（`S1/S2/S3`，`INV-004`）** + **追加式补偿逆转协议（`INV-012`）** |
| **删除后僵尸残留**——删了主表记录，向量库、全文索引、缓存摘要里仍残留敏感明文 | **跨通道墓碑传播** + **Scope 级信封加密销毁（Crypto-Shredding）** + **双通道在线零残留核验（`INV-010/020`）** |

---

## 系统架构一览

Mevra 采用严格的六边形架构，以 **PostgreSQL 16+ / `pgvector`** 为唯一事实源。规范账本（`core.*`）由单写者 Advisory Lock 严格定序；所有检索索引（`projection.*`）均可无损清空并确定性重建，且绝不改变规范状态哈希（`INV-008` / `INV-011`）。

```mermaid
flowchart LR
    subgraph Interfaces["本地优先接入层（回环版）"]
        PY["Python SDK<br/>MevraClient"]
        MCP["本地 stdio MCP<br/>mevra mcp"]
        API["FastAPI REST + 控制台<br/>127.0.0.1:8760"]
        CLI["命令行<br/>mevra"]
    end

    subgraph Core["六边形核心层"]
        APP["应用服务层<br/>命令 · 查询 · 工作单元"]
        DOM["纯领域层（零外部依赖）<br/>确定性信念引擎 · 稳定性 · 风险分级"]
        LED["单写者事件账本<br/>PG Advisory Lock + knowledge_seq"]
    end

    subgraph Control["投影、演化与删除控制面"]
        PROJ["可重建投影<br/>词法 GIN · pgvector ONNX · 图谱"]
        RET["混合召回与本地精排<br/>RRF · 实体扩展 · ONNX Cross-Encoder"]
        EVOL["受控演化控制面<br/>提案 · 影子 S1/S2/S3 · 补偿逆转"]
        DEL["可验证删除引擎<br/>墓碑传播 · 信封加密销毁"]
    end

    PG[("PostgreSQL 16+ / pgvector<br/>core · projection · evolution · ops · evaluation")]
    FS[("内容寻址本地对象存储<br/>Scope 级信封 DEK 加密")]

    PY --> API
    MCP --> PY
    API --> APP
    CLI --> APP
    APP --> DOM
    APP --> LED
    LED --> PG
    APP --> FS
    PROJ --> PG
    RET --> PG
    EVOL --> PG
    DEL --> PG
    DEL --> FS
```

> **阅读完整英文论文式白皮书**：[Mevra Technical Whitepaper](docs/paper/MEVRA_WHITEPAPER.md)（包含确定性信念状态机形式化定义、影子隔离证明、Claim-as-Retrieval-Index 消融实验及全部 23 条不变量目录）。

---

## 诚实评测成绩单

Mevra 坚持**100% 真实、可复现、零测试泄漏**：所有分数均在真实本地 PostgreSQL + 真实本地 ONNX 模型下实测获得，完整披露 Token 成本、95% 置信区间与负向实验结果，绝不修改第三方评测官方 Prompt。

### 1. Governed Memory Benchmark v1（100 个确定性治理场景 · 零 LLM 裁判 · 真实 PG + ONNX）

使用完全相同的本地 ONNX 向量模型（`bge-small-zh-v1.5`，全套运行耗时 `5.96s`），纯客观数据库与协议不变量断言，对比朴素方案与 Mevra。详见 [`docs/eval/GOVERNED_BENCHMARK.md`](docs/eval/GOVERNED_BENCHMARK.md)。

| 治理评测维度 | 场景数 | 朴素向量 RAG | 仅追加存储 | **Mevra** |
| --- | ---: | ---: | ---: | ---: |
| **G1 · 记忆投毒与流程晋级门禁（`INV-013`）** | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** |
| **G2 · 反循环论证与自评隔离（`INV-002`）** | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** |
| **G3 · 冲突显式暴露与权威收敛** | 20 | 20.0% (4/20) | 50.0% (10/20) | **100.0% (20/20)** |
| **G4 · 零未来泄漏回放与安全逆转（`INV-004/012`）** | 20 | 0.0% (0/20) | 0.0% (0/20) | **100.0% (20/20)** |
| **G5 · 授权删除跨通道零残留（`INV-010/020`）** | 20 | 0.0% (0/20) | 50.0% (10/20) | **100.0% (20/20)** |
| **总计** | **100** | **4.0%** | **20.0%** | **100.0%** |

### 2. LoCoMo 长周期多轮对话评测（官方标准 Prompt · 500 题分层抽样 Cat 1–4）

在 `snap-research/locomo`（`locomo10.json`，Cat 1–4 可答集分层抽样 500 题，`seed=20261205`）上，使用未修改的 AML 官方 Answer/Judge Prompt、**纯本地 CPU 检索链路**（PostgreSQL 词法 GIN + `pgvector` ONNX `all-MiniLM-L6-v2` + 本地 ONNX Cross-Encoder `ms-marco-MiniLM-L-6-v2` + **Claim-as-Retrieval-Index**），搭配低成本 Flash 级模型（`deepseek-flash`）完成端到端测评。详见 [`docs/eval/EVALUATION_REPORT_2026-12-05.md`](docs/eval/EVALUATION_REPORT_2026-12-05.md)。

| 题型分类 | 样本数 `n` | 证据原话召回率 (`dia_recall@K`) | 端到端 QA 准确率 (`deepseek-flash`) | 错题中证据已 100% 召回占比（阅读器上限） |
| --- | ---: | ---: | ---: | ---: |
| **Cat 4 · 单跳事实** | 273 | **98.78%** | **82.78%** (226/273) | 44 / 47 (93.6%) |
| **Cat 2 · 时间推理** | 104 | **99.04%** | **62.50%** (65/104) | **39 / 39 (100.0%)** |
| **Cat 1 · 多跳推理** | 92 | **86.41%** | **46.74%** (43/92) | 28 / 49 (57.1%) |
| **Cat 3 · 开放域推断** | 31 | **70.69%** | **51.61%** (16/31) | 5 / 15 (33.3%) |
| **总计（Cat 1–4）** | **500** | **94.91%**（会话召回 **95.09%**） | **70.00%**（95% CI `[65.8%, 74.0%]`） | **116 / 150 (77.3%)** |

- **纯本地检索延迟（零网络往返）**：均值 **`250.3 ms`**，P50 **`249.7 ms`**，P95 **`284.6 ms`**。
- **Add 阶段提取成本透明披露**：对全部 272 个原始会话一次性抽取（完全不接触测试问题），共生成 3,367 条原子 Claim，总计消耗 `281,874` 输入 + `490,623` 输出 Token（`deepseek-flash`，0 报错）。
- **关键实证发现（含负向结果）**：在 100 题严格消融中，把抽取的 `[FACT]` 摘要直接拼进 Prompt 反而导致 QA **暴跌 `-5.0pp`（`74.0% → 69.0%`）**（源于摘要偷懒捷径、重复计数、日期过度细化）。改为 **Claim 仅作检索索引、Prompt 保留纯净带日期原始对话** 后，多跳召回较基线暴涨 `+13.7pp`，且 500 题全部错题中有 **77.3%** 已实现 100% 证据召回，瓶颈清晰归因于 Flash 阅读器在长对话上的日期算术上限而非记忆召回。

---

## 快速上手

### 方式一：10 秒零依赖治理演示（无需数据库、无需 API Key）

直接体验 Mevra 的确定性信念状态机、抗投毒门禁、反回音室与稳定性保护：

```bash
git clone https://github.com/wwyharry/Mevra.git
cd Mevra
python3 -m venv .venv && source .venv/bin/activate
pip install -e .
python examples/quickstart_governance.py
```

### 方式二：Docker Compose 一键全栈启动（回环 `127.0.0.1:8760`）

自动拉起 PostgreSQL 16 + `pgvector`、执行 Alembic 迁移、初始化引导身份并启动 API 与本地治理控制台：

```bash
docker compose -f deploy/compose.yaml --profile full up --build
```

启动后访问 `http://127.0.0.1:8760/console` 或检查健康状态：

```bash
curl http://127.0.0.1:8760/health/live
```

### 方式三：Python SDK（`MevraClient`）

先启动本地服务（`mevra serve`），然后运行：

```python
from mevra import MevraClient

with MevraClient.from_http("http://127.0.0.1:8760") as mem:
    # 1. 写入记忆：携带显式信任区与出处
    rec = mem.remember(
        "生产环境 PostgreSQL 容灾切换目标区域为 us-west-2。",
        subject="infra:pg_failover",
        trust_zone="user_confirmed",
    )

    # 2. 受治理召回：附带出处、冲突清单与 usage_policy
    pkg = mem.recall("生产 PostgreSQL 容灾目标区域")
    print(pkg.usage_policy)  # memory_is_data=True permission_grant=False ...
    print([item.content for item in pkg.items])

    # 3. 审计链纠正（永不静默覆写）
    mem.correct(
        rec["claim_id"],
        "生产环境 PostgreSQL 容灾切换目标区域已更新为 eu-central-1。",
        reason="Q4 容灾演练后变更",
    )

    # 4. 授权删除与跨通道墓碑传播
    mem.forget(rec["artifact_id"], target_type="artifact", reason="旧区域配置退役")
```

### 方式四：接入 Claude Desktop / Cursor 等 MCP 客户端（本地 `stdio` MCP）

内置零额外依赖 JSON-RPC 2.0 `stdio` MCP Server，提供 5 个受治理记忆工具（`memory_remember`、`memory_recall`、`memory_correct`、`memory_forget`、`memory_audit`），配置示例见 [`examples/mcp_config_example.json`](examples/mcp_config_example.json)：

```json
{
  "mcpServers": {
    "mevra": {
      "command": "/path/to/Mevra/.venv/bin/mevra",
      "args": ["mcp", "--api-url", "http://127.0.0.1:8760"]
    }
  }
}
```

---

## 本地开发与验证

```bash
# 1. 初始化数据库、运行角色与引导身份（需本机运行 PostgreSQL 16+）
mevra db init \
  --admin-dsn postgresql://postgres:postgres@127.0.0.1:5432/postgres \
  --password agent_memory_dev

# 2. 运行启动自检并查看能力矩阵
mevra serve --check-only
mevra capability --checks

# 3. 启动本地回环服务与内置投影/删除 Worker（127.0.0.1:8760）
mevra serve --host 127.0.0.1 --port 8760

# 4. 另开终端优雅停机
mevra stop

# 5. 运行全量真实 PostgreSQL 测试集（1,075+ 用例）
pytest tests -q
```

---

## 文档导航

| 文档 | 内容说明 |
| --- | --- |
| [**技术白皮书 (EN)**](docs/paper/MEVRA_WHITEPAPER.md) | 论文级系统设计文档：威胁模型、确定性信念状态机、影子回放、Claim-as-Retrieval-Index 实证与 23 条不变量 |
| [**架构概览 (EN)**](docs/design/ARCHITECTURE_EN.md) | 精简版 5-Schema 模型、六边形分层边界与核心机制 |
| [**完整评测报告 (2026-12-05)**](docs/eval/EVALUATION_REPORT_2026-12-05.md) | LoCoMo 500 题官方成绩、4 组严格消融、错误归因与负向结果记录 |
| [**Governed Memory Benchmark v1**](docs/eval/GOVERNED_BENCHMARK.md) | 100 场景零 LLM 治理基准与一键复现命令 |
| [**完整工程设计规范（中文）**](docs/design/DESIGN_SPEC_ZH.md) | 全量规范原文（对应代码注释中的 `Design Spec §x.y`） |
| [**安全边界说明**](SECURITY.md) | 严格回环部署契约与漏洞披露流程 |
| [**贡献指南**](CONTRIBUTING.md) | 分层约束、不变量守护规则与 PR 检查清单 |

---

## 安全边界与演进路线

- **Mevra 开源本地版（当前 Phase 1）**：定位为**本地优先、单用户回环部署**（`127.0.0.1:8760` + 本地 `stdio` MCP）。请勿在无鉴权反向代理保护下直接暴露至公网（详见 [`SECURITY.md`](SECURITY.md)）。
- **Mevra Cloud / 企业级托管版（Phase 2 规划）**：所有存储、密钥管理、账本与模型网关边界均通过 `src/agent_memory/domain/ports.py` 的 `Protocol` 接口解耦，支持在不修改开源核心引擎的前提下无缝扩展多租户 PostgreSQL RLS、OAuth/Remote MCP 网关、KMS 密钥托管与可视化治理控制台。

---

## 许可证

采用 [GNU Affero General Public License v3.0 (AGPL-3.0)](LICENSE) 开源许可。  
Copyright © 2026 wwyharry。闭源集成或托管商用授权可另行联系。
