# 路线图（ROADMAP）

> 分阶段开发计划（文档 20 章）。当前状态：**M0—M6 实现已落地，验收按退出条件逐项推进**。
> 各阶段交付与退出条件以设计文档 20 章为准；本表只做状态跟踪，不替代验收结果。
> 状态语义见文末；`未验证` 项不得对外宣称可用（文档 0.4）。

## 状态表

| 阶段 | 名称 | 主要交付 | 退出条件（摘要） | 状态 |
| --- | --- | --- | --- | --- |
| M0 | 工程与数据库地基 | 仓库骨架、行尾归一、配置、PostgreSQL 三安装形态、迁移、DB 角色、ArtifactStore、事件账本、幂等表、Job/Attempt、advisory lock 单写者、基础可观测性、三平台 CI | 规范事务可回滚；事件序号间隙测试通过；重复命令无副作用；Worker 崩溃与僵尸提交测试通过；锁竞争中止与持锁者崩溃恢复通过；备份和空库恢复可运行；三平台 CI 绿 | 进行中（本地测试存在；三平台 CI 未验证） |
| M1 | 规范核心与最小记忆闭环 | Scope/Actor/Source/Artifact/Segment/Episode/Observation/Claim/ClaimVersion/EvidenceLink/BeliefRevision/Tombstone；信念汇总确定性算法；真实 Embedding 默认适配器；启动 fail-fast 与 stub 谱系 | 一条经验可回到原文；版本链与信念链不可分叉；CurrentBelief 可删除重建；INV-016/017/023 通过 | 进行中（实现与测试存在；INV 验收见 ACCEPTANCE） |
| M2 | 检索与上下文包 + 早期价值验证 | SearchDocument（jieba + simple + GIN）、Embedding、GraphEdge、Summary、RecallService、ContextPackage、RetrievalTrace、统一读取水位、蓝绿重建、算法身份计算；中文检索固定基准 | 词法与向量候选都经规范回表；无混合水位；重建不改变规范信念；INV-018/019 通过；早期价值验证报告（30—50 任务对比） | 进行中（中文检索基准通过；早期价值报告已产出；INV-018/019 待验收） |
| M3 | 判断、核验与证据级归因 | JudgmentSnapshot/Basis、VerificationPlan、OutcomeEvent、AttributionRecord、到期扫描、纠正结果、校准报告 | 判断冻结完整；计划先于结果；重复结算为零；unverifiable 不等于 miss；旧结果可纠正 | 进行中（集成测试存在；验收结论待汇总） |
| M4 | 最小演化控制面 + 最小控制台 + 删除与保留 | Proposal/Operation/EvidenceSetDelta/ImpactAnalysis/Approval/EvolutionRun/Reversal；DeletionRequest、Tombstone、信封加密与 DEK 销毁、retention_sweep、最小控制台 | 高影响变化必须形成提案；复合操作原子提交；逆转保留后续合法证据；INV-020/021 通过；删除在线残留为零 | 进行中（演化/删除集成与安全测试存在；INV-020/021 待验收） |
| M5 | 影子评估、Pattern 与有限结构演化 | 三级影子模式、SnapshotManifest、历史回放、支持/保持集、反例集、Pattern/PatternVersion、StabilityPolicy；split/merge/generalize/specialize/retract | 历史影子未来信息为零；未过影子评估的候选无法提交；S3 模式不支撑 R3+ 结论；错误合并可被反例发现 | 进行中（历史回放/影子测试存在；长时程消融覆盖影子与反证；INV-015 待验收） |
| M6 | Procedure、完整信任门禁与发布硬化 | Procedure promote/demote、权限上限、停止条件、对抗回放、局部放行、自动暂停、删除传播强化、完整控制台、恢复演练、长时程消融、BM25 变体对比评审 | 外部文本不能直接晋级；效用不能抵消信任失败；旧备份恢复先应用 Tombstone；完整方案相对简单基线有可测收益 | 进行中（长时程消融报告通过预登记阈值；BM25 变体未验证；其余验收待汇总） |

## 验证索引（测试与报告路径）

| 阶段 | 测试路径 | 报告 / 证据 |
| --- | --- | --- |
| M0 | `tests/unit/`、`tests/integration/test_ledger.py`、`test_job_queue.py`、`test_worker_fences.py`、`tests/recovery/`、`tests/platform/` | `tests/recovery/` 用例结果；三平台 CI **未验证** |
| M1 | `tests/unit/test_domain_belief*.py`、`tests/contract/`、`tests/integration/test_belief_pipeline.py`、`test_claim_version_idempotency.py` | `tests/acceptance/` INV-016/017/023（状态见 `docs/ACCEPTANCE.md`） |
| M2 | `tests/integration/test_retrieval*.py`、`tests/integration/test_projection*.py`、`tests/replay/test_projection_rebuild.py` | `tests/evaluation/_reports/retrieval_benchmark_zh_v1.json`、`tests/e2e/_reports/m2_early_value.json` |
| M3 | `tests/integration/test_judgment.py`、`test_attribution.py`、`tests/unit/test_calibration.py` | 集成测试结果 |
| M4 | `tests/integration/test_evolution_commit.py`、`test_evolution_lifecycle.py`、`test_reversal_protocol.py`、`test_deletion.py`、`test_retention.py`、`tests/security/test_deletion_residue.py` | 集成与安全测试结果；INV-020/021 状态见 `docs/ACCEPTANCE.md` |
| M5 | `tests/replay/test_historical_shadow.py`、`tests/unit/test_domain_stability.py`、`tests/security/test_trust_zone_matrix.py` | 回放/影子测试结果；长时程消融报告见下行 |
| M6 | `tests/evaluation/test_long_horizon.py`、`tests/evaluation/taskflow_zh/`、`tests/e2e/test_full_loop.py`、`tests/security/test_injection_corpus.py` | `tests/evaluation/_reports/long_horizon_zh_v1.json` |

## 长时程消融（M6，文档 19.8 / 20.5）

- 任务流：`tests/evaluation/taskflow_zh/flows_zh_v1.py`（48 任务，覆盖经验积累、延迟结果、分布变化、
  反例进入、来源纠正、用户干预、对抗经验、长期复用；版本 `zh-long-horizon-v1`）。
- 顺序置换：`canonical`、`reverse_priority` 与两个固定种子随机拓扑序（≥3，见 `PERMUTATIONS`）。
- 消融组（≥5）：无记忆 / 仅近期上下文 / 原始轨迹检索 / 只追加不演化 / 完整方案，
  另含「去掉反证搜索」「去掉影子回放」机制消融。
- 固定条件：确定性 stub Agent（`model_identity=deterministic_stub`）、固定工具/预算/顺序；
  成本为 stub 确定性估算并标注，不冒充真实计费。
- 结论（报告内 `all_thresholds_passed=true`）：完整方案在真值可知询问上准确率显著高于简单基线，
  反证/影子机制带来可测增益，顺序敏感性在预登记范围内；失败与不可判定项均入报告。
- 未验证项：真实模型/真实计费下的成本、跨数据集外部效度、三平台 CI、BM25 变体对比评审。

## 发现（不修改实现，仅记录）

- ~~F-01：`agent_memory.retrieval` 与 `agent_memory.application` 存在导入环~~（已修复：
  `application/__init__.py` 与 `application/services/__init__.py` 改为 PEP 562 惰性导出，
  全新解释器 `import agent_memory.retrieval` 通过）。
- F-02：`StabilityPolicy.exit_contested_min_support_groups=2` 使单一支持组下无法退出 contested；
  来源纠正撤回唯一否证证据后仍保守停留（`held_transitions` 记录，xfail 用例标注）。

## 后续（第二期独立体系）

公网多租户托管云服务（多租户 RLS、OAuth/API Key 认证、防攻击与抗滥用网关、Hosted Remote MCP、产品级可视化治理控制台、云端对象存储/KMS 与高阶防记忆混乱管线）作为第二期独立体系推进，不在本开源本地回环版范围内。

## 开源首版补齐（Phase 1 Release Readiness）

- **高层 Python Facade（`AgentMemoryClient`）**：`src/agent_memory/client.py`，将底层规范命令收敛为 `remember / recall / correct / pin / forget / audit` 6 个直观原语（支持 HTTP 与进程内双模式）；
- **零依赖本地 stdio MCP Server**：`src/agent_memory/mcp/server.py` + `agent-memory mcp`，暴露 5 个受治理记忆工具，可直接接入本地 Claude Code / Cursor / Claude Desktop；
- **结构化抽取 Schema Prompt**：`OpenAICompatModelGateway.extract_structured()` 为 `observation_extract` 注入严格 JSON Schema 与 `[segment_id=...]` 锚点，与 `_validate_extraction()` 契约对齐；
- **全栈 Docker Compose & 零依赖治理演示**：`Dockerfile` + `deploy/compose.yaml --profile full` 一键拉起回环本地服务；`examples/quickstart_governance.py` 无需数据库与 API Key 即可验证 7 项核心治理不变量；
- **文档与开源标准件**：`LICENSE`、`SECURITY.md`、`CONTRIBUTING.md`、双语 `README.md` / `README_ZH.md`、`docs/design/ARCHITECTURE_EN.md` 与重组后的 `docs/design/DESIGN_SPEC_ZH.md`。

## 状态语义

- **未开始**：未进入交付；
- **进行中**：交付物在建或已落地，退出条件未全部满足（含未验证项）；
- **已完成**：退出条件全部满足并留存验收结果（能力矩阵对应项可标 `verified`，见文档 0.4）。

## 本轮补齐（2026-11-29）

- **M0 打包检查**：`migrations/` 与 `alembic.ini` 随 wheel 分发（`agent_memory/_bundled/`），
  安装后 `db migrate/status` 可用；`script_location` 相对 ini 目录解析。
- **三平台 CI**：`.github/workflows/ci.yml`（ubuntu/macOS 全量集成 + Windows 单元/契约/平台；
  行尾编码检查、wheel 安装检查）。**尚未在真实 GitHub Runner 执行**——能力矩阵保持 unverified；
  Windows 集成（便携 PG + pgvector）为待办工作包（INV-022 部分）。
- **Runbook**：`docs/runbooks/`（22.1—22.7 + 备份恢复演练）。
- **M4 最小控制台**：`/console`（差异查看、批准/拒绝、固定、发起逆转、声明语义视图），
  API 委派 dto 协议服务，503 降级路径完整；`tests/integration/test_console.py`。
- **M5/M6 S1 独立实例影子**：本机独立 PostgreSQL 集群（initdb + pg_ctl，回环随机端口，
  迁移同构、销毁真实停进程并清理）；R0—R4 门禁可用；`tests/integration/test_shadow_s1.py`。

- **真实 Embedding（ADR-012）**：本地 ONNX 适配器（`onnxruntime` + `tokenizers`，
  mean-pooling + L2，模型修订=文件哈希），`embedding_adapter=auto` 默认探测；
  `deploy/models/download_embedding.py`（HF 官方→镜像回退、SHA-256 锁定）；
  语义冒烟 `smoke_semantic_recall` 在本机真实通过（INV-023）。
- **Windows 集成工作包**：`deploy/ci/windows_pg.py`（便携 PG 下载/initdb/启停/建库 +
  pgvector 产物安装位）；工作流 job 暂未启用（需 Windows 环境构建 pgvector 后验证）。
- **BM25 变体同基准对比评审（M6 交付项）**：本机原生构建 pg_textsearch（PG19，无 Docker），
  zh-retrieval-v1 同基准对比——召回与 GIN 持平（1.000）、延迟高 8%（62.0ms vs 57.6ms），
  未满足预登记「显著优于」规则 → **按 10.4 删除 BM25 代码路径**；证据与规则见
  `docs/adr/0015-bm25-variant-decision.md` 与 `tests/evaluation/_reports/lexical_backend_compare_zh_v1.json`。
- **AML 对齐本地评分卡（LongMemEval-S）**：实现 Add/Search 适配（应用层摄入 + 会话级
  记忆组装）与 AML 官方公开 pipeline 口径复用；本机 Qwen2.5-3B 作答/判定下
  63 题端到端 0.333、会话/证据轮召回 0.886/0.895；见
  `docs/eval/AML_LOCAL_EVAL.md` 与 `tests/evaluation/_reports/aml_longmemeval_s_local_v1.json`。
  后续用 DeepSeek-Flash（V4.1-Flash）作答+判定复跑：完整历史 0.460（v4-pro 交叉判定
  0.556）、oracle 上界 0.556；报告 `aml_longmemeval_s_deepseek_flash_v2.json`。
  oracle 上界（仅证据会话）0.381，与完整历史差距约 4.8pp → 瓶颈主要在本地 3B 模型，
  记忆/检索层损失小；与官方 AML 榜单不可直接比较（数据切片/模型/判定不同）。
- **LoCoMo 本地评分卡（500 题分层抽样）**：DeepSeek-Flash 作答/判定，总体 0.552、
  可答子集（cat1–4）0.691、证据 dia 召回 0.895；异步并发 16、约 4 分钟；
  报告 `tests/evaluation/_reports/locomo_local_v1.json`，方法 `docs/eval/LOCoMo_LOCAL_EVAL.md`。
