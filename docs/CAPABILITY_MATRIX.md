# 能力矩阵

> 由 `CapabilityRegistry.render_markdown()` 生成；启动检查结果发布于此
> 并同步 `/admin/consistency`（文档 17.3）。能力诚实原则见文档 0.4。

## 状态语义

- `verified`：已验证：默认部署可达 + CI 真实环境覆盖 + 验收结果留存，三条件齐备（文档 0.4）
- `unverified`：未验证：存在实现但未满足三条件，禁止对外宣称可用
- `unavailable`：不可用：默认部署不具备（或未安装），须显式给出降级路径
- `degraded`：降级：能力可用但已降级，降级路径必须显式可见

## 能力清单

| 能力 | 状态 | 依据 | 降级路径 | 检查时间 |
| --- | --- | --- | --- | --- |
| BM25 增强检索（pg_textsearch + 中文 text config） | `unavailable` | 同基准对比已完成（zh-retrieval-v1，2026-11-29）：召回持平、延迟 +8%，未显著优于默认 GIN → 代码路径已删除（ADR-0015） | 使用默认词法检索（jieba + simple + GIN）；复评须按 ADR-0015 同一规则 | 2026-11-29 |
| 任务租约、心跳与僵尸提交恢复 | `unverified` | M0 实现中，尚无故障注入验收结果（文档 0.4） | 无降级承诺：过期围栏提交被拒绝并计入指标（INV-014） | 2026-11-28 |
| 任务读取（ContextPackage / RetrievalTrace） | `unverified` | M2 交付，尚无 CI 与验收结果（文档 0.4） | 无降级承诺：读取不可用时显式报 PROJECTION_NOT_READY | 2026-11-28 |
| 可观测性（日志 / 指标 / 健康检查） | `unverified` | M0 基础实现中，尚无 CI 与验收结果（文档 0.4） | 无降级承诺：日志组件自身故障不影响业务事务 | 2026-11-28 |
| 备份与恢复（BackupManifest） | `unverified` | M0 流程可运行，尚无恢复演练验收结果（文档 0.4） | 无降级承诺：备份不可用时启动检查显式报告（文档 17.3-10） | 2026-11-28 |
| 幂等规范命令与事件序号 | `unverified` | M0 实现中，尚无 CI 与验收结果（文档 0.4） | 无降级承诺：重复命令检测不可用时拒绝写入 | 2026-11-28 |
| 影子评估（S1/S2/S3 三级隔离） | `unverified` | M5 交付，尚无 CI 与验收结果（文档 0.4） | 降级影子（S3）不得支撑 R3+ 结论（文档 14.1） | 2026-11-28 |
| 授权删除与 crypto-shredding | `unverified` | M4 交付，尚无 INV-010/020 验收结果（文档 0.4） | 无降级承诺：删除残留非零时停止相关自动化（文档 22.5） | 2026-11-28 |
| 最小演化提案闭环 | `unverified` | M4 交付，尚无 CI 与验收结果（文档 0.4） | 无降级承诺：反证与影响不完整时不批准高影响提案（文档 18.5） | 2026-11-28 |
| 核验修订与三层归因 | `unverified` | M3 交付，尚无 CI 与验收结果（文档 0.4） | 无降级承诺：无法判断真值时保留 contested/unknown（文档 18.5） | 2026-11-28 |
| 经验捕获（Artifact / Observation） | `unverified` | M0 实现中，尚无 CI 与验收结果（文档 0.4） | 无降级承诺：捕获不可用时显式失败，不静默丢弃 | 2026-11-28 |
| 规范事件账本与单写者（advisory lock） | `unverified` | M0 实现中，尚无 CI 与验收结果（文档 0.4） | 无降级承诺：写入不可用时拒绝写入并显式报错 | 2026-11-28 |
| 记忆形成（Claim / EvidenceLink / 信念汇总） | `unverified` | M1 交付，尚无 CI 与验收结果（文档 0.4） | 无降级承诺：信念汇总不可用时保留 unknown/contested | 2026-11-28 |
| 语义向量检索（真实 Embedding + pgvector） | `unverified` | 本地 ONNX（bge-small-zh-v1.5）语义冒烟在本机通过（INV-023，2026-11-29）；三平台 CI 未执行（文档 0.4） | pgvector 未安装时精确余弦扫描降级并显式标记（文档 3.8） | 2026-11-28 |
| 跨平台一致性（Windows / macOS / Linux） | `unverified` | 三平台 CI 尚未全绿（文档 0.4） | 无降级承诺：任一平台失败阻断合入（文档 3.10） | 2026-11-28 |
| 默认词法检索（jieba + simple + GIN） | `unverified` | M2 交付，尚无中文基准验收结果（文档 0.4） | 无降级承诺：索引未建成时阻断切流（INV-019） | 2026-11-28 |

## 验证进展（2026-11-29 本机验收运行）

以下结果为**本机真实 PostgreSQL 19 + pgvector 0.8.7** 上的运行记录；按文档 0.4，
三平台 CI 尚未建立前所有能力保持 `unverified`，不得对外宣称 `verified`。

- 全仓测试：`1042 passed / 1 xfailed / 0 failed`（单元/属性/契约/集成/回放/恢复/安全/验收/评测）
- INV-001—INV-023：`tests/acceptance/`（INV-022 跨平台项为「部分」：单平台可测原语通过，
  三平台 CI 未覆盖），详见 `docs/ACCEPTANCE.md`
- 中文检索基准（zh-retrieval-v1，128 文档 / 47 查询）：关键证据 / 反证 / 冲突召回率均 1.000，
  预登记阈值 ≥0.70；见 `tests/evaluation/_reports/retrieval_benchmark_zh_v1.json`
- 长时程消融（48 任务 × 3 顺序置换，5 基线组）：见 `tests/evaluation/_reports/long_horizon_zh_v1.json`
- M2 早期价值对比（40 任务三臂）：见 `tests/e2e/_reports/m2_early_value.json`
- 恢复演练：备份→独立库恢复→Tombstone 应用→投影重建→DEK 状态核对（tests/recovery/）
- AML 对齐本地评分卡（LongMemEval-S 63 题）：本地 Qwen2.5-3B 端到端 0.333；
  **DeepSeek-Flash 作答 0.460（flash 判定）/ 0.556（v4-pro 交叉判定），oracle 上界 0.556**；
  检索召回 0.886/0.895；与官方榜单不可直接比较（见 docs/eval/AML_LOCAL_EVAL.md）
- LoCoMo 本地评分卡（500 题抽样，DeepSeek-Flash）：总体 0.552、可答子集 0.691、
  dia 召回 0.895；非官方 AML 口径（见 docs/eval/LOCoMo_LOCAL_EVAL.md）
- BM25 变体评审（M6 交付项）：本机原生构建 pg_textsearch 并同基准对比；结论为删除路径
  （召回持平、延迟 +8%），见 `docs/adr/0015-bm25-variant-decision.md`
- 本轮补齐：最小控制台 `/console`、S1 独立实例影子（本机独立集群，R0—R4）、
  wheel 打包内置迁移（`pip install .` 后 db 命令可用）、三平台 CI 工作流文件与 runbooks
- 已知受限项：三平台 CI 工作流**尚未在真实 Runner 执行**（Windows 集成脚本就绪，
  待 Windows 环境构建 pgvector 后启用，INV-022 部分）；BM25 变体未安装（可选镜像）；
  迁移依赖 pgvector/btree_gist 扩展（初始化账号需可创建扩展）
- 真实 Embedding：本地 ONNX（bge-small-zh-v1.5，512 维）可用；API 适配器需配置密钥；
  无模型/密钥时开发模式回退带谱系标记的 stub（生产模式拒绝启动）
