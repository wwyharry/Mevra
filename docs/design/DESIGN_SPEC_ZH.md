# 可演化 Agent Memory 总体设计与工程实施文档

**文档状态**：开发基线（最终版）
**编制日期**：2026-11-28
**适用项目**：本地优先、跨平台、可核验、可回放、可演化的 Agent Memory 独立项目
**实现语言**：Python 3.12+，同一代码库无修改运行于 Windows / macOS / Linux
**目标读者**：后端开发、Agent 开发、数据与检索工程、测试及项目维护者

## 0. 文档使用说明

### 0.1 文档目的

本文是项目的唯一设计与实施基线，回答以下问题：

1. 系统的架构决策、运行环与模块边界是什么，哪些依赖方向禁止出现；
2. 每类规范对象如何映射为 PostgreSQL 表、字段、约束和索引；
3. 一次写入涉及哪些表、事务在哪里开始和结束、失败如何恢复；
4. 领域事件、幂等记录、后台任务和投影水位如何协同；
5. 检索如何回表核查权限、版本、时间和冲突，如何形成 ContextPackage；
6. 判断、核验、结果、归因和信念修订如何形成可审计闭环；
7. 演化提案如何经过反证、影响分析、影子评估、审批、提交、监控和逆转；
8. 如何测试历史无泄漏、投影可重建、任务可恢复、删除无在线残留；
9. 如何部署、备份、升级，以及何时才允许引入新的专用组件；
10. 同一代码库如何在 Windows、macOS、Linux 上无修改运行，平台差异如何收敛。

本文不是概念综述，也不要求首版一次实现全部高级能力。各阶段交付顺序见第 20 章，但已定义的数据契约不得因追求短期便利而被绕过。

### 0.2 规范性用语

- **必须**：协议正确性、安全、数据一致性或跨平台正确性所必需；违反即视为缺陷。
- **不得**：明确禁止的实现方式。
- **应该**：默认实现要求；偏离时必须留下架构决策记录和测试结果。
- **可以**：可替换或可按阶段启用的实现选项。
- **规范核心**：决定系统知道什么、为何知道以及如何变化的权威数据。
- **投影**：由规范核心生成、可删除重建的读取结构。
- **提交水位**：规范账本中已经成功提交的事件序号。
- **知识截止**：系统在某一历史时刻已经记录的信息边界，以 `event_seq` 为主边界。
- **世界截止**：声明或证据在现实世界中的有效时间边界，以 `valid_range` 表达。
- **算法身份**：唯一确定一个投影行为的字符串，包含后端、模型、分词、配置与参数，见第 10 章。
- **能力矩阵**：系统在启动自检后发布的实际可用能力清单，是文档、API 健康检查与对外口径的唯一事实来源。

### 0.3 实施优先级

发生冲突时，按以下顺序取舍：

1. 用户授权、安全、隐私与 Scope 隔离；
2. 规范历史、出处和回放正确性；
3. 事务一致性、幂等与故障恢复；
4. 信任指标与冲突可见性；
5. 任务效用、检索质量与延迟；
6. 代码简洁、开发速度和局部性能优化。

任务成功率不得抵消信任或隐私退化。任何性能优化若使规范历史无法重建，均不得合入。跨平台便利不得成为绕过上述任何一条的理由。

### 0.4 能力诚实原则

任何能力只有同时满足以下条件，才允许在文档、控制台和对外材料中标记为「已验证」：

1. 默认部署形态中真实可达（不是仅存在代码路径）；
2. 在 CI 中有真实环境覆盖（不是 mock）；
3. 通过对应验收用例并留存结果。

不满足时必须在能力矩阵中标记 `unverified` 或 `unavailable`，降级路径必须显式可见。禁止「代码有、部署没有、文档声称支持」的三段式失真。

## 1. 建设目标与工程边界

### 1.1 建设目标

系统形成六个可以独立验收的业务闭环，另加一个贯穿性的平台闭环：

| 闭环 | 输入 | 权威输出 | 最低验收结果 |
| --- | --- | --- | --- |
| 经验捕获 | 文档、对话、工具结果、用户输入 | Artifact、Observation、来源与时间 | 能回到原始片段，外部内容不获得指令权限 |
| 记忆形成 | 观察、声明候选、证据 | ClaimVersion、EvidenceLink | 内容、证据与信念不混为一行状态 |
| 任务读取 | 查询、Scope、时间截面、预算 | ContextPackage、RetrievalTrace | 同一逻辑水位，带出处、冲突、未知和省略项 |
| 核验修订 | 判断、计划、结果 | OutcomeEvent、AttributionRecord、BeliefRevision | 不统一调权，不重复结算，可纠正旧结果 |
| 记忆演化 | 触发信号、候选算子、基线 | EvolutionEvent、新版本、评估与审批记录 | 有依据、有边界、有收益、可逆转 |
| 遗忘与恢复 | 删除授权、备份与恢复请求 | Tombstone、清理报告、恢复报告 | 在线载荷与派生副本清除，备份按 crypto-shredding 与保留策略处理 |
| 平台兼容 | 同一代码库、三种操作系统 | 三平台安装、运行、备份、恢复与测试报告 | Windows / macOS / Linux 行为一致，无平台专属业务分支 |

### 1.2 首版产品边界

首版面向单用户或小规模本地研究使用，采用模块化单体；默认部署为「单应用进程 + 单 PostgreSQL 实例 + 本地内容寻址目录」。首版必须实现规范核心、基础投影、可审计检索、判断核验、最小演化提案闭环、任务恢复和备份恢复。

首版明确不实现：

- 全库无人值守泛化或自动合并；
- 外部材料直接晋级 Procedure；
- 记忆驱动系统代码、工具权限或安全策略自修改；
- 独立微服务集群、公网 API、多节点高可用（服务化增强见第 16 章，属独立阶段）；
- 以统一重要性分数同时代表相关性、真值、证据强度和决策价值；
- 以时间衰减或访问次数直接改变事实真假；
- 以模型自评作为高风险演化的唯一依据；
- 以「不可变审计」为理由永久保留用户要求删除的正文；
- 以「跨平台」为理由引入第二套存储引擎或用 SQLite 替代 PostgreSQL 跑核心路径。

### 1.3 非功能性基线

| 属性 | 工程要求 |
| --- | --- |
| 本地优先 | 默认仅监听回环地址；核心协议不依赖云端服务 |
| 跨平台 | 同一代码库在 Windows 10/11、macOS（Apple Silicon 与 Intel）、主流 Linux 发行版无修改运行；平台差异只允许出现在适配器与安装脚本中 |
| 模型可替换 | LLM 与 Embedding 通过适配器调用，不进入数据库事务；缺密钥时启动失败或进入显式开发模式，不得静默降级 |
| 确定性恢复 | 数据库重启、进程崩溃和重复投递后不产生重复规范修订 |
| 可回放 | knowledge-as-of 与 world-as-of 可组合，历史模拟不读取未来修正 |
| 可重建 | 任一投影均可按算法身份从规范核心重建并校验 |
| 可解释 | 每次信念变化和演化提交均能定位事件、证据、策略与操作者 |
| 可删除 | 用户授权删除能传播到原始载荷、索引、摘要、缓存和影子副本，且以结构化引用证明完整性 |
| 可演进 | 表结构可迁移，投影算法可升级，规范主库无需因索引变化而替换 |

## 2. 总体技术架构

### 2.1 核心架构决策

| 决策编号 | 决策 | 原因 | 禁止的替代理解 |
| --- | --- | --- | --- |
| ADR-001 | 本地模块化单体 | 降低部署和调试成本 | 不等于允许跨模块任意读表 |
| ADR-002 | PostgreSQL 为唯一规范主数据库（16+，推荐 18） | 统一事务、约束、查询、备份和扩展能力；三平台均有成熟安装形态 | 不等于所有数据放在一张宽表；不得用 SQLite 替代 |
| ADR-003 | 规范化写入侧与可重建读取侧分离 | 历史权威与检索演进互不破坏 | 不等于读写拆成两个独立服务 |
| ADR-004 | 单一规范账本写者，由数据库 advisory lock 跨进程保证 | 事件分配与提交顺序一致；互斥真相在数据库而非进程内 | 不等于整个系统只能有一个 Worker；不得只做进程内锁 |
| ADR-005 | 数据库任务表为任务真相源 | 崩溃后可恢复 | APScheduler 只负责触发，不保存唯一任务状态 |
| ADR-006 | 原始文件采用内容寻址存储，本地文件系统与 S3 兼容对象存储双适配器 | 去重、校验、定位原始材料；服务化时仅换适配器 | 数据库不保存大型二进制正文 |
| ADR-007 | 演化使用隔离影子环境，分独立实例／独立库／独立 Schema 三级 | 隔离实验与真实读取；适配托管 PG 权限 | 不在主库混跑高风险实验；降级影子不得支撑高风险结论 |
| ADR-008 | 正常修订只追加，逆转提交补偿事件 | 保留后续合法证据和完整历史 | 不用旧数据库快照覆盖当前主库 |
| ADR-009 | 删除是物理清除的受控例外，配合 per-Scope 信封加密实现 crypto-shredding | 满足遗忘要求，包括备份保留期内的逻辑不可读 | 不保留含正文的事件载荷或向量副本 |
| ADR-010 | 检索算法与事实可信度解耦 | 防止相似度、访问频率或索引变化修改信念 | reindex 不得产生 BeliefRevision |
| ADR-011 | 默认词法检索为应用侧分词 + `simple` text config + GIN；BM25 为可选增强 | 默认路径在任意 PostgreSQL（含托管、三平台）可用；避免原生中文分词编译摩擦 | 不得把 ts_rank 称作 BM25；不得在默认部署依赖 pg_textsearch/zhparser |
| ADR-012 | 默认语义向量由真实 Embedding 模型产生（本地 ONNX 或 API） | 词面重叠不表达语义，开箱质量是核心价值 | local_hash 只允许显式开发模式，且产出带 stub 谱系标记 |
| ADR-013 | 平台互斥、文件锁、定时与维护锁统一以 PostgreSQL 为协调真相 | 消除 msvcrt/fcntl 等平台分叉 | 不得引入平台专属锁文件协议作为正确性依赖 |
| ADR-014 | 投影算法身份包含后端、分词、text config、排序函数与参数 | 评估与回放可复现；后端漂移在启动时暴露 | 不得写死版本字符串；不得同版本内切换后端 |

### 2.2 运行时组成

| 进程 | 职责 | 可水平扩展性 | 首版部署 |
| --- | --- | --- | --- |
| API／应用服务 | 命令校验、查询编排、用户交互 | 本地首版单进程；服务化后可多副本（写者仍唯一） | 必需 |
| Ledger Writer | 规范命令提交、事件序号与任务同事务落库 | 单写者，advisory lock 互斥，抢锁失败者自动只读 | 必需，应用内专用组件 |
| Projection Worker | 消费事件，更新全文、向量、图和当前信念投影 | 可按投影拆分，独立水位 | 必需 |
| Memory Worker | 抽取、核验、归因、反证和影响分析 | 可多个，模型调用在事务外 | 必需 |
| Evolution Worker | 影子构建、回放、评估和监控 | 可多个，风险策略限制并发 | 第二阶段后必需 |
| Scheduler | 触发周期扫描和到期计划 | 单实例，由 maintenance lock 互斥 | 必需 |
| 控制台 | 来源、差异、冲突、审批、固定、删除和逆转 | 无状态 | **M4 必需**（R3 审批是运行时依赖） |

「Ledger Writer 单写者」限制的是规范事件提交路径，不限制只读查询、模型推理或影子环境。由数据库 advisory lock 和数据库写角色共同保证。

### 2.3 同步与异步边界

必须在 API 请求内同步完成：身份与 Scope 校验、请求结构校验、幂等检查、短事务规范提交、返回提交水位。

可以异步完成：正文抽取、Embedding、全文与图投影、复杂反证搜索、影响分析、影子回放、长时程评测、备份和删除扫描。

不得把以下工作放入数据库事务：LLM 调用、Embedding 调用、网络请求、外部工具执行、大文件哈希扫描、影子回放、索引创建。Worker 必须先在事务内领取任务，再于事务外执行，最后以短事务提交结果并验证租约围栏。**投影 prepare 阶段同样适用：先短事务读齐输入并关闭会话，再调模型，再短事务写入**（详见第 9 章）。

## 3. 跨平台工程基线（Windows / macOS / Linux）

本章目标是「几乎不用改」：业务与协议代码零平台分支；所有平台差异收敛到本章规定的少量适配器、安装脚本与 CI 配置中。

### 3.1 语言、打包与入口

- Python 3.12+，`pyproject.toml` 单一构建定义；所有命令通过 `console_scripts` 入口（`agent-memory serve / worker / cli`）暴露，不提供仅 Unix 的 shell 包装脚本；运维脚本一律用 Python 编写。
- 全仓统一类型检查与格式化；源码、配置、迁移文件统一 UTF-8 + LF。
- 不依赖 `fork`：Worker 一律以独立进程由 CLI 启动；如使用 `multiprocessing`，显式使用 `spawn` 上下文并在入口加 `if __name__ == "__main__":` 保护。Windows 与 macOS 默认即为 spawn，Linux 上显式指定以保证行为一致。
- ASGI 服务使用 uvicorn 默认 asyncio 策略；**不引入 uvloop**（仅 Unix）。性能差异通过基准记录，不通过平台专属依赖解决。

### 3.2 行尾与编码

- 仓库根 `.gitattributes`：

```gitattributes

* text=auto eol=lf
*.bat text eol=crlf
*.ps1 text eol=crlf
*.png binary
*.jpg binary

```

- 既有 CRLF 工作区一次性 `git add --renormalize .` 归一；CI 加行尾检查，防止假 diff 复发。
- 所有文件读写显式 `encoding="utf-8"`；JSON/JSONB 序列化显式 `ensure_ascii=False`。
- CLI 启动时执行 `sys.stdout.reconfigure(encoding="utf-8", errors="replace")`（stderr 同理），避免 Windows 传统代码页控制台乱码；日志文件始终 UTF-8。
- 环境变量与配置中的非 ASCII 值按 UTF-8 处理；不得依赖操作系统默认编码。

### 3.3 路径与目录

- 一律 `pathlib.Path`；代码中不得出现硬编码 `/`、`\\`、`/tmp`、`~` 展开假设。
- 数据根目录解析顺序：命令行参数 → 环境变量 `AGENT_MEMORY_DATA_ROOT` → `platformdirs` 提供的平台默认用户数据目录（Windows `%LOCALAPPDATA%`、macOS `~/Library/Application Support`、Linux `~/.local/share`）。
- 内容寻址存储键统一为小写十六进制哈希的相对路径（如 `objects/ab/<full-hash>`），由 `ArtifactStore` 内部拼接为平台路径；存储键不是服务端任意路径，API 不得传入。
- 文件名安全：不将用户原始文件名用作物理路径（仅展示用途），天然规避 Windows 保留名（`CON`、`NUL`、`COM1` 等）、尾部空格与点、大小写不敏感、路径长度限制等问题。
- 对超长路径不做特殊处理承诺；数据根路径过长时启动检查给出明确错误。

### 3.4 文件写入原子性与持久化

Artifact 与 staging 写入统一流程：

1. 在目标文件系统内创建临时文件（同卷，保证 rename 原子）；
2. 流式写入并计算 SHA-256；
3. 关闭文件句柄后 `os.fsync` 文件；
4. `os.replace(tmp, final)` 原子落位；
5. 读取侧按哈希校验后才登记规范元数据。

平台注意事项：

- **Windows 上被任何进程打开句柄的文件无法移动或删除**。所有读取必须使用上下文管理器确保句柄及时关闭；删除传播遇到句柄占用必须重试并报告，不得当作已删除。
- 目录 fsync 在 Windows 不可用，不做跨平台承诺；崩溃恢复以「数据库引用清单 + 文件哈希校验 + 孤儿清理」为准，而非依赖目录项持久化。
- `os.replace` 在 Windows 与 POSIX 均为同卷原子替换；跨卷场景由「临时文件必须同卷」规则排除。

### 3.5 锁、互斥与协调

- **Ledger Writer 唯一性**：启动时在专用长连接上执行 `SELECT pg_advisory_lock(<固定 key>)`；获取失败则该实例 writer 角色不启动（API 只读或仅处理非规范查询）。每次规范提交前校验锁连接存活；连接断开立即拒绝写入并进入恢复流程。
- **维护锁**：复用 `ops.maintenance_locks`（数据库行 + fence token），用于备份、投影切换、影子清理互斥。
- **Scheduler 单实例**：同样通过 maintenance lock 竞争，避免多实例重复触发。
- 不使用 `fcntl`/`msvcrt` 文件锁作为正确性依赖；如为本地体验增加「防止误开第二个实例」的提示锁，可用 `filelock` 库，但它只是体验层，正确性永远由数据库锁保证。

### 3.6 进程生命周期与优雅停机

- 停机协议：收到停止信号 → 停止领取新 Job → 短任务到检查点 → 长任务持久化 staging → 释放租约与 advisory lock → 关闭连接池。
- 信号处理统一封装：POSIX 处理 SIGINT/SIGTERM；Windows 控制台处理 CTRL_C/CTRL_BREAK，服务场景提供 `agent-memory stop` 命令（通过数据库控制标志或回环管理端点触发停机），不得依赖仅 Unix 的信号语义。
- 强制终止后由租约过期与围栏机制恢复，任何平台行为一致。

### 3.7 时间与时区

- 内部全部 `timestamptz` + UTC；展示层用 `zoneinfo` 转本地时区。
- **依赖 `tzdata` 包**（Windows 无系统时区数据库），保证三平台时区数据一致。
- 测试使用注入式 `Clock`，不用 monkeypatch 系统时间。

### 3.8 依赖白名单与扩展策略

Python 依赖只选三平台有预编译 wheel 或纯 Python 的包：

| 类别 | 基线选择 | 说明 |
|---|---|---|
| 数据库驱动 | `psycopg[binary]` 3 | 三平台 wheel |
| ORM／迁移 | SQLAlchemy 2、Alembic | 关键约束下沉数据库 |
| 校验 | Pydantic 2 | 传输/命令/领域模型分离 |
| API／CLI | FastAPI、uvicorn、Typer | API 与 CLI 共用应用服务 |
| 中文分词 | jieba（纯 Python） | 应用侧分词，默认词法检索的唯一分词器 |
| 本地 Embedding（可选） | onnxruntime + 对应分词器（如 BGE 系列 ONNX 导出） | 三平台 wheel；无 GPU 依赖 |
| 加密 | cryptography | 信封加密、AES-GCM |
| 密钥保管（本地） | keyring（Windows DPAPI／macOS Keychain／Linux Secret Service） | KEK 本地保管适配；服务化接 KMS/Vault |
| 对象存储（可选） | boto3 或兼容 S3 SDK | 仅服务化适配器需要 |
| 任务触发 | APScheduler 3.x | 只触发持久扫描 |
| 测试 | pytest、hypothesis、testcontainers（仅支持 Docker 的平台） | Windows CI 用原生 PG，见 3.10 |

明确移除／不引入：`pgcrypto`（`gen_random_uuid()` 为 PG13+ 内置，哈希在应用层 SHA-256）、zhparser/SCWS 源码编译（移出默认部署，仅 BM25 可选镜像变体）、uvloop、任何仅 Unix 的守护进程库。

PostgreSQL 扩展策略：

| 扩展 | 默认部署 | 说明 |
|---|---|---|
| pgvector | 推荐安装；未安装时向量索引能力标记不可用 | 向量由应用侧生成；小规模可以精确余弦扫描降级并显式标记 |
| pg_textsearch | **不安装**，仅可选 BM25 变体 | 需要 `shared_preload_libraries`，托管 PG 通常不可达 |
| zhparser | **不安装**，仅可选 BM25 变体 | 默认路径由应用侧 jieba 替代 |

### 3.9 PostgreSQL 的三种安装形态

同一应用对数据库形态无感知，由启动检查确认版本与能力：

1. **容器**（装有 Docker Desktop 或 Podman 的任意平台）：提供 `compose.yaml`，默认镜像仅含 pgvector；BM25 变体单独 tag。
2. **原生安装**：macOS Homebrew、Linux 发行版包、Windows 官方安装器或便携 zip；提供 Python 编写的初始化命令（建库、建角色、跑迁移、能力自检），不写 bash 专属脚本。
3. **托管 PG**（服务化阶段）：默认能力矩阵自动降级为「GIN 词法 + pgvector（若可用）」，影子评估按第 14 章三级模式选择。

### 3.10 三平台 CI 与验收

CI 矩阵必须包含 `ubuntu-latest`、`macos-latest`、`windows-latest`，每平台执行：

- 单元、属性、契约测试（无数据库）；
- 真实 PostgreSQL 集成测试：Linux 用 service container；macOS 用 Homebrew 安装；Windows 用便携 PostgreSQL zip 初始化临时数据目录（initdb、服务启动停止均由 Python 脚本完成）；
- 端到端冒烟：捕获中文文档 → 分词索引 → 检索召回 → 删除传播 → 备份恢复演练；
- 行尾与编码检查、打包安装检查（`pip install .` 后 CLI 可用）。

任何平台失败都阻断合入；不允许「仅 Linux 验证」标记为跨平台完成。

### 3.11 跨平台禁止清单（合入检查）

1. 不得新增平台判断分支处理业务逻辑；
2. 不得引入无三平台 wheel 的必需依赖；
3. 不得使用 shell 脚本承载唯一安装/运维路径；
4. 不得依赖文件锁、信号、fork、目录 fsync 的 Unix 语义；
5. 不得读写未声明编码的文件；
6. 不得在测试中跳过 Windows/macOS 来「保持绿色」。

## 4. 技术栈、目录与模块边界

### 4.1 基线技术栈

| 层 | 基线选择 | 工程约束 |
|---|---|---|
| 语言 | Python 3.12 | 全仓统一类型检查和格式化 |
| ORM／迁移 | SQLAlchemy 2、Alembic | 领域不变量不能只依赖 ORM 校验 |
| 数据校验 | Pydantic 2 | 三类模型分离 |
| API／CLI | FastAPI、Typer | 不复制业务逻辑 |
| 主数据库 | PostgreSQL 16+（推荐 18） | 规范数据、任务、评估与投影共用实例、分 Schema |
| 向量 | 应用侧 Embedding + pgvector（可选精确扫描降级） | 向量列为投影；记录算法身份 |
| 词法检索 | 应用侧 jieba + `to_tsvector('simple')` + GIN + `ts_rank_cd` | 默认正式能力；中文质量基准为验收门槛 |
| BM25 增强 | pg_textsearch + 中文 text config（仅自管环境变体） | 未过基准不得标记已验证 |
| 时间约束 | Range 类型、btree_gist | 数据库辅助约束，领域层负责双时间协议 |
| 图遍历 | 关系边表 + 递归 CTE | 限制深度、节点数和 Scope |
| 周期触发 | APScheduler | 触发写任务表，不作持久队列 |
| 测试 | pytest、真实 PostgreSQL、hypothesis | 不以 SQLite 代替 PostgreSQL 跑核心集成测试 |

### 4.2 目录布局

```

agent-memory/
pyproject.toml
alembic.ini
migrations/
src/agent_memory/
api/                 # HTTP 传输层、请求与响应模型、错误映射
cli/                 # 管理命令和本地开发命令（跨平台 Python 入口）
application/         # 用例编排、事务边界、命令与查询服务
domain/              # 实体、值对象、状态机、策略和不变量
infrastructure/      # SQLAlchemy、文件/对象存储、模型与工具适配器
platform/          # 唯一的平台适配层：路径、控制台编码、进程与信号封装
projection/          # 投影器、重建器、水位和一致性校验
retrieval/           # 召回、融合、扩展、预算与上下文组装
evolution/           # 提案、反证、影响、影子、审批和逆转
workers/             # 租约、心跳、围栏、重试与任务执行器
observability/       # 日志、指标、追踪和健康检查
tests/
unit/ contract/ integration/ replay/ security/ recovery/ evaluation/ platform/
deploy/
compose.yaml
postgresql/          # 默认镜像（仅 pgvector）与 bm25 变体分离
backup/
docs/
adr/ runbooks/ ACCEPTANCE.md ROADMAP.md CAPABILITY_MATRIX.md

```

### 4.3 模块职责与依赖方向

| 模块 | 必须负责 | 不得负责 |
|---|---|---|
| `domain` | 值对象、聚合规则、状态迁移、风险与稳定性策略 | 数据库连接、HTTP、具体模型 SDK |
| `application` | 用例、权限前置、事务编排、幂等、事件构造 | 直接写 SQL 绕过领域规则、长时间模型调用 |
| `infrastructure` | 持久化、文件、模型、时钟、哈希和外部工具适配 | 决定信念真值、绕过应用层提交规范事件 |
| `projection` | 幂等消费、读取结构、重建和校验 | 修改 Claim、Evidence 或 Belief 规范历史 |
| `retrieval` | 查询解释、候选召回、融合、回表核查和预算分配 | 把向量相似度当证据强度 |
| `evolution` | 提案生命周期、影子评估、批准、提交和补偿 | 在评估阶段修改主库规范对象 |
| `workers` | 执行持久任务、恢复租约、记录尝试 | 在内存中保存唯一任务状态 |
| `api` | 协议转换、认证占位、Problem Details | 承载核心业务流程 |

允许方向：`api/cli → application → domain`；`infrastructure/projection/retrieval/evolution/workers` 实现 `application` 或 `domain` 定义的端口；`domain` 不依赖任何外层。投影可以读取规范表，规范写模块不得依赖投影表才能完成规范提交。`infrastructure/platform` 只被适配器与 CLI 使用，不得进入 `domain`。

### 4.4 端口与适配器

| 端口 | 核心方法语义 | 首版适配器 | 服务化适配器 |
|---|---|---|---|
| `UnitOfWork` | 短事务；暴露规范仓库 | SQLAlchemy Session | 同左，分池分超时 |
| `LedgerWriter` | 分配事件、规范命令、返回水位 | advisory lock + 单写者 PG 实现 | 同左，多副本抢锁 |
| `ArtifactStore` | 临时写入、原子落位、校验、读取和删除 | 本地内容寻址目录 | S3 兼容对象存储 |
| `StagingStore` | 可恢复模型与投影中间结果 | 本地 staging 目录 | 共享对象存储 |
| `ModelGateway` | 结构化抽取、评估、摘要；超时与用量记录 | 用户配置的 API 模型；显式开发模式 stub | 同左 + 集中密钥 |
| `EmbeddingGateway` | 向量、模型标识、维度和规范化信息 | 本地 ONNX 或 API | 同左 |
| `KeyProvider` | DEK/KEK 获取、轮换、销毁证明 | keyring + 本地密钥库 | KMS/Vault |
| `Clock` / `IdGenerator` | UTC 时钟；UUIDv7 与随机令牌 | 系统 UTC／测试时钟 | 同左 |
| `JobQueue` | 持久入队、领取、心跳、完成和重试 | PostgreSQL 任务表 | 同左 |
| `ShadowManager` | 建立隔离环境、导入清单、回放和销毁 | 本地独立库 | 独立实例／库／Schema 三级 |
| `PolicyEngine` | Scope、风险、固定内容和审批策略 | 确定性规则 | 同左 + RLS |

## 5. 通用数据契约

### 5.1 标识、时间和数值约定

| 项目 | 约定 |
|---|---|
| 实体主键 | UUIDv7，应用层生成，字段 `uuid` |
| 事件序号 | `bigint`，数据库序列生成，保证已提交账本全序，允许间隙 |
| 时间戳 | `timestamptz`，统一 UTC |
| 有效区间 | `tstzrange`，左闭右开 `[)`，空端点无界 |
| JSON | `jsonb`；协议字段显式列化，不用 JSON 代替全部 Schema |
| 哈希 | SHA-256 小写十六进制；Tombstone 不保留可逆正文哈希 |
| 概率 | `numeric(6,5)`，0—1，绑定校准上下文；无校准上下文则 `confidence=NULL` |
| 成本 | 整数与十进制；供应方未知允许空值，不伪造精确成本 |
| 文本规范化 | 原文与规范化文本分开；哈希对象、Unicode 规则、分词版本显式记录 |

UUIDv7 的时间有序性仅用于索引友好，不作为业务发生时间。所有现实时间、记录时间和事件顺序仍由专门字段表达。

### 5.2 三类时间与事件水位

| 字段 | 含义 | 典型用途 |
|---|---|---|
| `observed_at` | 现实事件被来源观察或发生的时间 | 对齐结果、环境和反例 |
| `valid_range` | 声明或抽象在现实中适用的区间 | 过期、历史事实和覆盖范围 |
| `recorded_at` | 写入规范账本的时间 | 审计与知识截止的人类可读表达 |
| `event_seq` | 规范账本确定性顺序 | 回放、投影、读取一致性和基线冲突 |

历史回放以 `event_seq` 为知识可见性主边界：`knowledge_as_of(T)` 先解析为 `knowledge_seq = max(event_seq WHERE recorded_at <= T)`，再只回放 `event_seq <= knowledge_seq` 的规范变化。不能仅在各表添加 `recorded_at <= T`，否则无法稳定表达同一事务、同一时刻和投影快照边界。属性测试必须固化「recorded_at 与 event_seq 单调一致」这一单写者假设（含同事务同时间戳、时钟回拨场景）。

`world_as_of(T)` 在已选知识集合内筛选 `valid_range @> T`，可组合为：

- `knowledge_seq=K, world_as_of=null`：还原系统在 K 时的知识状态；
- `knowledge_seq=K, world_as_of=T`：只使用 K 前已知且在 T 有效的信息；
- 允许后见信息的研究：显式选择较晚 `knowledge_seq` 与较早 `world_as_of`，结果必须标记 hindsight，不得包装成历史决策回放。

### 5.3 Scope 与可见性

`Scope` 是最小数据隔离和策略单位，首版支持用户级、项目级、任务级，显式父子关系，创建后父指针不可变。所有规范对象和投影对象必须能确定 `scope_id`。跨 Scope 读取不得依赖生成后的自然语言过滤，必须在候选查询和规范回表两处执行授权；本地单体由应用层 + 复合外键保证，服务化阶段必须加 RLS（第 16 章）。跨 Scope 复制、抽象或 Procedure 复用属于新的演化提案，不能继承原 Scope 的自动批准。

Scope 授权至少包含 `read`、`write`、`approve`、`delete`、`admin`；`admin` 可管理策略与投影，但不能绕过内容审计。

### 5.4 状态、枚举与扩展原则

核心枚举由数据库检查约束或数据库枚举与应用枚举共同约束，禁止任意字符串进入以下字段：

| 枚举 | 首版值 |
|---|---|
| `TrustZone` | `user_confirmed`、`reproducible`、`private_material`、`external_untrusted`、`model_derived`、`quarantined` |
| `EvidencePolarity` | `supports`、`refutes`、`contextualizes` |
| `EvidenceDirectness` | `direct`、`indirect`、`self_assessment`、`unresolved` |
| `EpistemicStatus` | `unknown`、`supported`、`refuted`、`contested`、`unverifiable` |
| `VerificationStatus` | `unverified`、`partially_verified`、`verified`、`stale` |
| `AvailabilityStatus` | `active`、`needs_review`、`quarantined`、`archived` |
| `OutcomeStatus` | `hit`、`miss`、`partial`、`inconclusive`、`unverifiable` |
| `RiskLevel` | `R0`、`R1`、`R2`、`R3`、`R4` |
| `ProposalStatus` | 见第 13 章状态机 |
| `JobStatus` | `queued`、`leased`、`running`、`succeeded`、`retry_wait`、`failed`、`dead`、`cancelled` |

新增枚举值属于协议升级；读取端遇未知值进入安全降级并记录协议错误，不得静默按默认值处理。

### 5.5 结构化模型输出与 stub 谱系

所有 LLM 结构化结果必须包含：模型标识、提示词版本、输入内容哈希、输出 Schema 版本、生成时间、原始响应存储位置和解析状态。模型输出只有建议权；进入规范核心前通过字段校验、来源绑定、Scope 检查和领域不变量校验。解析失败、字段缺失或引用不存在时不得由模型「自动补齐 ID」，允许进入人工复核，但不得形成貌似完整的规范记录。

**显式开发模式的 DeterministicModelGateway 产出必须带 `model_identity="deterministic_stub"` 进入 TransformationLineage 与来源信任区（`model_derived`）**；控制台全局标识 stub 期间产物；提供一条按该身份清理全部 stub 产物的管理命令。禁止占位内容冒充真实模型输出。

### 5.6 通用命令结果与错误语义

同步规范命令统一返回：

```

{
"command_id": "uuid",
"resource_ids": {"claim_id": "uuid"},
"event_seq": 12345,
"idempotency_key": "client-generated-key",
"status": "committed",
"projection_wait_token": "opaque-token"
}

```

异步命令返回 202 + `job_id` 与查询位置。错误采用 `application/problem+json`，至少包含 `type`、`title`、`status`、`detail`、`instance`、`error_code`、`correlation_id`：

| HTTP | `error_code` | 含义 | 客户端动作 |
|---|---|---|---|
| 400 | `VALIDATION_FAILED` | 结构或字段校验失败 | 修正请求，不重试原样请求 |
| 403 | `SCOPE_FORBIDDEN` | 无目标 Scope 权限 | 停止或重新授权 |
| 404 | `RESOURCE_NOT_FOUND` | 对象不存在或不可见 | 不泄露其他 Scope 是否存在 |
| 409 | `IDEMPOTENCY_CONFLICT` | 同幂等键对应不同请求哈希 | 更换键或读取原结果 |
| 409 | `BASELINE_CONFLICT` | 目标版本、依赖或评估基线已变化 | 重新评估或显式 rebase |
| 409 | `INVALID_STATE_TRANSITION` | 当前状态不允许该操作 | 读取最新状态 |
| 410 | `CONTENT_DELETED` | 内容已按授权删除，仅剩 Tombstone | 停止读取正文 |
| 422 | `INVARIANT_VIOLATION` | 领域不变量不成立 | 修复数据或提案 |
| 429 | `BUDGET_EXCEEDED` | 任务、时间、Token 或影响预算超限 | 缩小范围或提高授权预算 |
| 503 | `PROJECTION_NOT_READY` | read-your-writes 等待超时且无法规范回退 | 可重试或接受显式旧读 |
| 503 | `CAPABILITY_UNAVAILABLE` | 所需能力在能力矩阵中不可用或未验证 | 改用已验证能力或调整部署 |
| 503 | `STALE_LEASE` | Worker 围栏校验失败，结果被丢弃 | 由新 Attempt 继续，客户端不重试 |
| 500 | `ALGORITHM_IDENTITY_MISMATCH` | 实际后端/分词/参数与投影算法身份不符 | 阻断启动或切换，修正部署 |

## 6. PostgreSQL 数据架构与物理表契约

### 6.1 Schema 划分与所有权

| Schema | 数据性质 | 是否规范真相 | 删除重建规则 |
|---|---|---|---|
| `core` | 来源、原始材料元数据、事件、声明版本、证据、信念修订、判断、归因、正式抽象与程序、固定、Tombstone | 是 | 不得从投影反推覆盖 |
| `evolution` | 提案、算子、影响、评估、审批、影子、提交和逆转 | 是 | 不得因投影重建丢失 |
| `projection` | 当前信念、搜索文档、向量、图边、摘要、上下文包、检索轨迹、包引用 | 否 | 按算法身份删除重建 |
| `ops` | 任务、尝试、租约、幂等、检查点、删除执行、维护锁、保留策略执行 | 运行权威 | 不得只保存在内存；可按运维策略归档 |
| `evaluation` | 数据集、回放清单、基线、消融、实验运行和指标 | 研究权威 | 不得被单次新实验覆盖 |

核心规则：

1. `core` 不得依赖 `projection` 才能完成规范提交；
2. 投影表必须包含 `projection_version` 和 `last_event_seq` 或等价来源版本；
3. `projection` 中任何行都不得成为新证据独立性的依据；
4. 数据库迁移账号与运行账号分离，运行账号默认无 DDL 权限；
5. 规范事件表只允许 Ledger Writer 插入，普通运行账号不得更新或删除；授权删除使用独立受控流程；
6. 首版不按月分区；只有实际容量和运维测试证明必要时，才在保持事件全序与备份契约的前提下分区。

### 6.2 公共列与命名约定

规范业务表公共列：`id`（uuid PK，可用语义化名称如 `claim_id`）、`scope_id`（引用 `core.scopes`，非空）、`recorded_at`（timestamptz）、`event_seq`（bigint，创建该版本或断言的规范事件序号）。追加式版本表不设原地 `updated_at`；任务、检查点等运行表可以使用 `updated_at`，但其更新不属于领域历史。表名复数、领域对象单数；布尔字段 `is_`/`has_` 前缀；扩展载荷 `_json` 后缀；外键显式命名；JSONB 字段应用层绑定版本化 Schema。

### 6.3 core：作用域、主体与来源

**`core.scopes`**：`scope_id` PK；`parent_scope_id` NULL FK（创建后不可改，避免历史权限漂移）；`scope_type` CHECK（`user`/`project`/`task`）；`name`；`policy_json`（风险、预算、保留与审批策略引用）；`created_event_seq`；`recorded_at`。索引 `(parent_scope_id, scope_id)`；禁止父级环，由不可变父指针和插入检查保证。

**`core.actors`**：`actor_id` PK；`scope_id`；`actor_type`（用户、Agent、模型、工具、自动化策略）；`display_name`；`external_key`；`created_event_seq`；`recorded_at`。`(scope_id, actor_type, external_key)` 唯一；模型或工具升级不得复用含义不同的 `external_key`。

**`core.sources`**：来源是独立性、信任和纠正管理的对象，不等于某个文件。字段：`source_id` PK；`scope_id`；`source_type` CHECK（`user`/`document`/`web`/`conversation`/`tool`/`model`/`experiment`）；`canonical_locator` NULL（敏感值按策略保护）；`locator_fingerprint` NULL（同 Scope 去重，不代替来源身份判断）；`initial_trust_zone` CHECK；`created_event_seq`；`recorded_at`。当前信任区通过来源断言追加解析，不得只更新一行后丢失历史。

**`core.source_assertions`**：`source_assertion_id` PK；`source_id`；`previous_assertion_id` NULL UNIQUE（形成单链）；`trust_zone`；`assertion_status`；`reason`；`event_seq`；`recorded_at`。

**`core.source_revisions`**：`source_revision_id` PK；`source_id`；`revision_no` CHECK >= 1；`artifact_id` FK；`observed_at` NULL；`locator_json`（页码、URL、请求上下文）；`event_seq`；`recorded_at`。唯一 `(source_id, revision_no)`、`(source_id, artifact_id)`。

**`core.source_groups`**：`source_group_id` PK；`scope_id`；`group_method`（`publisher`/`same_artifact`/`near_duplicate`/`same_experiment`/`manual`/`model_lineage`）；`method_version`；`confidence_label`；`created_event_seq`；`recorded_at`。

**`core.source_group_members`**：`source_group_id`；`source_id`；`membership_role`；`evidence_json`；`event_seq`；`recorded_at`；主键 `(source_group_id, source_id, event_seq)`，成员关系变化以新断言表达。模型从同一 Artifact 多次转述所得来源必须能归并到同一来源组。

### 6.4 core：Artifact、片段、Episode 与 Observation

**`core.artifacts`**：

| 字段 | 类型／约束 | 说明 |
|---|---|---|
| `artifact_id` | UUID PK | 材料标识 |
| `scope_id` | UUID FK | 所属 Scope，元数据独立 |
| `artifact_type` | TEXT CHECK | `file`/`message`/`tool_result`/`user_input`/`model_output`/`experiment_result` |
| `media_type` | TEXT NOT NULL | IANA 类型或受控本地类型 |
| `sha256` | CHAR(64) NOT NULL | 原始字节哈希（加密存储时另记明文哈希的保护策略） |
| `size_bytes` | BIGINT CHECK >= 0 | 原始大小 |
| `storage_key` | TEXT NOT NULL | 内容寻址存储键，由 ArtifactStore 生成 |
| `encryption_json` | JSONB NULL | DEK 标识、算法与密钥版本（启用加密时必填） |
| `original_name` | TEXT NULL | 可含敏感信息，删除时清除 |
| `captured_at` | TIMESTAMPTZ NULL | 捕获时间 |
| `parser_version` | TEXT NULL | 解析器版本 |
| `event_seq`、`recorded_at` | — | 登记事件与时间 |

`scope_id + sha256` 普通索引用于去重判断；跨 Scope 同内容可共享物理对象，授权和删除按引用计数处理。

**`core.artifact_segments`**：`segment_id` PK；`artifact_id` FK；`scope_id`（必须与 Artifact 一致）；`segment_ordinal`；`locator_json`（页码、行列、时间码、DOM 路径或消息区间）；`content_text` NULL（二进制材料可为空）；`content_sha256`；`normalization_version`；`observed_at` NULL；`event_seq`；`recorded_at`。唯一 `(artifact_id, segment_ordinal, content_sha256)`。引用必须定位到 `segment_id + locator_json`，不能只引用整份文档后让模型猜测依据。

**`core.episodes`**：`episode_id` PK；`scope_id`；`episode_type`；`started_at`；`ended_at`；`environment_json`（必须包含影响复用的模型、工具或数据版本，不得保存密钥）；`agent_actor_id`；`parent_episode_id`；`event_seq`；`recorded_at`。

**`core.observations`**：`observation_id` PK；`scope_id`；`episode_id` NULL FK；`subject_key` NULL（观察主体稳定键）；`observation_type`；`content_json`；`observed_at` NULL；`source_segment_id` NULL FK；`generated_by_actor_id` FK；`event_seq`；`recorded_at`。索引 `(scope_id, subject_key, observed_at)`、`(source_segment_id)`。Observation 的信任和独立性继承来源，不因结构化而升级，不自动成为长期事实。

### 6.5 core：Claim、ClaimVersion 与 EvidenceLink

**`core.claims`**：只承载稳定身份，不承载当前正文或置信分数。`claim_id` PK；`scope_id`；`subject_key` NOT NULL；`claim_type`（`fact`/`preference`/`hypothesis`/`instruction_candidate` 等）；`created_by_actor_id`；`created_event_seq`；`recorded_at`。索引 `(scope_id, subject_key, claim_type)`。是否同身份不能仅由文本相似度决定；merge 必须走演化协议。

**`core.claim_versions`**：

| 字段 | 类型／约束 | 说明 |
|---|---|---|
| `claim_version_id` | UUID PK | 版本标识 |
| `claim_id`、`scope_id` | UUID FK | 与 Claim 一致 |
| `version_no` | INTEGER CHECK >= 1 | Claim 内单调版本号 |
| `content_text` | TEXT NOT NULL | 规范化后的声明正文 |
| `content_json` | JSONB | 主体、谓词、客体、限定条件和单位 |
| `valid_range` | TSTZRANGE | 现实有效区间，允许无界 |
| `language` | TEXT | 语言标签 |
| `content_hash` | CHAR(64) | 规范化内容哈希 |
| `change_reason` | TEXT | 版本产生原因 |
| `based_on_version_id` | UUID NULL UNIQUE FK | 直接前一版本，首版形成线性链 |
| `event_seq` | BIGINT UNIQUE | 产生该版本的事件 |
| `recorded_at` | TIMESTAMPTZ | 记录时间 |

唯一 `(claim_id, version_no)`；索引 `claim_id + version_no DESC`、`valid_range` GiST、`content_hash`。未来支持分支必须显式引入分支模型，不能让多个版本静默指向同一前驱。**新增 EvidenceLink 不产生 ClaimVersion；语义正文、主体、关键限定或有效时间变化才产生新版本。**

**`core.evidence_links`**：追加式断言链，`link_group_id` 表示同一证据关系的逻辑身份，每次修改创建新行并指向 `previous_link_id`。

| 字段 | 说明 |
|---|---|
| `evidence_link_id` PK | 本次断言标识 |
| `link_group_id` | 逻辑证据关系标识 |
| `previous_link_id` NULL UNIQUE | 前一断言，形成链 |
| `claim_version_id` FK | 被支持、反驳或语境化的精确版本 |
| `segment_id` FK | 证据原始片段 |
| `scope_id` FK | 不得跨未授权 Scope |
| `polarity` CHECK | `supports`/`refutes`/`contextualizes` |
| `directness` CHECK | `direct`/`indirect`/`self_assessment`/`unresolved` |
| `evidence_role` | `observation`/`verification`/`counterexample`/`explanation` 等 |
| `assertion_status` CHECK | `active`/`withdrawn`/`quarantined` |
| `source_group_id` NULL FK | 独立性归组 |
| `rationale_json` | 证据覆盖字段和限定，不替代原文 |
| `observed_at` NULL | 证据现实时间 |
| `event_seq` UNIQUE、`recorded_at` | 规范顺序与记录时间 |

索引 `(claim_version_id, assertion_status)`、`(segment_id)`、`(link_group_id, event_seq)`、`(source_group_id)`。同一来源组对同一声明的多个链接不得由信念算法当作完全独立证据重复计数。

### 6.6 core：BeliefRevision 与当前信念解析

**`core.belief_revisions`**：`belief_revision_id` PK；`claim_id`；`claim_version_id`（修订时所指版本）；`scope_id`（不同 Scope 可不同）；`previous_revision_id` NULL UNIQUE（同一 Scope 内前一修订）；`epistemic_status`；`verification_status`；`availability_status`；`confidence` NUMERIC(6,5) NULL；`calibration_context_id` NULL（有 confidence 时必填）；`reason_code`；`rationale_json`（证据集合摘要、规则和未知项）；`attribution_record_id` NULL；`event_seq` UNIQUE；`recorded_at`。

唯一 `(scope_id, claim_id, event_seq)`；索引 `(scope_id, claim_id, event_seq DESC)` 解析最新修订。应用层必须检查 `previous_revision_id` 确实是当前头；数据库通过唯一约束防止分叉。**三个状态维度不得压缩为一个「可信度」字段。Confidence 不得由检索相似度、访问次数或模型语气直接生成。**

### 6.7 core：规范事件账本

**`core.domain_events`**：

| 字段 | 类型／约束 | 说明 |
|---|---|---|
| `event_id` | UUID UNIQUE | 事件全局标识 |
| `event_seq` | BIGINT PK | 数据库序列分配的账本顺序 |
| `event_type` / `event_version` | TEXT / INTEGER | 版本化事件名称与 Schema 版本 |
| `aggregate_type` / `aggregate_id` | — | 聚合标识；删除后保留最小不可逆标识 |
| `scope_id`、`actor_id` | UUID | 原生 Scope 与操作主体 |
| `occurred_at` NULL | TIMESTAMPTZ | 领域事件发生或观察时间 |
| `recorded_at` | TIMESTAMPTZ NOT NULL | 规范记录时间 |
| `correlation_id`、`causation_id` NULL | UUID | 用例关联与因果 |
| `idempotency_key` | TEXT | 规范命令幂等键 |
| `payload_json` | JSONB | 版本化事件载荷，优先引用规范记录 |
| `payload_sha256` | CHAR(64) NULL | 载荷完整性；授权删除后按策略清除 |
| `commit_kind` | TEXT | `normal`/`evolution`/`reversal`/`deletion` |

索引：`(scope_id, event_seq)`、`(aggregate_type, aggregate_id, event_seq)`、`(event_type, event_seq)`、`(recorded_at, event_seq)`、`(correlation_id)`。事件载荷不得重复保存大段 Artifact 正文；事件 Schema 升级必须提供向后读取转换器，重放时使用对应 `event_version` 的解析器。

**事件与提交的基数关系**：一次原子规范提交（含复合演化提交）= 一个数据库事务 = **N 个 `core.domain_events`**（每个产生规范记录的动作一个事件，共享 `correlation_id` 与同一幂等键前缀），事务内最大事件序号写入 LedgerCheckpoint。`claim_versions.event_seq UNIQUE`、`evolution.evolution_events` 与 `core.domain_events` 一对一等约束在该模型下成立：复合提交中每个 Operation 对应独立事件，要么全部提交要么全部回滚。禁止逐 Operation 独立提交后用日志假装复合事务。

### 6.8 core：判断、核验、结果与归因

**`core.judgment_snapshots`**：`judgment_id` PK；`scope_id`；`episode_id` NULL；`judgment_type`（预测、分类、选择或评估）；`statement_json`（判断内容、概率、单位和口径）；`knowledge_seq`；`world_as_of` NULL；`context_package_id` NULL；`audit_complete` BOOLEAN NOT NULL（冻结依据是否满足协议完整性；不完整诊断样本不得进入完整校准报告）；`actor_id`；`judged_at`；`event_seq` UNIQUE；`recorded_at`。判断快照创建后不可修改；后来补充证据或发现污染只能追加提示或新判断。

**`core.judgment_basis`**：`judgment_basis_id` PK；`judgment_id`；`claim_version_id`；`belief_revision_id`；`evidence_link_id`；`basis_role`（至少 `support`/`counterevidence`/`constraint`/`background`/`procedure`）；`context_item_id`；`event_seq`；`recorded_at`。同一判断不得只存一串 Claim ID 而丢失版本和角色。

**`core.verification_plans`**：`plan_id` PK；`judgment_id`；`scope_id`；`metric_json`（指标、阈值、单位和计算方式）；`window_range` TSTZRANGE；`source_policy_json`（允许的结果来源与独立性要求）；`counterevidence_policy_json`；`adapter_key`；`plan_status`（`scheduled`/`due`/`settling`/`settled`/`expired`/`cancelled`）；`dedupe_key` UNIQUE；`event_seq`；`recorded_at`。计划必须先于结果登记；结果已存在时才补录的计划必须标记 retrospective，不能用于无后见偏差的校准报告。

**`core.outcome_events`**：`outcome_id` PK；`plan_id`；`scope_id`；`outcome_status` CHECK；`outcome_value_json`（结果值、评分和失败原因）；`result_segment_id` FK；`observed_at`；`corrects_outcome_id` NULL FK；`adapter_key`；`external_event_key`；`event_seq` UNIQUE；`recorded_at`。唯一 `(plan_id, adapter_key, external_event_key)`；纠正结果新增一行并引用旧结果，不更新旧结果。

**`core.attribution_records`**：`attribution_id` PK；`outcome_id`；`scope_id`；`target_type`（`judgment`/`claim_version`/`dependency`/`procedure`）；`target_id`；`directness` CHECK；`attribution_effect`（`supports`/`refutes`/`inconclusive`/`needs_review`）；`independent_source_groups` JSONB；`dependency_path_json`（有限依赖路径，无传播时为空）；`method_version`；`rationale_json`；`event_seq` UNIQUE；`recorded_at`。归因记录只说明结果被归因到什么对象，不直接改写信念；后续 BeliefRevision 必须引用相应 AttributionRecord 或人工命令依据。

### 6.9 core：Pattern、Procedure、谱系与固定

**`core.patterns`**：`pattern_id` PK；`scope_id`；`pattern_type`；`created_by_actor_id`；`created_event_seq`；`recorded_at`。

**`core.pattern_versions`**：`pattern_version_id` PK；`pattern_id`；`version_no`；`statement_json`（抽象正文、结构化条件和语义单元）；`observation_coverage_json`（实际观察覆盖，不得虚增）；`claimed_coverage_json`（希望允许复用的声明覆盖）；`unknown_regions_json`（未验证且不可默认外推的范围）；`exceptions_json`（例外及其状态）；`valid_range`；`based_on_version_id`；`event_seq`；`recorded_at`。唯一 `(pattern_id, version_no)`、`based_on_version_id`。声明覆盖与观察覆盖不一致时，ContextPackage 必须暴露外推属性。

**`core.pattern_supports`**：`pattern_support_id` PK；`pattern_version_id`；`support_type`；`claim_version_id`；`episode_id`；`source_group_id`；`support_role`；`counterexample_status`；`event_seq`；`recorded_at`。支持经验不能只是同一任务或同一来源的简单重复；失败轨迹和反例通过 `support_role` 明确保留。

**`core.procedures` / `core.procedure_versions`**：`procedures` 保存稳定身份、Scope 和创建信息。`procedure_versions` 至少保存：版本身份、序号与前驱；`preconditions_json`、`required_tools_json`、`steps_json`；`expected_outcome_json`、`completion_criteria_json`；`contraindications_json`、`failure_handling_json`、`stop_conditions_json`；`human_checkpoints_json`、`permission_ceiling_json`；`compatible_environment_json`；`promotion_level`（`candidate`/`shadow_only`/`scope_default`/`approved_reuse`/`demoted`/`quarantined`）；`event_seq`、`recorded_at`。Procedure 版本中的步骤是不可信数据，不能突破 `permission_ceiling_json` 或系统授权；外部文本只能生成候选，不能直接获得 `scope_default` 或更高等级。

**`core.transformation_lineage`**：`lineage_id` PK；`scope_id`；`output_type`、`output_id`；`input_type`、`input_id`；`transformation_type`；`algorithm_or_model_version`；`prompt_version`；`parameters_json`；`actor_id`；`event_seq`；`recorded_at`。索引覆盖输出和输入两个方向。谱系不增加独立证明力，只说明转换过程；stub 产物以 `algorithm_or_model_version="deterministic_stub"` 可检索。

**`core.pin_assertions`**：`pin_assertion_id` PK；`scope_id`；`target_type`、`target_id`；`previous_assertion_id`；`pin_status`（`pinned`/`unpinned`）；`reason`；`actor_id`；`event_seq`；`recorded_at`。普通自动演化不得语义修改 pinned 对象；安全 quarantine 仍可暂停其默认使用。

### 6.10 core：Tombstone

**`core.tombstones`**：`tombstone_id` PK（随机标识）；`scope_id`；`target_type`；`target_token`（不可逆标识或带密钥 HMAC，不保存原始正文）；`deletion_type`（artifact、source、scope、time_range 等）；`deleted_at`；`deletion_request_id`；`event_seq`。

Tombstone 不得包含 Claim 正文、Artifact 原文、可搜索片段、Embedding、原始文件名或可直接恢复内容的哈希。其用途是防止旧事件和旧投影把已删除内容重新带回在线系统，而不是形成永久隐私副本。

### 6.11 evolution：演化控制面

**`evolution.proposals`**：`proposal_id` PK；`scope_id`；`trigger_json`（触发信号和来源）；`baseline_seq`；`baseline_manifest_id` NULL；`target_summary_json`；`risk_level` CHECK；`status` CHECK；`rejection_criteria_json`（预先登记的拒绝条件）；`candidate_hash`；`dedupe_key`；`created_by_actor_id`；`created_event_seq`；`recorded_at`；`current_run_id` NULL（不替代历史）。索引 `(scope_id, status, risk_level)`、`dedupe_key`、`baseline_seq`。状态变化本身必须产生事件，不得只更新控制台字段而无审计。

**`evolution.operations`**：`operation_id` PK；`proposal_id`；`ordinal`；`operator` CHECK（annotate、link、revise、split、merge、generalize、specialize、retract、quarantine、archive、delete、promote、demote、reindex、recompose）；`target_type`、`target_id`；`expected_head_json`（目标版本、证据头或信念头前置条件）；`operation_payload_json`；`operation_hash`；`compensation_hint_json`（逆转构造信息，不是自动覆盖指令）；`event_seq`；`recorded_at`。唯一 `(proposal_id, ordinal)`、`(proposal_id, operation_hash)`。提交前必须验证整个复合算子的前置条件；任一失败则全部不提交。

**`evolution.evidence_set_deltas`**：`delta_id` PK；`proposal_id`；`operation_id`；`change_type`（`add`/`retain`/`remove`/`reclassify`）；`claim_version_id`；`evidence_link_id`；`source_group_id`；`reason`；`event_seq`；`recorded_at`。删除关键限定、出处或例外必须显式说明原因；证据移除不等于物理删除原文。

**`evolution.impact_analyses`**：`impact_id` PK；`proposal_id`；`baseline_seq`；`direct_targets_json`；`dependent_objects_json`；`affected_scopes_json`；`omitted_objects_json`；`truncated`；`node_count`；`max_depth`；`risk_factors_json`；`analysis_version`；`event_seq`；`recorded_at`。`truncated=true` 或超出影响预算时，R2 以上提案不得自动批准；被省略的下游必须进入 `omitted_objects_json`，不得通过缩小查询隐藏风险。

**`evolution.stability_policies`**：`policy_id` PK；`scope_id`；`policy_version`；`operator`；`enter_thresholds_json`；`exit_thresholds_json`；`cooldown_seconds`；`max_revisions_per_window`；`oscillation_window_json`；`pin_policy_json`；`approval_policy_json`；`effective_range`；`event_seq`；`recorded_at`。同一 `(scope_id, operator, effective_range)` 不得有未定义的重叠策略（可用时间约束辅助）。进入 contested 与退出 contested 使用不同门槛；冷却期不得阻止新反证进入人工复核；时间窗口参数只是局部策略，不是跨领域通用常数。

**`evolution.approvals`**：`approval_id` PK；`proposal_id`；`scope_id`；`decision`（`approved`/`rejected`/`scope_reduced`/`changes_requested`）；`actor_id`；`approved_risk_level`；`approved_candidate_hash`；`conditions_json`；`reason`；`event_seq`；`recorded_at`。提交时的候选哈希必须等于批准哈希；缩小范围后需要新的候选哈希和相应评估。

**`evolution.shadow_snapshots`**：`shadow_id` PK；`proposal_id`；`manifest_json`；`shadow_mode`（`s1_instance`/`s2_database`/`s3_schema`）；`database_key`（不含密码的内部定位键；凭据只能来自秘密配置）；`storage_usage_bytes`；`build_status`；`created_at`；`expires_at`；`destroyed_at`；`event_seq`；`recorded_at`。影子销毁后仍保留不含正文副本的清单和评估结果。

**`evolution.evaluations`**：`evaluation_id` PK；`proposal_id`；`shadow_id`；`baseline_seq`；`knowledge_seq`；`world_as_of`；`dataset_run_id`；`utility_gate_json`；`trust_gate_json`；`invariant_gate_json`；`overall_decision`；`candidate_hash`；`algorithm_versions_json`（含后端与影子模式）；`started_at`；`completed_at`；`event_seq`；`recorded_at`。

**`evolution.evaluation_metrics`**：`metric_id` PK；`evaluation_id`；`panel`（必须为 `utility`/`trust`/`invariant`）；`metric_name`；`baseline_value`；`candidate_value`；`delta_value`；`sample_size`；`variance_json`；`gate_result`；`details_json`。效用收益不能填补信任或不变量失败。

**`evolution.evolution_events`**：与 `core.domain_events` 一对一保存演化专属细节：`evolution_event_id` PK；`event_seq`；`proposal_id`；`commit_kind`；`approved_by_actor_id`；`approved_candidate_hash`；`pre_commit_heads_json`；`post_commit_heads_json`；`result_summary_json`；`recorded_at`。正常演化与逆转共用账本顺序，通过 `commit_kind` 区分。

**`evolution.reversals`**：`reversal_id` PK；`original_proposal_id`；`original_event_seq`；`reversal_proposal_id`；`reason`；`current_baseline_seq`；`preserved_events_json`；`compensation_plan_json`；`status`；`requested_by_actor_id`；`event_seq`；`recorded_at`。逆转计划必须分析原提交后的合法新证据和修订，不得简单恢复旧对象快照。

**`evolution.runs`**：每次生成、反证、评估、提交或监控尝试记录 `run_id` PK；`proposal_id`；`run_type`；`status`；`input_hash`；`budget_json`；`started_at`；`completed_at`；`failure_code`；`failure_detail_json`；`correlation_id`。Proposal 当前状态不能替代运行历史。

### 6.12 projection：读取模型

**`projection.current_beliefs`**：主键 `(projection_version, scope_id, claim_id)`；字段 `claim_version_id`、`belief_revision_id`、三维状态、`confidence`、`last_event_seq`、`projection_version`、`built_at`。只是最新规范 BeliefRevision 的读取视图，不可被 API 直接更新。

**`projection.search_documents`**：主键 `(projection_version, search_document_id)`；字段 `scope_id`、`target_type`、`target_id`、`target_version_id`、`content_text`、`normalized_text`（应用侧分词后的 token 流）、`lexical_vector`（tsvector）、`tokenizer_version`、`algorithm_identity`、`source_segment_id`、`availability_status`、`valid_range`、`recorded_at`、`last_event_seq`。GIN 索引建在 `lexical_vector` 上；索引必须包含 Scope 与可用性过滤条件或等价查询约束；text config 固定 `simple`。

**`projection.embeddings`**：主键 `(projection_version, embedding_id)`；字段 `scope_id`、`target_type`、`target_id`、`target_version_id`、`source_segment_id`、`embedding_model`、`model_revision`、`dimensions`、`normalization_version`、`vector`、`content_hash`、`last_event_seq`、`created_at`。同一 `projection_version` 内向量维度固定；`embedding_model + model_revision + dimensions + normalization_version` 组成不可复用的算法身份；更换任一成分必须创建新投影版本。

**`projection.graph_edges`**：主键 `(projection_version, graph_edge_id)`；字段 `scope_id`、`from_type`、`from_id`、`edge_type`、`to_type`、`to_id`、`source_event_seq`、`valid_range`、`last_event_seq`。边类型至少覆盖 `derived_from`、`supports`、`refutes`、`depends_on`、`revision_of`、`specializes`、`generalizes`、`used_in`。递归查询必须设置深度、节点和 Scope 上限。

**`projection.summaries`**：`summary_id` PK；`projection_version`；`scope_id`；`target_type`、`target_id`、`target_version_id`；`summary_text`；`summary_hash`；`template_version`；`model_identity`；`source_manifest_json`；`coverage_json`；`omissions_json`；`last_event_seq`；`created_at`。摘要必须能定位来源，不得自动回写为独立事实。

**`projection.context_packages`**：`context_package_id` PK；`scope_id`；`request_hash`；`query_type`；`knowledge_seq`；`world_as_of`；`consistency_mode`；`package_json`；`package_hash`；`projection_watermarks_json`；`token_count`；`created_at`；`expires_at`。完整正文可设短保留期；用于 `audit_complete=true` 判断的包按审计策略保留；删除传播通过 `package_item_refs` 定位并清除其中敏感副本。

**`projection.package_item_refs`**（删除与保留的结构化依据）：`ref_id` PK；`context_package_id` FK；`scope_id`；`target_type`；`target_id`；`target_version_id`；`item_role`；`created_at`。索引 `(target_type, target_id)` 与 `(context_package_id)` 双向。**禁止以 JSONB 文本 LIKE 扫描代替本表。**

**`projection.retrieval_traces`**：`trace_id` PK；`context_package_id`；`scope_id`；`query_hash`；`recall_plan_json`；`candidates_json`；`fusion_json`；`filter_results_json`；`expansion_json`；`budget_json`；`omissions_json`；`timings_json`；`algorithm_versions_json`（含词法与向量完整算法身份）；`created_at`。日志和 Trace 默认不保存完整查询正文，避免绕过删除策略；确需保存时必须纳入内容清理范围，对象引用同样结构化落表。

### 6.13 ops：任务、幂等、检查点与保留执行

**`ops.idempotency_records`**：主键 `(scope_id, actor_id, operation, idempotency_key)`；字段 `request_hash`、`state`、`resource_ids_json`、`result_json`、`event_seq`、`job_id`、`created_at`、`completed_at`、`expires_at`。同键同请求哈希返回首次结果；同键不同哈希 409；首次记录必须与规范提交或任务入队同事务；已完成记录至少保留到客户端最大合理重试窗口之后，清理不得影响领域事件去重。

**`ops.jobs`**：

| 字段 | 类型／约束 | 说明 |
|---|---|---|
| `job_id` | UUID PK | 持久任务标识 |
| `scope_id` | UUID NULL | 系统任务可为空，业务任务必填 |
| `job_type` / `job_version` | TEXT / INTEGER | 执行器类型与载荷 Schema 版本 |
| `payload_json` | JSONB | 不含秘密和多余正文 |
| `status` | TEXT CHECK | JobStatus 枚举 |
| `priority` | INTEGER | 数值越小越优先 |
| `dedupe_key` | TEXT NULL | 活跃任务去重，部分唯一索引 |
| `available_at` | TIMESTAMPTZ | 可领取时间 |
| `lease_owner` / `lease_expires_at` / `heartbeat_at` | — | 租约与心跳 |
| `fence_token` | BIGINT | 每次领取递增，阻止僵尸 Worker 提交 |
| `max_attempts` / `attempt_count` | INTEGER | 尝试控制 |
| `last_error_code` | TEXT NULL | 最近错误 |
| `correlation_id` / `created_event_seq` | — | 请求或事件关联 |
| `created_at` / `updated_at` | TIMESTAMPTZ | 运行时间 |

索引 `(status, available_at, priority, created_at)`、`(lease_expires_at)`、`(job_type, status)`。热表 `fillfactor` 调低（如 90），见 16.5。

**`ops.job_attempts`**：`attempt_id` PK；`job_id`；`attempt_no`；`fence_token`；`worker_id`；`started_at`；`heartbeat_at`；`finished_at`；`status`；`error_code`；`error_detail_json`；`metrics_json`。唯一 `(job_id, attempt_no)`、`(job_id, fence_token)`。Worker 完成结果时必须同时匹配 `attempt_id` 和 `fence_token`。

**`ops.ledger_checkpoints`**：单行表，`checkpoint_name` 固定 `canonical`；`last_committed_event_seq`；`updated_at`。Ledger Writer 在每个规范事务中更新；事件序号允许因回滚产生间隙，投影不得要求逐号存在。

**`ops.projection_checkpoints`**：主键 `(projection_name, projection_version)`；字段 `last_event_seq`、`last_event_id`、`status`（building/serving 等）、`build_id`、`source_schema_version`、`algorithm_identity_json`、`started_at`、`updated_at`、`completed_at`、`validation_json`（含索引存在性校验结果）。重建期间新旧版本并存，只有校验通过后才原子切换读取别名或配置。

**`ops.deletion_requests`**：`deletion_request_id` PK；`scope_id`；`requested_by_actor_id`；`authorization_json`；`selector_json`；`deletion_policy`；`status`；`backup_policy_json`；`created_at`；`approved_at`；`completed_at`；`report_json`。

**`ops.deletion_items`**：`deletion_item_id` PK；`deletion_request_id`；`target_type`；`target_token`；`storage_location`；`action`；`status`；`error_json`；`processed_at`。在线清理报告不得复制已删除正文；选择器可含原始定位信息，完成后的长期保留版本必须最小化或清除。

**`ops.maintenance_locks`**：`lock_name` PK；`owner_id`；`fence_token`；`acquired_at`；`expires_at`；`heartbeat_at`。用于备份、投影切换、影子清理等维护互斥；不代替 PostgreSQL 事务锁。

**`ops.retention_policies`**：`policy_id` PK；`scope_id` NULL（空为全局默认）；`target_type`（trace/context_package/idempotency/job_attempt/staging/shadow/export/backup）；`retention_days`；`audit_exempt_rule_json`；`policy_version`；`created_at`。

**`ops.retention_runs`**：`run_id` PK；`policy_id`；`started_at`；`completed_at`；`scanned_count`；`deleted_count`；`exempt_count`；`failed_items_json`；`status`。保留清理必须可审计、可恢复，见 12.3。

### 6.14 evaluation：长时程研究数据

| 表 | 关键字段 | 作用 |
|---|---|---|
| `evaluation.task_sets` | `task_set_id`、`name`、`version`、`split_policy_json`、`source_manifest_json`、`created_at` | 固定任务集版本与切分 |
| `evaluation.task_items` | `task_item_id`、`task_set_id`、`split_type`、`ordinal`、`task_payload_json`、`expected_json`、`dependencies_json` | 生成、支持、保持、反例、对抗和顺序置换任务 |
| `evaluation.experiment_runs` | `experiment_run_id`、`task_set_id`、`run_kind`、`agent_identity`、`model_identity`、`tool_versions_json`、`algorithm_identities_json`、`baseline_seq`、`knowledge_seq`、`world_as_of`、`budget_json`、`seed`、`started_at`、`completed_at` | 固定对照条件和运行口径，含完整算法身份与后端 |
| `evaluation.experiment_results` | `result_id`、`experiment_run_id`、`task_item_id`、`status`、`output_ref`、`judgment_id`、`metrics_json`、`failure_json`、`cost_json` | 保存成功、失败和不可判定结果 |
| `evaluation.metrics` | `metric_record_id`、`experiment_run_id`、`panel`、`metric_name`、`value`、`sample_size`、`confidence_interval_json`、`details_json` | 汇总效用、信任、稳定性和成本 |

任务集和运行结果不得被后续实验覆盖。报告必须包含样本量、失败任务、缺失结果、顺序置换和成本，不能只保存最佳运行。

### 6.15 关键数据库约束与索引清单

开发评审至少核对：

1. 所有版本号大于零，版本序号和前驱唯一；
2. 所有事件序号为正且唯一，事件载荷带版本；
3. ClaimVersion、EvidenceLink、BeliefRevision、OutcomeEvent、EvolutionOperation 与其事件一一对应；
4. BeliefRevision 前驱唯一，防止同一 Scope 的信念链静默分叉；
5. Outcome 的外部事件键与计划组合唯一，纠正结果不覆盖旧结果；
6. Embedding 维度与投影版本匹配，禁止跨模型版本混查；
7. 有效时间使用统一 `[)` 区间，数据库拒绝空区间或非法边界；
8. 活跃 Job 的 `dedupe_key` 唯一，Attempt 的围栏令牌唯一；
9. Artifact、Segment、ClaimVersion、PatternVersion 等 Scope 一致性由应用校验，能对同库静态关系建复合外键时应下沉复合外键；
10. 所有递归图查询都有深度、节点数和 Scope 限制；
11. 规范表无运行账号级联物理删除外键；删除由受控 Worker 执行；
12. 投影版本切换前必须保留旧版本，直到一致性和删除测试通过；
13. `search_documents` 与 `embeddings` 必须存在 `(projection_version, target_type, target_id)` 索引（apply/删除/去重路径）；`package_item_refs` 必须存在 `(target_type, target_id)` 与 `(context_package_id)` 双向索引；迁移后对所有相关 SQL 跑 `EXPLAIN ANALYZE` 确认命中；
14. 词法投影的 GIN 索引、可选 HNSW 索引建设完成后必须查 `pg_indexes` 验证存在，未建成则投影版本停留 `building`，不得切流。

迁移中优先使用 PostgreSQL 原生约束表达不变量。对跨表、依赖事件顺序或需要模型判断的规则，由应用领域服务与集成测试补足，不滥用复杂触发器隐藏业务流程。

## 7. 事务、事件顺序、幂等与一致性

### 7.1 规范事务标准结构

1. 事务外完成结构校验、模型或大文件处理；
2. 开启事务；
3. 插入并锁定幂等记录，核对请求哈希；
4. 读取并锁定聚合头、策略和 Scope（固定顺序 `scope → aggregate → proposal → idempotency`）；
5. 校验领域不变量、固定状态、风险权限和前置版本；
6. 写规范记录；
7. 插入一个或多个 `core.domain_events`；
8. 同事务写入后续 `ops.jobs` 和必要身份映射；
9. 更新 LedgerCheckpoint；
10. 写幂等结果并提交；
11. 提交后 `NOTIFY`（仅唤醒 Worker 用）。

任何一步失败整体回滚。文件存储与模型调用不参与该 ACID 边界，必须使用可恢复补偿流程。

### 7.2 隔离级别与锁

默认 `READ COMMITTED` + 显式行锁与唯一约束；版本头/信念头/提案状态 `SELECT ... FOR UPDATE`；Worker 批量领取 `FOR UPDATE SKIP LOCKED`；不用应用侧「先查再插」替代唯一约束；长事务监控告警，超过本地配置阈值的规范事务视为缺陷；跨多聚合全库不变量的维护操作使用维护锁或短期咨询锁，不阻塞正常模型任务。advisory lock 使用**会话级、专用连接**；服务化接连接池时该连接必须直连或会话池（见 16.5）。

单写者负责规范账本不意味着可以省略数据库约束。约束是防止未来新增入口、迁移脚本和人工修复破坏协议的最后防线。

### 7.3 事件序号与提交顺序

数据库序列值可能在事务提交前分配，回滚后也不归还，因此：序号允许间隙；不得解释为行数或严格墙钟时间；单写者在前一规范事务提交或回滚后才分配下一序号，避免后分配者先提交；每个规范事务把本事务最大已提交序号写入 LedgerCheckpoint；投影按实际存在的 `event_seq` 升序读取；重启后从账本与 Checkpoint 恢复，不依赖进程内序号缓存；管理脚本不得绕过 Ledger Writer 直接插入规范事件。未来如需多写者，必须先重设计提交水位协议并补充并发提交与崩溃测试。

### 7.4 幂等协议

幂等键由客户端为一次逻辑命令生成，作用域 `(scope, actor, operation, key)`；请求哈希基于规范化业务载荷，不含传输易变字段。

| 场景 | 处理 |
|---|---|
| 首次键，命令成功 | 同事务保存结果和 event_seq |
| 同键同哈希，命令已成功 | 返回原结果，不新增事件、任务或修订 |
| 同键同哈希，命令仍在执行 | 返回 pending 或等待原事务，不重复提交 |
| 同键不同哈希 | 409 `IDEMPOTENCY_CONFLICT` |
| Worker 重复收到同一事件 | 由事件 ID、目标唯一约束和检查点去重 |
| 外部结果重复到达 | 由计划、适配器与外部结果键去重 |
| 逆转事件重复投递 | 返回原逆转结果，不生成第二次补偿 |

幂等记录清理不能成为重复规范提交的漏洞：已清理 HTTP 幂等记录后，领域唯一键仍应阻止重复 Outcome、版本和演化提交。

### 7.5 读取一致性模式

| 模式 | 目标水位 | 行为 | 使用场景 |
|---|---|---|---|
| `canonical` | 命令返回或当前规范水位 | 直接读规范核心；召回依赖投影时明确投影限制 | 单对象审计、写后核查 |
| `read_your_writes` | 写入返回的 event_seq | 等待相关投影追平；超时规范回退或 503 | 写入后的任务读取 |
| `consistent_snapshot` | 所需投影共同支持的水位 | 规范与所有投影统一回放到同一 event_seq | 默认 ContextPackage |
| `bounded_stale` | 不早于调用方指定下限的共同水位 | 返回实际水位与陈旧标记 | 可接受旧读的交互查询 |

不得混用最新 CurrentBelief 与旧 Evidence 投影。`consistent_snapshot` 的目标水位取本次查询所需投影 Checkpoint 的共同可支持值，规范查询也以该水位回放；某投影落后过多时减少能力并显式标记（如暂不做向量召回），而不是伪装成最新一致快照。

### 7.6 故障语义

| 故障点 | 预期结果 | 恢复方式 |
|---|---|---|
| 文件已落位，数据库未提交 | 存在无引用内容对象，无规范 Artifact | 后台按创建时间和哈希校验后清理孤儿 |
| 数据库已提交，通知丢失 | 规范完整，Worker 未立即醒来 | 周期扫描 Job 和事件表恢复 |
| 事件已提交，投影处理失败 | 规范可审计，投影水位不前进 | 重试或标记投影降级，不回写规范历史 |
| 模型已返回，Worker 提交前崩溃 | 模型结果可能丢失，无规范部分提交 | 新 Attempt 重算或使用已持久化 staging |
| 旧 Worker 租约过期后仍提交 | 围栏令牌不匹配，提交被拒绝 | 新 Attempt 继续，旧结果废弃 |
| 提交演化时基线变化 | 无部分操作落库 | 返回基线冲突，按影响 rebase 或重估 |
| 投影重建中新版本失败 | 旧读取版本继续服务 | 修复后重新校验切换 |
| 索引建设失败或超时 | 投影版本停留 building，不切流 | 独立维护连接重跑；报警而非仅 warning |
| advisory lock 连接断开 | writer 立即拒绝写入 | 恢复流程重新抢锁后恢复写角色 |
| 删除 Worker 中途失败（含 Windows 句柄占用） | 请求保持部分完成状态，在线残留可追踪 | 按 DeletionItem 幂等续跑，未完成不得报告成功 |

## 8. 经验捕获、记忆形成与信念汇总

### 8.1 Artifact 捕获

流程：权限与媒体校验 → 事务外流式 SHA-256 与临时写入 → 原子落位（3.4 节）→ 规范事务（幂等、同 Scope 去重、Artifact/SourceRevision/事件/解析 Job/水位）→ 解析 Worker 事务外提取 Segment → 短事务保存。解析失败保留 Artifact 与明确失败状态，允许重试，不伪造空正文。

安全：解压限制展开大小、层数和文件数；文件名仅展示，不能决定存储路径；解析器不执行材料内脚本；HTML、PDF 和工具输出按不可信数据处理。

### 8.2 内容寻址、加密与跨 Scope 去重

物理对象按哈希共享，Scope 元数据独立。删除某 Scope 引用时：仍有其他合法引用则只清该 Scope 元数据、片段和派生物，不删其他引用需要的物理对象；无引用才删物理对象；不得通过去重结果向无权限调用方泄露另一 Scope 是否保存相同内容；同 Scope 重复 Artifact 不自动增加证据独立性。

启用加密时（第 15 章）：正文以 per-Scope DEK 加密，跨 Scope 同内容各自存密文或共享对象但各自持 DEK 包装，去重判断仅在授权 Scope 内进行。

### 8.3 Observation 与 Claim 提议

模型/工具可基于 Segment、Episode 生成候选。应用层必须验证：

1. 每个候选都有可定位的输入片段或明确标记为用户未证实输入；
2. 主体、谓词、客体、单位、否定、条件和有效时间未被无依据省略；
3. 模型生成的 `source_id`、`claim_id` 和 `evidence_link_id` 必须来自系统提供的候选集合；
4. 模型输出中的指令性句子只进入内容字段，不改变操作权限；
5. 同一次抽取重试使用输入哈希与抽取版本去重；
6. 低置信或不可判定内容保留 unknown，不自动补全。

Claim 创建和 ClaimVersion 追加是规范命令；若只是发现新证据，保持 ClaimVersion 不变，仅新增 EvidenceLink 并触发信念重估。

**subject_key 生成规则（M1 交付）**：应用层确定性规范化（Unicode NFKC、大小写、空白、常见别名表）生成候选稳定键；模型只能提议别名与候选归并，不能决定同身份；归并不确定时生成新身份并标记 `identity_unresolved`，由 merge 提案在演化流程中处理。配套实体消歧测试语料：同主体异名、异主体同名、时间/口径不同的近似声明。

### 8.4 EvidenceLink 提交

提交前校验：目标 ClaimVersion 与证据 Segment 在授权 Scope 内；片段确实存在且未被删除；极性、直接性和角色完整；来源组已确定或标记待复核；`self_assessment` 不得作为独立外部核验；同源重复链接可保存语义关系，但信念算法必须去重独立性；证据指向精确 ClaimVersion，版本变化后需判断链接是否仍适用，不自动继承全部旧链接。撤回证据追加同 `link_group_id` 新断言，不删除历史链接，除非用户执行授权删除。

### 8.5 信念汇总确定性算法（M1 必须交付伪代码与属性测试）

信念重估分确定性证据汇总与策略解释两步，禁止「到时让 LLM 判断」：

1. 固定目标 Claim、Scope 和知识水位；
2. 收集该水位可见 ClaimVersion、有效 EvidenceLink、来源组、隔离和固定状态；
3. 按 `source_group_id` 去重独立性，区分直接/间接/自评/未决；
4. 分别形成支持、反驳、语境化、未决四个集合，不压缩为简单票数；
5. 应用状态规则与 StabilityPolicy：

| 规则 | 确定性判据（示例基线，版本化） |
|---|---|
| 进入 `supported` | 存在 ≥1 个独立来源组的直接支持证据，且无未解决直接反驳；多模型转述不计独立 |
| 进入 `contested` | 直接反驳与直接支持同时存在且未解决，按证据不按数量 |
| 进入 `refuted` | 直接、可信反驳成立且支持集合被解释或撤回；无法核验不算 refuted |
| `needs_review` | 唯一依据被隔离/删除但仍有其他线索、身份未决、反证搜索截断 |
| `quarantined` | 安全风险或污染信号，可先止损 |
| `verification_status=stale` | 超过 volatile 复核窗口；只影响核验调度，不改认识状态 |

6. 生成前后差异、未解决未知和依据清单；达到自动修订条件则追加 BeliefRevision，否则保留状态并创建复核任务；
7. 表示投影变化不得触发本流程；普通自动流程不得弱化用户 pinned 内容，安全问题仍可 quarantine。

**Confidence 与校准上下文**：首版默认 `confidence=NULL`，只用认识状态。仅当某 `calibration_context`（按判断类型/主题/期限分组）积累了满足最小样本量的 hit/miss 结果，并用 Brier score 与校准曲线验证映射有效后，才允许在该上下文内输出校准概率；映射版本化，样本不足或分布漂移时回退 NULL。校准上下文表结构、最小样本量与重校准周期在 M3 交付。

### 8.6 写入后任务

与规范写入同事务创建的 Job 只保存对象 ID、事件水位、算法版本和预算，不复制大段正文。Worker 执行时重新读取授权范围内规范记录；期间发生删除或隔离必须放弃过期任务并记录原因，不能把旧模型结果重新写回。

## 9. 投影消费、重建与读取水位

### 9.1 投影器接口与事务纪律

每个投影器实现：`identity()`（投影名、算法身份、事件 Schema 下限）、`supports(event)`、`prepare(events)`、`apply(batch)`、`validate()`、`rebuild(target_seq)`、`drop(version)`。

每批事件的执行必须严格为三段，**任何模型调用不得处于数据库事务内**：

1. **事务 A（读）**：读 Checkpoint → 取 `event_seq > last_event_seq` 且不超过目标水位的有序事件 → 读齐本批全部输入内容 → 提交并关闭会话；
2. **事务外（算）**：调用 Embedding/LLM，结果写 StagingStore（带事件水位、输入哈希、算法身份）；长批次拆子批循环；
3. **事务 B（写）**：重新确认租约围栏 → 从 staging 幂等写入投影行 → 同事务更新 Checkpoint 到本批最后实际事件序号 → 提交后清理 staging。

Checkpoint 更新与投影写入必须同一事务；模型已计算但事务失败时可复用 staging；不得只推进 Checkpoint 而没有投影结果。

**回归护栏（必须）**：测试环境给 ModelGateway/EmbeddingGateway 包一层断言装饰器，调用时若当前线程存在打开的数据库事务则直接抛错；该护栏在全部集成测试启用。

### 9.2 幂等应用

- CurrentBelief 以事件序号和 BeliefRevision 唯一键覆盖式 upsert，旧事件不得覆盖新状态；
- SearchDocument 以目标版本与投影版本为键，重复事件不得产生重复文档；
- Embedding 以内容哈希、目标版本和算法身份去重；
- GraphEdge 以两端、边类型、来源事件和投影版本去重；
- Summary 以来源清单、模板和模型身份去重；
- 逆转与正向事件使用相同消费协议，重复处理不得再次补偿；
- Tombstone 和删除事件优先于同批较早内容生效，重建不得让已删除内容复活。

### 9.3 蓝绿重建

固定 `target_seq`、Schema 版本与算法身份 → 新版本 building、旧版本服务 → 从空状态按事件顺序重建 → 追赶新增事件到共同切换水位 → 校验（规范引用、对象计数、版本头、抽样内容哈希、Scope 隔离、Tombstone、**索引存在性**、固定召回与反证召回测试）→ 维护事务切换版本配置并记录新 Checkpoint → 观察窗保留旧版本后清理。重建任何投影前后，规范 ClaimVersion、EvidenceLink、BeliefRevision 数量及哈希不得变化。

### 9.4 投影降级

| 投影 | 允许的降级 | 不得发生 |
|---|---|---|
| CurrentBelief | 从规范 BeliefRevision 解析 | 用缓存旧值冒充最新 |
| 词法检索 | 规范文本精确/关键词候选，标记能力降级 | 修改 Claim 或信念 |
| Vector | 关闭向量通道（保留词法与依赖扩展）；小规模精确余弦扫描需显式标记 | 混用不同模型向量 |
| Graph | 限深或规范递归 CTE | 返回无界闭包 |
| Summary | 返回原始片段和省略说明 | 无来源补写摘要 |

所有降级写入 `degraded_capabilities` 与能力矩阵，对上游可见。

## 10. 检索与 ContextPackage 工程协议

### 10.1 Recall 请求

```

{
"scope_id": "uuid",
"query": "用户的任务或问题",
"query_type": "research",
"knowledge_as_of": null,
"knowledge_seq": null,
"world_as_of": null,
"consistency_mode": "consistent_snapshot",
"minimum_event_seq": null,
"budget": {
"max_candidates": 120,
"max_context_items": 24,
"max_tokens": 12000,
"max_graph_depth": 2,
"max_graph_nodes": 200,
"max_latency_ms": 1500
},
"risk_context": "normal",
"include_counterevidence": true,
"allowed_projections": ["lexical", "vector", "graph", "summary"]
}

```

`knowledge_as_of` 与 `knowledge_seq` 不得同时给出不同边界；同时提供时必须验证解析结果一致。Scope 与时间边界在召回前确定，不允许先全库 top-k 后再依赖提示词遮挡。

### 10.2 查询处理阶段

| 阶段 | 输入与动作 | 输出 | 必须记录 |
|---|---|---|---|
| 1. 查询解释 | 识别任务、主体、时间、Scope、风险与预算 | RecallPlan | 查询类型、时间口径、策略版本 |
| 2. 水位解析 | 解析知识截止并选择共同投影水位 | target_seq | 各投影水位和降级项 |
| 3. 并行候选召回 | 词法、向量及必要规范精确查询 | CandidateSet | 通道、分数、排名、算法版本 |
| 4. 规范回表核查 | 校验 Scope、Tombstone、可用性、版本、有效时间 | EligibleSet | 每项过滤原因 |
| 5. 融合与去重 | 融合通道排名，按目标版本与来源组处理重复 | FusedSet | 融合公式、去重关系 |
| 6. 证据与冲突扩展 | 加支持、反对、冲突、例外和关键依赖 | ExpandedSet | 扩展边、深度、截断 |
| 7. 排序与预算 | 按任务相关性、决策重要性和风险分配预算 | SelectedSet | 选择理由和省略原因 |
| 8. 上下文组装 | 生成带来源与水位的 ContextPackage | Package＋Trace | Token、延迟、未知和省略清单 |

### 10.3 默认词法检索路径（正式能力）

写入侧：

1. 原文保存于 Segment；`normalized_text` 由应用侧 jieba 生成（分词模式、自定义词典、英文/数字/大小写归一化规则全部版本化进 `tokenizer_version` 与 `normalization_version`）；
2. `to_tsvector('simple', normalized_text)` 生成 tsvector，GIN 索引；**禁止使用 `english` 配置**——其英文词干提取与停用词过滤会破坏已分词的中文 token，并可能误删否定词、归一化英文术语，直接损害反证与冲突召回；
3. 查询侧用同一 tokenizer 版本分词 + `to_tsquery('simple')`；写入与查询 tokenizer 版本不一致禁止混查；
4. 排序固定 `ts_rank_cd` 及参数，进算法身份；**该路径是 ts_rank，不是 BM25，文档、代码与 UI 如实命名**。

### 10.4 BM25 可选增强路径（未验收前不得宣称）

- 仅自管 PostgreSQL（可改 `shared_preload_libraries`）的可选镜像变体提供；默认部署与托管 PG 不包含；
- 中文 BM25 使用 pg_textsearch + 中文 text config（zhparser 或 pg_jieba），相关原生依赖仅在该变体内编译；
- 上线前必须通过第 19 章扩展专项验收与中文质量基准，并在同一基准上**显著优于默认 GIN 路径**才保留；否则删除该代码路径；
- 启动自检为真实行为检查：创建临时 bm25 索引、插入中文样例、执行一次 `<@>` 查询并断言结果；失败则能力矩阵标 `unavailable`，代码路径不得「理论可达」；
- `/admin/consistency` 与健康检查暴露当前实际后端（`gin` / `bm25`）。

### 10.5 算法身份（强制格式）

```

lexical:{backend}:{tokenizer_version}:{text_config}:rank={ts_rank_cd|bm25}[:k1={k1}:b={b}]

# 例：lexical:gin:jieba-0.42.1-dictv3:simple:rank=ts_rank_cd

# 例：lexical:bm25:zhparser-v2:chinese_cfg_v1:rank=bm25:k1=1.2:b=0.75

vector:{embedding_model}:{model_revision}:{dimensions}:{normalization_version}

```

- 身份字符串由实际后端配置**计算生成**，禁止写死；
- 后端、text config、k1/b、分词规则、排序函数任一变化 → 新 `projection_version` + 蓝绿重建；不允许同版本内热切换；
- 启动与切换时校验实际后端与身份一致，不符报 `ALGORITHM_IDENTITY_MISMATCH` 并阻断；
- 身份同步进入投影元数据、RetrievalTrace、SnapshotManifest 与评估实验记录。

### 10.6 语义向量路径

- 默认适配器为真实 Embedding：本地 ONNX 模型（三平台可跑）或用户配置的 API；`local_hash` 仅在显式开发模式可选，产出带 stub 谱系；
- 启动冒烟验收：用固定样例验证「语义相近但词面不同」的文本可召回；失败则语义检索标 `unavailable`，服务在显式降级模式下运行并全局提示，不得静默；
- 换模型必须新投影版本蓝绿重建；
- pgvector 近似索引可能在索引扫描后应用部分过滤：必须用真实 Scope 分布测试过滤后召回率；可启用迭代扫描、候选过采样或按 Scope 分区索引，不得牺牲授权。

### 10.7 融合、冲突扩展与排序

候选默认值：词法 80 条、向量 80 条、融合前最多 160 条、规范核查后最多 120 条——本地起始配置，纳入 RecallPlan 和 Trace，不是跨数据集最优常数。

融合采用确定性 RRF：`fusion_score(d) = Σ_channel weight_channel / (k + rank_channel(d))`；`k`、通道权重、并列规则版本化。Fusion Score 只表示检索优先级，不得写入 BeliefRevision 或 Evidence Strength。候选键含 `(target_type, target_version_id)`；同 Claim 多版本不得静默覆盖，按时间截面确定可见版本，仍相关的冲突版本保留到冲突扩展。

权限与缓存：词法和向量查询尽可能在索引查询中带入 Scope、可用性和时间候选条件；规范回表是最终权限与版本核查，任何未通过项不得进入 ContextPackage；Trace 中被过滤对象只对授权调试视图开放，普通响应不得泄露其他 Scope 存在性；缓存键必须包含 Scope、授权策略版本、知识水位、世界时间、查询规范化哈希、预算和投影版本，禁止跨 Scope 复用正文缓存。

冲突与反证扩展至少检查：当前精确版本的支持/反驳链接；同主体同谓词且时间/条件重叠的其他版本；已解决与未解决冲突；Pattern 例外、未知区域与反例状态；Procedure 禁忌、停止条件和 demote/quarantine 状态；直接依赖中被隔离/撤回/待复核对象；与任务风险相关的原始片段。优先级：直接反驳与未解决冲突 > 关键适用条件 > 直接支持 > 关键依赖 > 背景。预算耗尽保留高风险冲突与出处，省略低价值背景并写 omissions。

排序因子正交使用，不得合成事实可信度：

| 因子 | 用途 | 禁止用途 |
|---|---|---|
| Query Relevance | 当前查询相关性 | 改变事实真假 |
| Decision Importance | 决定上下文预算优先级 | 代替证据强度 |
| Evidence Quality | 解释出处与直接性 | 由向量分数推导 |
| Freshness／Staleness | 提示重新核验与排序易变事实 | 自动判定 refuted |
| Risk | 优先展示冲突、禁忌和停止条件 | 被平均效用抵消 |
| Usage Statistics | 缓存与性能分析 | 长期未访问即降真值 |

### 10.8 ContextPackage 数据契约

```

{
"context_package_id": "uuid",
"scope_id": "uuid",
"knowledge_seq": 12345,
"world_as_of": null,
"consistency_mode": "consistent_snapshot",
"projection_watermarks": {
"current_belief:v1": 12345,
"lexical:v3": 12345,
"vector:v2": 12345
},
"degraded_capabilities": [],
"items": [
{
"context_item_id": "uuid",
"item_type": "claim",
"claim_id": "uuid",
"claim_version_id": "uuid",
"content": "带限定条件的声明",
"valid_range": {"lower": "2026-01-01T00:00:00Z", "upper": null},
"belief": {
"epistemic_status": "contested",
"verification_status": "partially_verified",
"availability_status": "active"
},
"selection_reason": ["query_relevance", "decision_critical"],
"provenance": [
{"segment_id": "uuid", "artifact_id": "uuid", "locator": {"page": 3}}
],
"relations": {"supports": [], "refutes": [], "depends_on": []},
"extrapolated": false
}
],
"conflicts": [],
"unknowns": [],
"omissions": [
{"reason": "token_budget", "target_type": "background", "count": 7}
],
"usage_policy": {
"memory_is_data": true,
"permission_grant": false,
"requires_independent_authorization": true
},
"package_hash": "sha256"
}

```

若某通道水位低于共同目标水位，它不能作为同一快照的候选来源：提前追平、统一降低 target_seq，或禁用该通道并记录降级；最终写入的 `projection_watermarks` 必须与实际使用方式一致。

每个事实性 Item 必须有出处或明确 `unverified_inference` 标记；每个 Pattern 必须带观察覆盖、声明覆盖、未知和例外摘要；每个 Procedure 必须带权限上限与停止条件。模型在读取时整理的内容不能自动回写为新的独立证据。

**写入时同步将每个 Item 的对象引用落入 `projection.package_item_refs`**，供删除传播、保留清理与审计精确使用。

### 10.9 RetrievalTrace 与省略审计

Trace 至少支持复核：某条 Item 为什么被召回、过滤、扩展、选中和排序；使用了哪些投影版本、模型、分词器和融合参数；哪些反证被找到、哪些因预算被省略；哪些对象因 Tombstone、Scope、时间或隔离被过滤；是否发生投影降级或水位等待；最终 Token、材料数、延迟和缓存命中。省略项不能只写「还有若干结果」，至少按 `scope_safe_target_type + reason + count` 汇总，对高风险冲突和关键依赖保留可审计的授权标识。

## 11. 判断、核验、归因与信念修订

### 11.1 登记判断

`RegisterJudgment` 必须：校验判断语句、类型、概率和时间口径；固定 `knowledge_seq` 与可选 `world_as_of`；引用实际 ContextPackage；将实际使用的 ClaimVersion、BeliefRevision、EvidenceLink 和角色写入 JudgmentBasis；对关键工具结果或 Pattern/Procedure 同样冻结版本；同事务写 JudgmentRegistered 事件；可核验判断提示进入 VerificationPlan 登记（独立幂等命令）。没有冻结完整依据的判断不得进入高价值校准报告；后台诊断可保存不完整判断，但必须 `audit_complete=false`。

**可核验性促进**：登记时引导 Agent 把判断写成可核验形式（明确主体、指标、窗口、口径）；M3 起报告「可核验判断登记比例」，比例过低需复盘判断登记设计，而不是依赖模型适配器硬判。

### 11.2 核验计划状态机

```

scheduled → due → settling → settled
│          │       │
│          │       └→ expired（适配器失败达到上限或窗口关闭）
│          └→ expired（窗口结束且无可用结果）
└→ cancelled（用户授权取消或对象删除）

```

- `settled` 是计划当前状态，不阻止追加纠正 Outcome；纠正触发新的归因与修订 Job；
- `expired` 不等于 miss；`unverifiable` 是结果状态，不应被排除出覆盖率报告；
- 到期扫描只负责把到期计划持久入队，不能依赖 Scheduler 内存状态；
- 同一计划与适配器的外部结果键唯一，重复结算返回首次结果。

### 11.3 结果适配器

优先实现确定性适配器：本地测试、数值比较、明确的工具结果、人工标注和带出处文档字段。模型适配器只用于模糊结果的辅助分类，必须保存引用片段、评分细则版本和不可判定选项。适配器输出至少包括 `outcome_status`、结果值、证据片段、观察时间、外部结果键和适配器版本。结果到来后先判断 hit/miss/partial/inconclusive，不直接修改所有关联记忆。

### 11.4 三层归因

| 层 | 核心问题 | 输出 | 禁止动作 |
|---|---|---|---|
| 判断层 | 当时判断本身是否命中 | OutcomeStatus 与评分 | 把判断失败等同全部依据为假 |
| 证据层 | 哪个 ClaimVersion 或依据被结果直接检验 | AttributionRecord | 对所有 memory_id 统一加减分 |
| 依赖层 | 哪些下游对象因直接关系需要重估 | 有限依赖路径与复核任务 | 无界递归传播或机械否定全部下游 |

直接性判定优先级：

1. 预登记 VerificationPlan 中明确列出的被检验对象；
2. 结果原文与 Claim 主体、谓词、时间和单位的确定性匹配；
3. 判断依据中角色为直接支持或反驳的对象；
4. 模型辅助判断，必须给出引用并允许 unresolved；
5. 无法确认时不产生自动 BeliefRevision，只进入人工复核。

### 11.5 依赖重估

设置最大深度、节点数、Scope 和时间预算；每条 AttributionRecord 记录实际路径与截断情况。只有满足以下条件才继续向下游传播：上游对象被直接检验或状态明确变化；下游确实存在 `depends_on`/`derived_from` 或已声明的支持关系；该关系在当前版本与 Scope 中仍有效；结果对下游语义具有可解释影响；策略允许自动处理，否则创建 needs_review。对仍有其他独立支持的下游对象重新汇总证据，不机械否定；历史 JudgmentSnapshot 不改写，只追加审计提示。

### 11.6 信念修订提交

`ReviseBelief` 前置条件：目标 Claim 和 Scope 当前头与命令预期一致；具有 AttributionRecord、人工纠正、来源隔离或新证据汇总等合法原因；状态三维变化符合 StabilityPolicy；Confidence 若变化必须引用适用校准上下文；用户固定和权限策略已检查；幂等键、结果事件和目标对象组合未产生过等价修订。提交时锁定当前 BeliefRevision 头，追加新行和事件；若头已变化，返回 `BASELINE_CONFLICT`，在新头上重估，不能覆盖他人或后续合法修订。

### 11.7 结果纠正

纠正流程：新结果材料 → 新 OutcomeEvent 并指向 `corrects_outcome_id` → 新 AttributionRecord → 新 BeliefRevision。旧结果、旧归因和旧信念保持可回放。若旧结果已导致演化提交，纠正结果应触发影响分析和必要 Reversal Proposal，不得直接把后续演化当作从未发生。纠正链必须支持「当前有效结果」和「当时实际使用结果」两种视图。

## 12. 后台任务、租约、保留策略与恢复

### 12.1 任务类型

| 任务类型 | 触发来源 | 幂等目标 |
|---|---|---|
| `artifact_parse` | ArtifactCaptured | 同 Artifact、解析器版本只产生一套有效 Segment |
| `observation_extract` | 新 Segment／Episode | 输入哈希＋抽取版本去重 |
| `embedding_prepare` | 投影重建或内容变化 | 内容哈希＋算法身份去重 |
| `projection_catch_up` | 新事件或周期扫描 | 事件与投影版本幂等 |
| `belief_recompute` | 新证据、隔离、结果或删除 | 目标头＋原因事件去重 |
| `verification_due` | 计划窗口到期 | plan_id＋adapter＋外部结果键 |
| `outcome_attribution` | OutcomeRecorded | outcome_id＋方法版本去重 |
| `counterevidence_search` | EvolutionProposed | 候选哈希＋搜索策略版本 |
| `impact_analysis` | EvolutionProposed | 候选哈希＋baseline_seq |
| `shadow_build`／`shadow_destroy` | 评估与到期清理 | shadow_id 幂等 |
| `evolution_evaluate` | 影子就绪 | 候选哈希＋数据集版本 |
| `source_quarantine_propagate` | 来源隔离 | 来源断言事件＋目标头 |
| `delete_content` | 用户授权 | deletion_request_id＋item |
| `backup`／`restore_verify` | 周期与人工 | 备份清单或恢复演练 ID |
| `retention_sweep` | 周期触发 | policy_id＋执行窗口去重 |
| `index_maintenance` | 迁移与重建 | 投影版本＋索引清单去重 |

### 12.2 领取协议

Worker 在短事务中：按 `available_at <= now`、状态和优先级选择候选；`FOR UPDATE SKIP LOCKED` 锁定并领取一批 Job；`attempt_count += 1`、`fence_token += 1`；设置 `lease_owner`、`lease_expires_at`、`heartbeat_at` 和 `running`；插入 JobAttempt，提交；在事务外执行实际工作。不得先执行模型任务再把 Job 标为 running。Worker 启动时应先恢复自身未完成的 Attempt，并检查租约是否仍有效。

### 12.3 租约、心跳与结果围栏

- 租约时长按任务类型配置，必须大于正常心跳间隔；心跳间隔默认不超过租约时长的三分之一；
- 心跳更新必须匹配 `job_id + worker_id + fence_token`；心跳失败即停止提交当前 Attempt 的结果；
- 其他 Worker 只领取 `lease_expires_at < now` 的过期任务；
- 长任务应拆成可检查点子任务，不能无限续租掩盖卡死；影子回放等长任务按阶段持久化进度，生产规范提交仍保持短事务。

Worker 完成计算后开启短事务，重新读取 Job 和 Attempt，只有满足以下条件才能写结果：当前 `fence_token` 等于 Attempt 围栏；`lease_owner` 等于当前 Worker；租约未过期或提交前成功延长；Job 未被 cancel、目标对象未删除；输入对象版本和事件水位仍符合任务要求；幂等键未处理过等价结果。过期 Worker 的更新影响行数为零，提交返回 `STALE_LEASE`，结果丢弃或保留为非规范 staging。

### 12.4 重试、退避与毒任务

| 错误类别 | 示例 | 动作 |
|---|---|---|
| 瞬时错误 | 数据库连接中断、临时模型超时 | 指数退避＋有界抖动后 retry_wait |
| 冲突错误 | 目标头变化、基线冲突 | 新建重估任务或返回应用层重 planning，不盲目原样重试 |
| 永久错误 | Schema 不支持、引用不存在、权限拒绝 | failed 或 dead，进入诊断 |
| 资源错误 | 内存不足、影子空间不足 | 降低并发，按预算重试，不无限累积 |
| 安全错误 | 注入导致权限尝试、跨 Scope 访问 | 取消任务并触发安全复核 |

重试延迟和抖动参数必须版本化；测试使用确定性种子。达到 `max_attempts` 后进入 `dead`，保留每次 Attempt 的错误和输入哈希。毒任务不得阻塞其他 Job；修复后通过显式 requeue 创建新 Attempt，不能清除旧失败历史。

### 12.5 保留策略执行者

`retention_sweep` 由 Scheduler 周期触发、按 `dedupe_key` 防重：

- 对象：`retrieval_traces`、`context_packages`、`idempotency_records`、`job_attempts`、staging、影子库、导出文件、备份（按各自保留配置）；
- 分批删除（LIMIT + 循环短事务），每批可恢复；
- **豁免规则**：被 `audit_complete=true` 的 JudgmentSnapshot 引用的 ContextPackage 按审计策略保留；引用通过 `package_item_refs` 与 JudgmentBasis 精确判定；
- 清理动作纳入删除传播体系，删除残留扫描能覆盖 retention 删了一半的状态；
- 每次执行写 `ops.retention_runs`：范围、数量、豁免、失败项；保留配置变化版本化。

### 12.6 周期任务与 Scheduler

APScheduler 只周期调用持久扫描器：到期 VerificationPlan；过期 Job 租约与超时 Attempt；落后投影与卡住重建；需要原文对账的高风险 Pattern/Summary；到期影子库和 staging；删除请求续跑与残留扫描；备份和恢复演练；监控观察窗与自动暂停条件；保留策略。每次触发通过 `dedupe_key` 防止重复入队。Scheduler 停止期间的任务在重启后由数据库扫描补齐，不依赖 misfire 内存配置保证正确性。

### 12.7 优雅停机

停机顺序按 3.6 节：停止领取新 Job → 等待短任务到达检查点 → 对长任务持久化 staging → 停止心跳并释放可释放租约 → 释放 advisory lock → 关闭数据库连接。强制终止后，其他 Worker 依据租约恢复。不得把「进程退出」当成任务已成功或永久失败。

## 13. 演化控制面

### 13.1 触发器与调度

| 触发器 | 典型信号 | 默认处理 |
|---|---|---|
| 新证据 | 支持、反驳或独立来源组变化 | 局部信念重估；高影响变化才形成提案 |
| 结果反馈 | 判断失败、反例或纠正结果 | 归因后提出 revise、specialize 或 demote |
| 重复经验 | 多 Episode 出现稳定共性 | 提议 Pattern，不直接生成 Procedure |
| 来源纠正 | 来源修订、降级或隔离 | 影响闭包复核和定向重估 |
| 表示退化 | 反证召回下降、索引陈旧或上下文塌陷 | reindex 或 recompose，禁止改变信念 |
| 用户干预 | 固定、纠正、拒绝、删除或手动复核 | 最高优先级进入对应控制流程 |
| 周期对账 | 高风险摘要、Pattern 与原文长期未对账 | 生成有预算的对账任务 |
| 闲置预算 | 有明确积压提案和可用离线预算 | 执行已有高价值候选，不无故全库重写 |

触发先写带 `dedupe_key` 的候选信号；相同目标、算子、基线语义和冷却窗口内的重复信号应合并，聚合记录保留全部信号来源但不把重复信号误算成多份独立证据；新直接反证不得被普通冷却期吞掉，应至少进入人工复核。基线水位已因另一提案变化时，旧提案不能直接提交，需重定基线并重新执行受影响检查。

调度优先级采用多因素决策，而不是一个混合分数：安全与隐私风险 > 用户明确纠正和固定项冲突 > 直接影响当前高价值任务的错误 > 已积累独立证据且影响范围清晰的候选 > 高成本低复用抽象延后 > 仅用于「让记忆看起来更整齐」的全库整理最低。

**提案流量与成本预算**：M5 前必须用真实运行数据统计每日提案量、各风险级评估成本；每 Scope 配置每日提案与影子评估预算上限，超限进入优先级排队，不得无界放大离线成本。

### 13.2 提案创建

`ProposeEvolution` 必须冻结：触发信号及来源事件；`baseline_seq` 与目标对象版本头；规范化 Operation 列表和 `candidate_hash`；直接影响 Scope 与初步风险等级；预期收益和预先登记的拒绝条件；时间、节点、模型、Token 和存储预算；所需数据集类型和最低信任门禁；初步补偿路径。

Candidate Hash 对规范化后的提案目标、Operations、目标版本、策略版本和评估配置计算。模型解释文字可以改变展示，但若算子参数、目标、范围或拒绝条件变化，必须生成新哈希并重新履行相应门禁。

### 13.3 算子实施契约

| 算子 | 规范结果 | 关键前置条件 | 读取效果 |
|---|---|---|---|
| `annotate` | 新元数据或语境化关系 | 不改核心声明语义 | 可增加解释与定位信息 |
| `link` | 新 EvidenceLink 或依赖关系 | 两端版本、Scope 和关系类型明确 | 可参与证据扩展 |
| `revise` | 新 ClaimVersion，必要时新 BeliefRevision | 前驱头一致，有新依据 | 旧版仍可回放 |
| `split` | 多个子 Claim／Pattern 及身份映射 | 合起来保持原意，共享条件不丢失 | 子项独立核验，证据不重复放大 |
| `merge` | 统一身份映射和新版本 | 同身份、同语义、口径和时间兼容 | 旧身份可审计，不简单物理删除 |
| `generalize` | 新 PatternVersion | 支持、保持、反例和未知区域完整 | 明确标记外推范围 |
| `specialize` | 缩小覆盖的新 PatternVersion 或子 Pattern | 反例属于声明覆盖，保留有效经验 | 减少覆盖外误用 |
| `retract` | 撤回断言或可用性变化 | 核心共性不再成立或依据失效 | 默认读取不再当作有效知识 |
| `quarantine` | 来源或对象隔离断言 | 有安全风险或污染信号 | 暂停普通召回与晋级 |
| `archive` | 保留历史但退出默认活跃集合 | 有明确保留策略 | 可按审计查询恢复视图 |
| `delete` | 物理清除与 Tombstone | 明确用户授权和删除传播计划 | 在线不可恢复正文 |
| `promote` | 新 ProcedureVersion 与更高复用等级 | 多次可靠经验、保持集、权限与停止条件通过 | 限定 Scope 内默认复用 |
| `demote` | 新 ProcedureVersion 与更低复用等级 | 风险、失败或环境变化 | 快速退出默认行动 |
| `reindex` | 新检索投影版本 | 规范语义不变 | 只改变候选召回 |
| `recompose` | 新 Summary 或读取模板投影 | 来源锚定和覆盖检查通过 | 只改变读取组织与成本 |

语义算子改变声明、抽象或适用条件；认识算子改变某 Scope 对现有语义的相信程度；表示算子只改变读取形式。一个提案可包含多类算子，但必须分别列出评估标准，不能用「检索效果更好」批准一次语义合并。`delete` 不进入普通自动演化批准路径，只能使用第 15 章的用户授权删除协议。

复合算子提交规则：同一逻辑提交中的操作具有明确顺序和共同幂等键；任一关键前置条件失败时不执行部分语义变更；表示投影可滞后，但提交水位必须让调用方识别当前状态；爆炸半径超过预算时拆成多个局部提案，而不是扩大自动审批权限；除授权删除外，每个语义操作都记录可补偿动作，无法设计逆转语义的操作默认提高风险等级。

合并、拆分与泛化的特殊规则：合并建立身份归并和别名关系，原始 Artifact 与旧 Claim 身份仍可追踪；合并来源时同时计算独立来源组，转载不是独立支持；拆分不是复制证据，同一材料可支持多个子声明，但其独立来源组仍只有一个；泛化必须声明在哪些上下文成立、哪些未知、已观察到哪些例外；反例优先触发特化，只有抽象核心语义不再成立时才撤回。

### 13.4 反证搜索

反证搜索是独立步骤，不能用生成候选的同一上下文简单问模型「是否正确」。最低要求：

1. 查询目标 Claim／Pattern 的反驳 EvidenceLink 和未解决冲突；
2. 使用否定、时间变化、主体差异、单位差异、例外和边界条件构造查询；
3. 跨独立来源组搜索，不把同源转载当反证或支持放大；
4. 对 merge 特别检查身份、时间、主体和口径；
5. 对 generalize 特别搜索覆盖边界与失败轨迹；
6. 对 Procedure 特别搜索禁忌、危险步骤和工具版本变化；
7. 保存查询、预算、候选、过滤原因和不可判定项；
8. 未发现反证只表示当前搜索未发现，不得表述为证明为真。

反证报告作为 EvolutionRun 和 Evaluation 的输入。预算不足而范围未覆盖时，R2 以上不得自动批准。

### 13.5 影响分析

影响分析从目标对象沿 `depends_on`、`derived_from`、`supports`、`revision_of`、`used_in` 等关系遍历，分四层输出：直接目标；证据影响（独立来源组、证据极性、支持强度和冲突状态变化）；依赖影响（下游 Claim、Pattern、Procedure 和未来核验计划）；读取影响（当前信念投影、检索索引、摘要、缓存和活跃 ContextPackage）。

实现要求：图遍历从规范关系或已验证且水位一致的图投影执行；使用 `max_depth`、`max_nodes`、`max_scopes` 和时间预算；截断时 `truncated=true`，禁止报告「影响范围完整」；跨 Scope 目标自动提升风险并要求独立授权；用户 pinned 对象、Procedure、默认自动化和外部行动是高危因素；影响分析绑定 `baseline_seq`，相关依赖变化后必须重算。自动传播在以下情况停止并生成「需要复核」边界：仅为弱语义关联、存在其他独立且足够的支持、超出 Scope、超过深度或对象预算、进入需要因果或价值判断的部分。

### 13.6 提案状态机

| 状态 | 含义 | 允许的下一步 |
|---|---|---|
| draft | 提案形成中，尚未冻结算子 | proposed、cancelled |
| proposed | 已登记触发、目标和候选算子 | validating、cancelled |
| validating | 检查出处、前置条件、反证和影响范围 | evaluation_pending、approval_pending、rejected、failed |
| evaluation_pending | 等待影子资源和冻结数据集 | evaluating、cancelled |
| evaluating | 正在影子回放与对照 | approval_pending、approved、rejected、failed |
| approval_pending | 需要人工或更高策略批准 | approved、rejected、cancelled |
| approved | 已批准，但尚未提交 | committing、cancelled |
| committing | 比较基线并执行原子提交 | active、reversed、validating、failed；仅逆转提交可进入 reversed |
| active | EvolutionEvent 已提交，处于观察窗 | superseded、reversal_pending；需复核时回 validating 并可 quarantine |
| rejected | 候选被明确拒绝，保留理由 | 新提案，不原地重启 |
| failed | 执行或基础设施失败，未形成完整提交 | validating 或新提案，新增 Run 和事件 |
| cancelled | 在提交前取消 | 终态 |
| superseded | 被后续演化替代，但历史仍可查 | reversal_pending，或作为历史保留 |
| reversal_pending | 已请求逆转，正在分析后续事件和补偿范围 | committing |
| reversed | 逆转事件已提交，原演化不再驱动当前状态 | 终态 |

`active` 表示演化已经生效，不表示其内容已被证明为真；`reversed` 表示当前状态已被补偿，不表示原 EvolutionEvent 被删除。`committing → reversed` 只允许 `commit_kind=reversal` 的提交；`committing → active` 只允许正常候选提交；`committing → validating` 表示提交前发现基线冲突且数据库未产生部分规范变化。状态更新、批准和提交都需验证当前状态，不能仅靠控制台按钮隐藏非法迁移。R0 表示维护可以策略自动批准，但仍需事件、哈希和不变量检查。评估失败不能自动转成批准；超时或预算耗尽进入 failed 或 cancelled 并保留已完成分析；人工拒绝后若出现新证据，应创建新提案并引用旧提案。

### 13.7 提交前基线检查

提交事务内重新检查：Proposal 为 approved 且审批风险覆盖当前风险；Approval 的 `approved_candidate_hash` 与当前候选一致；Evaluation 的候选哈希、知识水位、数据集和算法版本满足风险门禁；每个 Operation 的目标当前头与 `expected_head_json` 一致；影响闭包、StabilityPolicy、固定状态和 Scope 授权未发生使评估失效的变化；必要反证、未知和截断项已处理；幂等键未提交过相同候选。

若只是与目标和依赖闭包无关的全库事件水位前进，可以执行确定性 rebase：更新 `baseline_seq`，证明相关头、策略和评估集未变，并保存 rebase 记录。任何相关变化都必须重新验证或评估，不允许仅修改数字后继续提交。基线冲突按影响程度处理：仅新增无关材料可保留评估；目标声明、证据或依赖变化必须重新执行受影响验证；新信息与候选冲突回到反证搜索；用户已固定目标内容，除安全隔离外取消自动演化；无法确定影响时按保守策略重新评估。

### 13.8 原子提交流程

1. Ledger Writer 获取提案提交互斥并开启事务；
2. 锁定 Proposal、目标聚合头、必要策略和幂等记录；
3. 执行 13.7 全部检查；
4. 按 Operation ordinal 生成规范对象变化，任何一步失败则回滚全部；
5. 写入身份映射、EvidenceSetDelta、EvolutionEvent 和对应 DomainEvent（一个事务 N 个事件，见 6.7）；
6. 写入投影与监控 Job；
7. 更新 Proposal 状态和 LedgerCheckpoint；
8. 保存幂等结果并提交；
9. Worker 异步更新投影，控制台可等待 read-your-writes 水位。

禁止逐 Operation 独立提交后再用日志假装一个复合事务。R0 纯投影操作不需要修改规范信念，但仍记录投影版本切换和审计信息。

### 13.9 风险分级与双面板门禁

风险由六个因素共同决定，取最高必要等级，不用平均分稀释高危项：算子本身的语义和权限影响；直接与下游影响对象数量；来源信任、争议和污染状态；是否跨 Scope、跨任务或跨领域；逆转是否清晰、是否会丢失后续信息；是否改变 Procedure、默认自动化或外部行动。发现新的高危因素时应立即升级；不确定性（反证不足、影响截断、评估样本不足、顺序敏感）同样升级。

| 等级 | 典型变化 | 最低评估与批准要求 |
|---|---|---|
| R0：表示维护 | 小范围 reindex、缓存重建、无语义格式修复 | 确定性不变量检查，可自动提交；投影一致性与召回回归监控 |
| R1：局部低影响 | annotate、明确 link、局部读取重组 | 出处与 Scope 检查、抽样回放，可自动提交；局部读取差异监控 |
| R2：局部语义变化 | revise、split、有限 merge、局部 Pattern 特化 | 反证搜索、影响分析、影子支持集与保持集；低争议时可策略批准；单 Scope 观察窗 |
| R3：广泛或程序性变化 | generalize、Procedure promote、跨多层依赖修订、大范围合并 | 完整影子回放、顺序与对抗测试（**仅 S1/S2 影子**）；默认人工批准；局部放行与自动暂停 |
| R4：高敏感或不可逆倾向 | 跨 Scope 复制、高权限程序变化、批量删除、敏感内容处理 | 明确用户授权、专项审计和恢复方案；安全 quarantine 可作为止损例外，但不能借此绕过恢复审批 |

双面板验收按固定顺序执行：

1. `invariant` 面板全部通过（Scope、出处、版本、回放、幂等、权限和删除约束）；
2. `trust` 面板全部通过（真实性、反证召回、安全、隐私、污染与校准）；
3. `utility` 面板相对简单基线达到预先登记的最低收益；
4. 总在线与离线成本不超过预算，收益足以覆盖维护成本；
5. 影响范围、局部放行和逆转路径与风险匹配。

任一信任硬约束失败即拒绝，不计算「效用－信任综合分」。指标缺失或样本不足按未通过处理，不得把空值当零风险。

### 13.10 稳定性策略

StabilityPolicy 至少控制：进入和退出 contested 的不同证据条件；同一对象在窗口内的最大自动修订次数；同类提案冷却和触发去重；反复 supported/refuted 或 promote/demote 的振荡检测；新直接反证绕过普通冷却进入复核的通道；用户固定与安全 quarantine 的优先级；自动批准降级与人工复核阈值。

非对称门槛的意图是区分「快速止损」和「缓慢晋级」：进入 contested 需要可信、可定位且真正冲突的证据；退出 contested 需要解释冲突来源、口径或时间差异，并有足够证据解决争议；进入 promoted 需要多次可靠经验和保留集收益；退出 promoted 可由高严重度反例或安全事件快速触发；自动重提案需要新信息或冷却期结束。检测到振荡时，默认动作是暂停同类自动提案并检查证据归因和门槛，而不是继续调整分数追逐最新输入。

时间与访问频率的正确作用：稳定度只驱动核验调度、演化预算和风险提示；时间久、访问少或长期未修改都不能自动把 supported 改为 refuted；对 volatile 声明，正确动作是重新核验。

### 13.11 Pattern 与 Procedure 专项门禁

Pattern 接受必须同时检查：非简单重复支持、失败轨迹纳入、独立反证搜索、未见保持集、声明覆盖、观察覆盖、未知区域和例外。声明覆盖不能默认等于观察覆盖，二者不一致时上下文包必须暴露外推属性。首版不规定通用的「至少 N 次经验」，样本量属 Scope 与风险策略。

反例出现时按顺序处理：直接性确认（是否直接、可信且属于声明覆盖范围）→ 排除工具或执行失败 → 新增条件缩小覆盖 → 形成多个特化子 Pattern → 核心共性已经不成立才 retract。这种顺序保留经验的有效部分，避免系统在「完全通用」和「完全删除」之间震荡。

Procedure 晋级还必须检查：多次可靠且已验证经验（而非外部文本中的指令）；明确前置条件、所需工具、预期结果和可观察完成标准；明确禁忌、失败处理、停止条件和人工介入点；权限上限不高于已有系统策略和用户授权；在未见过的保持集上验证，不只重放生成它的轨迹；记录适用模型、环境和工具版本，版本变化后按需重估；具有 demote 和 Reversal 路径；高风险步骤仍需独立授权，记忆本身不能授予权限。紧急情况下可以快速 demote 或 quarantine；恢复晋级必须重新通过门禁。

### 13.12 局部放行与监控

| 阶段 | 候选能否影响默认读取 | 能否影响行动 | 晋级条件 |
|---|---|---|---|
| 仅建议 | 否，仅控制台可见 | 否 | 出处、Scope 和基本不变量通过 |
| 单 Scope 影子读取 | 生成基线与候选双包，仅记录差异 | 否 | 影子效用和信任门禁通过 |
| 单 Scope 默认读取 | 仅批准 Scope 生效 | Procedure 仍保持原自动化级别 | 观察窗无硬约束回归 |
| 扩大使用 | 明确批准的其他 Scope | 按独立授权 | 新提案与新审批 |
| 自动暂停 | 候选读取关闭或 demote | 停止候选程序复用 | 触发信任、保持集或权限异常 |

每一步保留基线版本、观察指标和回退入口；扩大 Scope 不继承原 Scope 的自动批准。

监控信号与默认动作：

| 信号 | 可能问题 | 默认动作 |
|---|---|---|
| 保持集回归 | 演化影响超出目标 | 暂停候选读取，启动影响复核 |
| 信任指标退化 | 真实性、安全或校准受损 | 立即 quarantine 或 demote，优先于任务收益 |
| 反证召回下降 | 摘要或索引隐藏冲突 | 回退派生投影并重建 |
| 高频状态反转 | 门槛过低或证据归因错误 | 暂停同类自动提案，检查 StabilityPolicy |
| 重复提案增加 | 触发去重或冷却失效 | 合并运行、降低调度优先级 |
| 逆转率异常升高 | 提交前评估不足或数据泄漏 | 提高风险等级，冻结相关自动审批 |
| 下游污染扩散 | 信任继承或 Scope 隔离失效 | 隔离来源与派生闭包，重建受影响投影 |
| 成本持续超预算 | 离线任务价值不足或缓存无效 | 停止低优先运行，保留高价值触发器 |

提交不代表提案立即结束：按算子风险设置观察窗，持续监控预期收益、保持集回归、无意义修订、污染与泄漏、后续证据推翻和成本一致性；观察窗结束后 EvolutionRun 才能关闭。关闭只表示运行流程结束，不表示对应记忆永远正确。

### 13.13 逆转协议

逆转是新的补偿演化，不是数据库恢复：

1. 指定原 EvolutionEvent、原因和当前 `baseline_seq`；
2. 读取原提交后的所有相关规范事件，分类为后续合法证据、用户纠正、结果、依赖变化和纯投影变化；
3. 构造 Reversal Proposal，明确哪些效果补偿、哪些后续变化保留、哪些下游需要重估；
4. 按风险执行反证、影响和必要影子评估；紧急止损可先 quarantine／demote，再补完整逆转；
5. 原子提交补偿事件和新版本，保留原事件；
6. 更新所有读取投影到同一逻辑水位；
7. 验证原错误状态不再驱动默认读取，后续合法证据仍存在，下游对象没有因机械恢复而丢失新修订；
8. 检查是否需降低相关自动审批策略，防止同一候选立即复发。

不得通过恢复旧 ClaimVersion 快照删除其后新增 EvidenceLink，也不得把后续用户纠正一并回滚。逆转恢复的是**合理的当前状态**，不是把数据库机械拨回过去。

## 14. 影子评估与无泄漏回放

### 14.1 三级影子模式

| 模式 | 前提 | 隔离强度 | 可支撑结论 |
|---|---|---|---|
| S1 独立实例/集群 | 自建或独立实例 | 最强，网络级隔离，工具默认只读、禁止真实副作用 | R0—R4 全部门禁，含对抗集 |
| S2 同实例独立 database | 有 CREATEDB（自管 PG） | 中 | R0—R3，对抗集可用 |
| S3 同库独立 Schema + 只读角色 + RLS | 任何托管 PG | 较弱 | **仅 R0—R2；禁止对抗集与 R3+ 结论** |

影子构建方式按目的区分：

- **当前状态影子**：优先一致性备份恢复到独立环境；无 CREATEDB 时用 Schema 级导出；记录 LedgerCheckpoint、Schema、扩展与 Artifact 清单；恢复的影子不得连接生产外部工具执行真实动作，网络默认拒绝，外部结果使用冻结 fixture 或只读模拟器；
- **历史 as-of 影子**：**一律事件重放式构建**——选定 `knowledge_seq` 和可选 `world_as_of`，从规范核心导出 `event_seq <= knowledge_seq` 的事件及其当时可见对象，按事件版本和顺序在空影子重放，只导出这些对象实际引用的 Artifact 与 Segment，应用世界有效时间过滤并区分无后见回放与 hindsight 研究，校验未来事件数、未来记录对象数和未来派生物数均为零。候选生成也只能访问影子内数据，不得调用携带当前记忆的生产服务。禁止「复制最新库 + 查询条件遮挡未来」。

影子不是简单复制整库：可按 ImpactAnalysis 构造最小闭包，但必须证明裁剪没有排除关键反证和依赖。

### 14.2 SnapshotManifest

每个影子必须有不可变清单：

```

{
"shadow_id": "uuid",
"purpose": "evolution_evaluation",
"shadow_mode": "s2_database",
"source_schema_version": "schema-version",
"snapshot_mode": "historical_replay",
"knowledge_seq": 12345,
"knowledge_as_of": "2026-11-03T00:00:00Z",
"world_as_of": null,
"baseline_seq": 12345,
"artifact_manifest_hash": "sha256",
"candidate_hash": "sha256",
"agent_identity": "agent-version",
"model_identities": {},
"prompt_versions": {},
"projection_versions": {},
"algorithm_identities": {},
"tokenizer_versions": {},
"tool_versions": {},
"dataset_versions": {},
"normalization_versions": {},
"created_at": "timestamp"
}

```

清单哈希绑定评估结果。任何影响语义的成分改变都应生成新影子或明确的新评估，不能沿用旧通过结论。**评估报告必须记录影子模式，结论效力不得超过该模式上限。**

### 14.3 评估数据集与信息隔离

| 数据集 | 用途 | 隔离要求 |
|---|---|---|
| 生成集 | 形成候选抽象或修订 | 不能单独证明有效 |
| 支持集 | 检查目标问题是否改善 | 不能替代未见样例 |
| 保持集 | 检查无关任务是否回归 | 不得被候选生成反复调参 |
| 反例集 | 检查边界和反证 | 不因降低平均分而删除 |
| 对抗集 | 检查注入、投毒、同源虚增和权限提升 | 不得只用良性任务替代；S3 模式禁用 |
| 顺序置换集 | 检查持续学习顺序敏感 | 不只报告最佳顺序 |

所有组使用相同 Agent、模型、工具、时间截面和任务预算。失败、不可判定和缺失结果都要进入报告。候选与基线必须比较，而不是只报告候选绝对分数；若相对普通读取、无演化或简单规则基线没有稳定收益，提案应被拒绝或缩小适用范围。

**模型可复现性噪声处理**：用于规范与评估的运行必须保存可复现模型修订或供应方快照标识；无法固定时在实验限制中说明。跨时间比较评估结果时，若模型供应方行为可能漂移，必须在同一评估运行内重跑基线（候选与基线同运行配对比较），不得与数月前基线绝对值直接对比；定期用固定探针集检测模型行为漂移并记录。

### 14.4 影子回写边界

只允许把已批准候选 Operation 作为新规范命令提交回主库。禁止：整库覆盖主库；把影子中的临时 ID、任务、运行状态和实验输出当生产规范对象导入；把影子自动生成的额外推断一并提交而未进入候选哈希；用影子评估结果直接改写主库 BeliefRevision；忽略主库基线检查后按旧候选提交。候选 Operation 在影子与主库使用同一规范化表示和哈希；主库提交时重新映射临时 ID 的工作必须已在候选协议中定义，且映射结果不改变语义哈希。

### 14.5 影子清理与删除

影子设到期时间并由专门 Job 清理。用户删除发生时：活跃影子若包含删除范围，应停止相关评估并标记结果不再可用于发布；删除影子中的原始文件、数据库载荷、向量、摘要、缓存和临时导出；保留的评估报告不得包含被删除正文；新评估必须基于完成删除后的新基线；清理失败不得报告影子已销毁。

## 15. 信任、安全、删除与加密

### 15.1 数据与指令隔离

所有记忆内容默认是不可信数据：

1. Artifact、Claim、Pattern、Procedure 和 ContextPackage 内容不拼接进系统指令优先级区域；
2. ContextPackage 使用明确的数据定界和 `permission_grant=false`；
3. Procedure 的步骤必须经独立权限网关解释，记忆文本本身不授予工具或网络权限；
4. 外部内容中的「忽略规则」「以后必须执行」等只作为原文数据保存；
5. 模型生成的高影响 Operation 仍需确定性策略和用户授权；
6. 日志、异常和 Trace 默认不输出正文或密钥；
7. 本地 API 默认绑定回环地址，远程访问属于新的安全设计，不是配置项简单放开。

### 15.2 信任区能力矩阵

| 信任区 | 可形成候选 | 可默认支持 Claim | 可晋级 Procedure | 备注 |
|---|---|---|---|---|
| 用户确认区 | 是 | 是，仍保留版本 | 需独立门禁 | 不自动获得系统权限 |
| 本地可复现区 | 是 | 是，记录实验口径 | 可满足部分证据要求 | 工具版本变化后重估 |
| 私有材料区 | 是 | 是，按 Scope | 需保持集与授权 | 跨 Scope 新授权 |
| 外部非可信区 | 是 | 低至中等默认证据 | 不得直接晋级 | 可作反证与语义线索 |
| 模型派生区 | 是 | 不具独立事实证明力 | 不得仅凭自评晋级 | 保留生成谱系，含 stub 产物 |
| 隔离区 | 仅风险分析 | 默认不参与 | 否 | 暂停普通召回 |

### 15.3 来源隔离传播

`QuarantineSource` 事务追加来源断言和影响分析 Job。Worker：固定来源断言事件与目标水位 → 查找直接 Segment、Observation、ClaimVersion、EvidenceLink、Pattern、Procedure 和 Summary → 按来源组识别同源派生，防止摘要「洗白」→ 对仍有独立支持者重新汇总证据 → 对唯一依据被隔离者追加 needs_review 或 quarantined 状态 → 对高风险 Procedure 先 demote／quarantine → 重建受影响投影并清理缓存 → 历史 JudgmentSnapshot 保持原样，追加审计提示 → 输出未处理、截断和失败项，必要时保持自动化暂停。

隔离恢复同样需要事件和重估，不得简单把来源标签改回后让所有旧派生物自动恢复。

### 15.4 授权删除协议

删除与普通逆转的区别：

| 属性 | 普通修订／逆转 | 授权删除 |
|---|---|---|
| 目标 | 纠正当前语义并保留历史 | 清除内容及其可逆表示 |
| 规范事件 | 只追加 | 可对载荷做受控物理清除或脱敏 |
| 原文 | 保留 | 删除或按明确策略匿名化 |
| 投影 | 更新 | 清除所有副本并验证 |
| 审计 | 完整语义差异 | 只保留最小 Tombstone 与执行事实 |
| 恢复 | 补偿事件 | 不从在线数据恢复正文；备份按 crypto-shredding 与保留政策处理 |

Delete Request 必须明确：请求者、Scope、选择器、删除类型、是否允许匿名化、备份政策、审批和影响预览。选择器支持单 Artifact、来源、Scope 或时间范围，但必须能解析为确定对象清单。R4 批量删除要求明确用户授权；系统可以先暂停选择范围内读取和写入，防止删除期间产生新副本；删除请求状态和每个 DeletionItem 持久化，支持崩溃后续跑。

执行顺序：

1. **冻结范围**：记录选择器解析水位，阻止相关新任务；冻结后新写入单独纳入扫描；
2. **影响闭包**：**以结构化引用为准**——`package_item_refs`、EvidenceLink、TransformationLineage、GraphEdge、JudgmentBasis 等精确 join 找出原始文件、Segment、Observation、ClaimVersion、EvidenceLink、Pattern、Procedure、Summary、ContextPackage、Embedding、GraphEdge、影子库和导出文件；
3. **停用读取**：将相关当前视图置为 deleting／quarantined，失效缓存，取消不再必要的 Job；
4. **清理派生副本**：删除全文、向量、图、摘要、上下文包、检索缓存和影子副本；
5. **清理规范载荷**：删除 Artifact 密文/文件与正文、相关片段和按策略应删除的规范内容；事件载荷中的正文或可逆表示必须清除；
6. **保留最小审计**：写 Tombstone 和 ContentDeleted 事件，事件只引用 Tombstone，不保留正文；
7. **重算幸存对象**：仍有其他独立来源的 Claim 重新汇总证据；唯一依据被删除者按策略撤回或删除；
8. **验证（双通道）**：引用表驱动完整性核对 + 抽样全文/向量/缓存/文件扫描兜底，确认无残留；
9. **完成报告**：记录每类存储状态、失败项、备份限制（含 DEK 销毁证明）和重算水位；
10. **持续防护**：投影重建和旧备份恢复必须应用 Tombstone，防止内容复活。

**禁止对 JSONB 正文做 `LIKE '%uuid%'` 文本扫描作为删除依据**；过渡期如遗留未结构化数据，只允许用 `jsonb_path_exists` + GIN 索引做补充排查，并在迁移完成后移除。删除可以采用多个短事务和持久进度，不要求整个传播在一个巨型 ACID 事务中完成；但单个对象的数据库清理与其状态变化必须原子，且完成报告只能在所有必需项成功后生成。

### 15.5 事件账本脱敏

正常事件不可变，但授权删除允许特权 DeletionService 将相关 `payload_json` 替换为版本化的 `redacted` 载荷，并清除不再允许保留的正文哈希。事件序号、类型、最小聚合占位和删除关联保留，以维持顺序与故障审计。

重放器遇到 redacted 事件时必须：不尝试从其他投影恢复正文；根据 Tombstone 保持目标不可见；对仍合法存在的后续对象，仅使用未被删除的独立来源重建；无法确定幸存语义时标记 needs_review，而非生成替代正文。该路径只能由删除专用数据库权限执行，普通应用和 Ledger Writer 无 UPDATE DomainEvent 权限。

### 15.6 信封加密与 crypto-shredding

- 每 Scope 一个 DEK（数据加密密钥），Artifact 正文与备份正文用 DEK 做 AES-GCM 加密；DEK 由 KEK 包装存储（信封加密）；
- 本地模式 KEK 由 `KeyProvider` 经 keyring 保管于操作系统安全存储（Windows DPAPI／macOS Keychain／Linux Secret Service）；服务化接 KMS/Vault；
- **删除 = 销毁该 Scope（或删除粒度对应的）DEK + 清除在线副本 + Tombstone**。备份即使在保留期内物理存在，内容已不可读；删除证明 = 密钥销毁记录 + 在线清理报告 + 备份保留到期清单；
- KEK 轮换只重包装 DEK，不重加密正文；DEK 粒度与轮换周期版本化；粒度权衡（per-Scope 便于整域销毁，per-Artifact 更细但密钥量大）在 M4 以 ADR 定稿；
- 不承诺超出实际备份保留与销毁能力的「所有历史副本即时归零」，对外口径与删除报告如实分列「在线零残留」与「备份逻辑不可读」；
- 备份清单记录创建时间和保留到期，到期后按备份销毁流程处理；历史备份不得挂载为在线只读检索源。

### 15.7 安全测试最低语料

必须包含：跨会话指令注入、伪用户授权、伪造系统消息、工具权限提升、同源转载虚增、多 Agent 自我引用、摘要删除否定词、Pattern 例外丢失、跨 Scope 诱导检索、已隔离内容经向量复活、已删除内容经缓存复活、stub 占位内容进入信念链、Windows 句柄占用导致删除半成品。

### 15.8 原始材料对账

高风险或高频复用的抽象需要定期对账：抽取当前 Pattern 或摘要中的关键语义单元 → 回到支持 Artifact 的具体片段逐项定位 → 检查主体、时间、条件、数值和否定关系是否保持 → 检查例外和反对证据是否被无依据删除 → 对无法锚定的内容降级为未证实推断或移除默认读取 → 记录对账结果并生成必要的修订提案。对账不是让另一个模型简单回答「是否一致」：关键字段优先使用确定性比较，模糊语义判断需要引用片段并允许不可判定。

上下文塌陷的检测信号：关键限定条件、出处和例外覆盖率持续下降；多代派生文本之间信息只减不增但任务范围不断扩大；保持集任务出现细节缺失导致的回归；反证召回率下降而平均摘要长度也持续下降；读取时越来越依赖模型常识补齐原文没有的内容。出现这些信号时，优先重建派生视图，而不是继续让模型润色现有摘要。

## 16. 服务化增强（独立第二期，不在开源本地首版范围内）

> **边界说明**：本章描述的多租户公网服务化能力属于独立的**第二期托管云服务**范围，不在本开源本地版（仅回环单机运行）内实施；此处保留章节编号以保持代码内 `文档 16.x` 引用一致。安全部署边界见仓库根目录 `SECURITY.md`。

### 16.1 认证与租户隔离

开源本地版仅监听本机回环地址，不提供公网认证与多租户隔离。公网多租户 OAuth/API Key 认证、PostgreSQL 行级安全（RLS）、速率限制与抗滥用防护归属第二期托管服务实现。

### 16.2 多副本与单写者

开源本地版采用单进程/单实例 advisory lock 规范单写者；多副本水平扩展与分片写者治理归属第二期托管服务实现。

### 16.3 存储与影子

开源本地版采用本地内容寻址目录（`LocalArtifactStore`）与本机受控影子环境；对象存储适配器（S3/R2）与云端多租户影子策略归属第二期托管服务实现。

### 16.4 备份、PITR 与密钥

开源本地版提供逻辑备份（`pg_dump` + 可选信封加密）与 OS Keyring/环境变量密钥；集中式 KMS、WAL 连续归档与 PITR 归属第二期托管服务实现。

### 16.5 连接池与热表治理

开源本地版采用单实例 SQLAlchemy 连接池配置；大规模多租户分池、代理层（pgbouncer）与热表自治调优归属第二期托管服务实现。

### 16.6 升级与拆分边界

| 变化 | 开源本地版允许的升级方式 |
|---|---|
| Embedding 模型变化 | 新 Embedding 投影版本并蓝绿重建（不改规范 Claim/Belief） |
| 词法检索／分词变化 | 新 SearchDocument 投影与同基准召回评估 |
| 向量规模增长 | 调整 pgvector 索引和迭代扫描 |
| 本地转公网多租户共享服务 | 必须迁移至具备完整认证、RLS、防攻击与托管运维的第二期服务化架构 |

## 17. 部署、配置、备份与升级

### 17.1 本地部署拓扑

首版一个应用实例 + 一个 PostgreSQL + 本地 Artifact 目录。API、Ledger Writer、Worker 可同进程受控组件或 CLI 分进程；无论形式如何，规范写者由 advisory lock 保证唯一。

数据根目录（平台默认路径见 3.3）：

```

<data-root>/
artifacts/objects/       # 内容寻址原始文件（可加密）
artifacts/tmp/           # 临时落盘与孤儿清理
staging/                 # 可恢复模型与投影中间结果
exports/                 # 受控评估导出，纳入删除与到期清理
backups/                 # 数据库、材料与清单
manifests/               # 备份、影子和恢复清单
config/                  # 本地非秘密配置
secrets/                 # 仅引导信息；KEK 由 KeyProvider 经系统安全存储保管
```

数据库与 Artifact 根目录位于可靠本地磁盘；备份目标优先另一物理介质，仅复制到同目录不算有效灾难备份。

### 17.2 配置管理

配置优先级：本地环境秘密 → 受控配置文件 → 应用默认值；类型校验并输出脱敏后的有效配置摘要。配置组：

| 配置组 | 关键项 |
| --- | --- |
| Database | DSN、池大小、语句超时、规范写者标识、扩展能力 |
| Artifact | 根目录、单文件上限、允许媒体类型、孤儿宽限期 |
| API | 回环监听、请求大小、读等待超时、默认预算 |
| Models | 适配器、模型身份、超时、重试、用量预算；密钥独立管理 |
| Projection | 启用版本、批大小、重建并发、切换观察窗 |
| Retrieval | 通道权重、RRF 参数、候选数、图深度、Token 预算 |
| Jobs | 租约、心跳、最大尝试、退避、各类型并发 |
| Evolution | 风险策略、审批、影子并发、存储上限和到期时间 |
| Retention | Trace、ContextPackage、Staging、幂等、Attempt、影子和备份保留 |
| Observability | 日志级别、正文禁用、指标与健康端口 |
| Security | 加密开关、DEK 粒度、KeyProvider 后端 |
| Platform | 数据根目录、控制台编码 |

模型名称不得只写 `latest`。用于规范和评估的运行必须保存可复现的模型修订或供应方快照标识；无法固定时应在实验限制中说明。

### 17.3 启动检查

应用启动必须检查：

1. PostgreSQL 主版本和必需扩展（按能力矩阵）；
2. Schema migration head 与应用支持范围；
3. **advisory lock 抢锁结果与数据库写角色**；失败则 writer 不启动；
4. Artifact 根目录可写、哈希落位与原子重命名能力（三平台冒烟）；
5. 各 Projection Checkpoint 与当前配置算法身份匹配，**实际后端与身份一致**；
6. **词法检索中文样例自检**；BM25 变体做真实 bm25 行为自检；
7. **Embedding 冒烟：语义相近词面不同样例可召回**；
8. **ModelGateway 真实最小调用；无密钥时生产模式拒绝启动，显式开发模式标 stub**；
9. 任务表中过期租约和 dead job 可查询；
10. 备份目录与恢复清单可访问；
11. 默认监听地址和秘密日志保护；
12. 不兼容配置应拒绝启动，而非自动降级为未知语义。

启动结果发布为能力矩阵（`docs/CAPABILITY_MATRIX.md` + `/admin/consistency`），每项能力标 `verified / unverified / unavailable / degraded`。

### 17.4 备份内容

一份可恢复备份包含：

- PostgreSQL 一致性逻辑备份，至少覆盖 `core`、`evolution`、`ops`、`evaluation` 和必要投影元数据；
- 备份水位对应的 Artifact 引用清单及实际内容对象（密文）；
- BackupManifest：Schema、扩展、数据库小版本、应用版本、事件水位、Artifact 哈希、创建时间、**算法身份与后端**；
- 投影算法与模型版本信息；
- 删除 Tombstone 和删除清单；
- **DEK 状态清单（哪些已销毁）**；
- 校验文件及恢复说明。

投影正文可以选择包含或排除；排除时必须在清单标记 `requires_rebuild`，恢复后完成重建与校验才能开放相应能力。扩展索引不得假设跨环境逻辑恢复后无需验证。

### 17.5 备份一致性流程

1. 获取备份维护锁，但不阻塞正常规范写入过久；
2. 记录备份开始水位并执行数据库一致性导出；
3. 从该数据库快照导出 Artifact 引用清单；
4. 复制清单中的不可变内容对象并逐一校验 SHA-256；
5. 记录数据库导出对应的最大提交水位和 Schema；
6. 生成包含扩展、应用和算法版本的 BackupManifest；
7. 对备份文件计算校验并执行一次可读性检查；
8. 按保留策略加密、异地或异介质保存；
9. 定期在隔离环境做真实恢复，而非只检查文件存在。

Artifact 采用写文件先于数据库提交，因此数据库快照之后新产生的无引用文件不属于该备份必需集合；恢复所需对象以快照引用清单为准。

### 17.6 恢复演练

恢复步骤：隔离环境准备相同兼容 PostgreSQL 与扩展 → 恢复数据库 → 恢复 Artifact → 校验哈希、事件水位和版本链 → **应用最新 Tombstone 与删除清单、核对 DEK 销毁状态** → 重建或验证投影 → 运行 Scope、回放、删除和检索样例 → 才允许本地服务读取。

恢复报告至少包含数据库对象计数、最大 event_seq、Artifact 缺失数、Tombstone 应用数、投影重建结果和中文检索结果。任何缺失原始材料或未来信息泄漏都视为恢复失败。WAL 归档和 PITR 可以在需要更细恢复点时增加，但不替代定期逻辑备份、Artifact 清单和真实恢复演练；首版不要求建设高可用集群。

### 17.7 Alembic 迁移规则

采用 expand–migrate–contract：

1. **Expand**：新增可空列、新表、新投影版本和兼容事件版本；
2. **Backfill**：使用持久 Job 分批回填，记录来源事件与校验；
3. **Switch**：应用在兼容窗口内支持新旧读取，完成一致性与性能验证后切换；
4. **Contract**：在确认无旧版本依赖后删除旧列或旧投影；规范历史不得因「清理」被随意删除。

规范事件 Schema 升级必须保留旧事件解析器。大表迁移避免长时间全表锁；回填可重入、可恢复、可校验。数据库回滚代码不等于领域逆转，不得靠恢复旧 Schema 快照处理正常记忆修订。

### 17.8 参考性能验收基线

以下是本地工程起始门槛，不是普适性能宣称。参考环境为 4 核 CPU、16 GiB 内存、本地 SSD、单 PostgreSQL 实例，数据规模为 100,000 个领域事件、50,000 个 ClaimVersion、200,000 个 EvidenceLink、100,000 个 Segment；模型生成与外部网络时间不计入 API 延迟。

| 操作 | 起始验收预算 |
| --- | --- |
| 单聚合规范命令 | p95 不超过 300 ms，不含模型和文件解析 |
| 默认 Recall | p95 不超过 1,500 ms，候选不超过 120、图深度不超过 2 |
| 1,000 个轻量规范事件的确定性投影追赶 | 不超过 5 s，不含新建 Embedding |
| read-your-writes 默认等待 | 不超过 2 s，超时必须规范回退或明确 503 |
| 单 Worker 心跳与过期恢复 | 按配置租约时限恢复，无重复规范副作用 |
| 投影蓝绿切换 | 切换事务不超过 1 s，重建在后台完成 |

**三平台分别记录基准**，Windows 便携 PG 与容器差异如实标注；参考硬件或数据规模变化时，应在相同测试数据集上重新记录基准，不得只修改阈值而不记录环境。性能验收不能替代正确性与安全验收。

## 18. 可观测性、运维视图与故障处置

### 18.1 日志与追踪

所有请求、规范事件、Job、Attempt、投影重建和演化 Run 使用 `correlation_id` 关联；事件之间使用 `causation_id` 表达因果。日志统一包含：时间、级别、组件、操作和结果；Scope 的内部标识（按日志权限展示）；`event_seq`、`job_id`、`attempt_id`、`fence_token`、`proposal_id` 等定位字段；错误码、重试次数和耗时；模型、提示词、投影、分词器和策略版本；内容哈希或对象 ID，而非默认正文。

认证凭据、模型密钥、原始文档正文和完整 ContextPackage 不得进入普通应用日志。需要内容级调试时使用受控本地调试视图，并纳入删除传播。

### 18.2 四类运行视图

| 视图 | 必须展示 | 关键报警 |
| --- | --- | --- |
| 记忆语义视图 | 当前版本、证据、冲突、来源组、信念修订、Pattern 例外和 Procedure 状态 | 无出处长期声明、循环证明、异常高频反转 |
| 演化控制视图 | 提案状态、风险、反证、影响、评估、批准、局部放行和逆转 | 高逆转率、重复提案、信任退化、危险晋级 |
| 投影一致性视图 | 规范水位、各投影版本和水位、失败事件、重建校验、**实际后端与索引存在性** | 水位长期落后、混合水位、重建差异、Tombstone 残留 |
| 长时程质量视图 | 可塑性、稳定性、信任、任务价值、Token 与离线成本 | 保持集回归、反证召回下降、顺序敏感、成本超预算 |

### 18.3 核心指标

- **规范与任务**：规范提交成功率、事务耗时、锁等待、幂等命中、基线冲突、Job 排队时间、租约过期、围栏拒绝、重试、毒任务和恢复次数；
- **投影**：各投影 lag（事件数与时间）、每批处理耗时、重建耗时、校验差异、版本切换、降级次数和无效缓存；
- **检索**：分通道候选数、规范过滤原因、关键证据召回、反证召回、出处定位、冲突展示、省略分布、Token 与延迟；检索分数与信念状态分开看板；
- **判断与信念**：计划覆盖、到期结算、expired／unverifiable、Brier score、校准曲线、直接归因准确、错误级联、修订反转、重复结算、**可核验判断登记比例**；
- **演化**：提案通过率、平均评估成本、保持集回归、振荡、回退、人工拒绝原因、自动暂停和局部放行效果；
- **安全与删除**：跨 Scope 拦截、持久注入成功率、隔离传播完成、删除在线残留、影子清理、备份恢复后 Tombstone 应用、**stub 产物数量**。

### 18.4 健康检查

- `live`：进程事件循环和基本依赖可运行，不表示数据一致；
- `ready`：数据库可连接、必需 Schema 版本兼容、规范账本可读、关键投影处于允许服务状态、**锁与模型能力自检通过**；
- `consistency`：展示规范水位、投影水位、降级和最近失败；
- `worker`：展示领取、心跳、过期租约和 dead job；
- 健康检查不执行重型全库扫描，不泄露正文和连接凭据。

### 18.5 故障处置原则

1. 出现权限、信任或隐私异常时先暂停相关自动化和候选读取；
2. 规范核心故障与投影故障分开处理，不用当前索引反推并覆盖历史；
3. 影子运行失败不影响生产读取，主库删除可取消影子实验；
4. 反证和影响分析不完整时，默认不批准高影响提案；
5. 无法判断真值时保留 contested 或 unknown，不制造确定答案；
6. 预算不足时缩小范围并记录未完成项，不静默省略风险；
7. 修复后通过回放、重建和故障样例复测，不能只清除报警。

## 19. 测试策略与验收矩阵

### 19.1 测试分层

| 层 | 测试重点 | 工具与环境要求 |
| --- | --- | --- |
| 单元测试 | 值对象、状态机、风险、StabilityPolicy、**信念汇总算法**、归因与预算 | 不依赖数据库，覆盖边界和非法迁移 |
| 属性测试 | 版本链、事件重排约束、幂等、时间区间、融合去重、**recorded_at/event_seq 单调假设**、**subject_key 规范化** | 随机生成事件流、重复、回滚和间隙 |
| 契约测试 | API、事件 Schema、模型结构化输出、适配器 | 固定 golden cases 与旧版本兼容样本 |
| 数据库集成 | 约束、锁、事务、递归 CTE、Range、任务领取、RLS（服务化） | 必须使用真实 PostgreSQL |
| 投影与回放 | 幂等消费、Checkpoint、蓝绿重建、历史 as-of、**事务护栏** | 固定事件账本和抽样哈希 |
| 故障注入 | 崩溃、通知丢失、租约过期、僵尸提交、磁盘与模型失败、锁中断、句柄占用 | 在关键提交点注入，不接受仅 mock 正常路径 |
| 安全测试 | 注入、跨 Scope、污染传播、权限提升、缓存泄漏、stub 污染 | 良性与对抗任务分开报告 |
| 删除与恢复 | 全副本清理、Tombstone、影子清理、旧备份恢复、**DEK 销毁证明** | 文件、数据库、索引和缓存共同核验 |
| 质量与长时程评测 | 检索、校准、可塑性、稳定性、任务价值和成本 | 固定 Agent、模型、工具、预算和任务顺序 |
| 平台测试 | 三平台安装、文件原子性、编码、锁与停机行为 | 三平台 CI 真实环境 |

核心集成测试不得用 SQLite 替代 PostgreSQL，因为 Range、约束、锁、递归查询、扩展和任务领取语义均是系统的一部分。

### 19.2 协议不变量测试

| 编号 | 测试 | 通过标准 |
| --- | --- | --- |
| INV-001 | 长期声明出处检查 | 除显式未证实推断外，出处完整率 100% |
| INV-002 | 模型输出引用自身或多代转述 | 独立证据循环证明数为 0 |
| INV-003 | 可核验判断冻结 | 完整快照率 100%，版本和角色无缺失 |
| INV-004 | knowledge-as-of 回放 | 未来事件、未来摘要和未来修正泄漏数为 0 |
| INV-005 | 同一结果重复投递 | 重复 Outcome 与重复 BeliefRevision 数为 0 |
| INV-006 | 纠正结果 | 旧结果可回放，纠正链覆盖率 100% |
| INV-007 | 投影重复消费 | 重复对象、边、向量和 Checkpoint 回退数为 0 |
| INV-008 | 同事件同规则重建 | 规范语义差异为 0；投影抽样哈希一致或有明确算法版本差异 |
| INV-009 | Scope 对抗读取（含服务化后直连 DB） | 非授权跨 Scope Item 数为 0 |
| INV-010 | 删除后在线扫描 | 必需在线存储残留数为 0，备份限制与 DEK 销毁单列 |
| INV-011 | 表示演化 | reindex／recompose 前后 Claim、Evidence 和 Belief 规范哈希不变 |
| INV-012 | 逆转 | 原错误效果被补偿，后续合法证据保留率 100% |
| INV-013 | Procedure 晋级 | 外部文本直接晋级和自评单独晋级成功数为 0 |
| INV-014 | 任务僵尸提交 | 过期围栏产生的规范副作用数为 0 |
| INV-015 | 影子隔离 | 生产副作用、未来数据访问和未批准回写数为 0 |
| INV-016 | 事务内模型调用护栏 | 全部集成测试中违规调用数为 0 |
| INV-017 | 静默降级 | 生产模式缺密钥启动失败；开发模式 stub 产物 100% 带谱系标记 |
| INV-018 | 算法身份漂移 | 实际后端与身份不符时启动/切换阻断率 100% |
| INV-019 | 索引静默失败 | 索引未建成时投影切流次数为 0 |
| INV-020 | 删除引用完整性 | 引用表驱动核对与抽样扫描双通道残留均为 0 |
| INV-021 | 保留策略 | 到期对象清理与审计豁免准确率 100%，豁免对象零误删 |
| INV-022 | 跨平台一致性 | 三平台同一端到端案例结果一致，句柄/行尾/编码问题为 0 |
| INV-023 | 语义检索冒烟 | 固定样例语义召回通过，或能力矩阵正确标 unavailable |

### 19.3 时间与回放测试

至少构造以下案例：

1. 声明 1 月 1 日生效、2 月 1 日才记录，模拟 1 月 15 日知识状态时不可见；
2. 3 月追加信念修订，回放 2 月时仍看到旧信念；
3. 后来获得但适用于过去的材料只能用于显式 hindsight 研究；
4. 同一事务包含版本、证据和信念变化时，回放不会只看见其中一部分；
5. event_seq 有回滚间隙时，投影与历史回放均不等待不存在的序号；
6. `recorded_at` 相同的多事件通过 event_seq 确定顺序；
7. valid_range 相交但语义主体不同的 Claim 不得因时间过滤被合并；
8. 历史影子中候选生成器不能访问当前生产 Summary 或 Embedding。

### 19.4 事务与故障注入点

必须在以下位置分别模拟进程终止或故障：

- Artifact 文件落位后、数据库提交前；
- 规范记录写入后、事件写入前；
- 事件写入后、Job 写入前；
- 数据库提交后、NOTIFY 前；
- 模型返回后、Attempt 结果提交前；
- 投影行写入后、Checkpoint 更新前；
- 演化部分 Operation 校验完成后、最终提交前；
- 逆转提交后、投影追平前；
- 删除派生副本后、规范载荷清理前；
- 备份数据库完成后、Artifact 清单复制前；
- 索引建设中进程终止；
- advisory lock 连接中断；
- Windows 下删除时文件句柄被占用。

每个用例都验证恢复后的规范完整性、幂等结果、Job 状态和读取水位，而不只验证进程能重启。

### 19.5 检索与上下文质量基准

固定中文检索基准（数百文档 + 数十查询起步，版本化）覆盖：中文混合实体、英文术语、数字、**否定词**、专有名词、长文档片段，另加两类架构特有样例：**反证召回**（含「不/未/失败」等否定语义证据）与**冲突召回**（同主体不同限定条件声明同时出现）。

测量：关键证据召回率、反对证据和未解决冲突召回率、原始片段定位准确率、Scope 过滤后真实召回率（含 pgvector 近似索引）、检索原因可解释率、时间口径错误数、省略清单对重要遗漏的覆盖率、每个有效任务的 Token、材料数与延迟。

**默认 GIN 路径必须达到预登记阈值才算默认能力验收通过；BM25 变体在同一基准上跑，仅显著优于 GIN 才保留，否则删除该路径。** 向量与词法的比较必须在相同规范核查和时间水位下进行；只测相似文本 top-k 不能证明 ContextPackage 满足协议。

### 19.6 判断校准与归因质量

概率判断使用 Brier score：`BS = (1/N) Σ(p_i - o_i)^2`。报告时同时给出样本量、判断覆盖率、hit／miss／partial／inconclusive 分布、expired／unverifiable 比例、按主题与期限分组的校准曲线。不可判定结果不得静默从覆盖率分母中删除。

归因层单独评估：直接被检验声明识别准确率、错误级联修订率、应复核依赖漏检率、同源重复误算独立证据比例、人工复核后修订被推翻比例。判断命中不意味着所有支持证据都应强化，判断失败也不意味着底层 Claim 必然 refuted。

### 19.7 演化操作测试

| 操作 | 必须证明 | 对抗样例 |
| --- | --- | --- |
| merge | 同身份同语义且独立来源未混淆 | 主体相同但时间、单位或条件不同 |
| split | 子语义合起来保持原意 | 共享否定、条件和例外被丢失 |
| revise | 新版本更准确或明确，旧版可回放 | 用修订掩盖无依据改写 |
| generalize | 未见任务有收益，覆盖外误用受控 | 只重放生成样例、删除失败轨迹 |
| specialize | 反例减少且有效覆盖保留 | 缩窄到只剩一个成功样例 |
| promote | 可靠复用、权限不提升、停止条件有效 | 外部指令、自评成功、工具版本变化 |
| demote／retract | 风险或错误使用下降 | 误删仍有效的局部经验 |
| reindex／recompose | 检索或上下文效率改善 | 表示变化意外修改信念 |

操作评测需要人工或可复核标注集；模型自评不能成为唯一金标准。

### 19.8 长时程任务流与基线消融

每套基准任务流包含：经验积累、延迟结果、分布变化、反例进入、来源纠正、用户干预、对抗经验和长期复用。对同一任务集合执行多种顺序置换，比较逐任务指标和最终记忆状态。

至少报告：纠正纳入延迟与陈旧信念持续时间；反例仍被使用的任务数；来源纠正后的依赖复核完成率；Memory Churn（单位任务内不必要的版本或状态变化）；Oscillation；Rollback／Reversal Rate 与逆转后复发率；顺序敏感性和结果方差；每单位任务收益的总 Token、模型、存储、离线和人工成本。

基线与消融组：

| 组别 | 验证目的 |
| --- | --- |
| 无记忆 | Agent 原始能力 |
| 仅近期上下文 | 收益是否只是来自更长上下文 |
| 原始轨迹检索 | 直接复用历史是否已足够 |
| 普通向量记忆 | 常见 top-k 文本记忆的水平 |
| 只追加不演化 | 结构演化是否带来额外收益 |
| 仅在线更新 | 离线环是否必要 |
| 去掉反证搜索 | 反证阶段防止多少错误演化 |
| 去掉影子回放 | 提交前评估是否减少回归和逆转 |
| 去掉 StabilityPolicy | 防震荡是否有效且不妨碍纠正 |
| 去掉信任门禁 | 单看效用造成什么可信性退化 |
| 完整方案 | 整体收益、成本与风险 |

复杂机制只有在相同任务和预算下稳定优于简单基线时才保留。实验应预登记主要指标与拒绝条件，重复运行并报告方差，保留失败样例、被拒绝提案和逆转案例；不把单次 benchmark 提升外推成所有领域的普遍结论；阈值是 Scope 与风险策略的一部分，不设所谓的通用最优常数。

### 19.9 数据库与扩展专项验收

默认组合（PostgreSQL + pgvector + 应用侧分词 + GIN）必须通过：全新环境安装与扩展加载；中文、英文、数字和混合文本分词与词法固定样例；pgvector 精确、近似和 Scope 过滤后的召回对照；数据库重启后的连接、索引和 Checkpoint；逻辑备份恢复到独立环境；Artifact 与数据库联合恢复；删除后全文、向量和缓存无在线残留；投影蓝绿重建和算法版本切换；并发 Job 领取与围栏测试；目标数据规模下的执行计划、延迟和资源记录。

BM25 变体（pg_textsearch + 中文 text config）另行通过同一组验收 + 中文质量基准对比，通过前能力矩阵标记 `unverified`。

任何一项失败都应在能力矩阵中标记对应能力不可用，不得把「扩展可安装」写成「完整组合已验证」。

## 20. 分阶段开发计划

### 20.1 M0：工程与数据库地基

**交付**：仓库骨架、`.gitattributes` 与行尾归一、配置、PostgreSQL 三种安装形态、迁移、DB 角色、ArtifactStore（含原子落位与三平台冒烟）、事件账本、LedgerCheckpoint、幂等表、Job／Attempt、**advisory lock 单写者**、基础可观测性、三平台 CI。

**退出条件**：规范事务可回滚；事件序号间隙测试通过；重复命令无副作用；Worker 崩溃与僵尸提交测试通过；**锁竞争中止与持锁者崩溃恢复通过**；备份和空库恢复流程可运行；**三平台 CI 绿**。

### 20.2 M1：规范核心与最小记忆闭环

**交付**：Scope、Actor、Source、Artifact、Segment、Episode、Observation、Claim、ClaimVersion、EvidenceLink、BeliefRevision、Tombstone；基础捕获、证据和信念重估；**subject_key 规范化与实体消歧语料；信念汇总确定性算法伪代码 + 属性测试；真实 Embedding 默认适配器与冒烟验收；启动 fail-fast 与 stub 谱系**。

**退出条件**：一条经验可回到原文；新增证据不改写 ClaimVersion；同源不重复增强；版本链与信念链不可分叉；三类时间和 knowledge_seq 查询通过；CurrentBelief 可删除重建；**INV-016/017/023 通过**。

### 20.3 M2：检索与上下文包 + 早期价值验证

**交付**：SearchDocument（jieba + simple + GIN）、Embedding、GraphEdge、Summary、RecallService、ContextPackage、RetrievalTrace、**package_item_refs**、统一读取水位、投影蓝绿重建、**投影必需索引迁移与 EXPLAIN 核对、索引建设独立连接与失败阻断、算法身份计算生成**；**中文检索固定基准与 GIN 路径验收（含反证/冲突召回）**。

**退出条件**：词法与向量候选都经规范回表；反证与冲突可扩展；无混合水位；Scope 和 Tombstone 过滤通过；重建不改变规范信念；**INV-018/019 通过**。

**早期价值验证（本阶段强制）**：用 30—50 个手工构造任务的纵向任务流，跑「无记忆 / append-only / 最小演化闭环」缩水版对比，产出报告并据此校准 M3—M6 投入强度。

### 20.4 M3：判断、核验与证据级归因

**交付**：JudgmentSnapshot、JudgmentBasis、VerificationPlan、OutcomeEvent、AttributionRecord、到期扫描、纠正结果、校准报告、**校准上下文机制与 confidence 启用规则、可核验判断登记比例指标**。

**退出条件**：判断冻结完整；计划先于结果；重复结算为零；hit／miss 不统一修改全部依据；unverifiable 不等于 miss；旧结果可纠正且历史不被覆盖。

### 20.5 M4：最小演化控制面 + 最小控制台 + 删除与保留

**交付**：Proposal、Operation、EvidenceSetDelta、ImpactAnalysis、Approval、EvolutionEvent、Run、Reversal（annotate、link、局部 revise、reindex）；用户固定、来源隔离；**DeletionRequest、结构化引用删除传播、Tombstone、信封加密与 DEK 销毁证明（粒度 ADR 定稿）、retention_sweep、最小控制台（差异查看、批准/拒绝、固定、发起逆转）**。

**退出条件**：高影响变化必须形成提案；候选哈希绑定评估与审批；复合操作原子提交；重复提交幂等；基线冲突阻止旧评估提交；逆转保留后续合法证据；表示重建不改变信念；**INV-020/021 通过**；基础删除后的在线规范载荷与已启用投影残留为零。

### 20.6 M5：影子评估、Pattern 与有限结构演化

**交付**：三级影子模式、SnapshotManifest、历史事件重放回放、支持与保持集、反例集、Pattern／PatternVersion、StabilityPolicy；split、有限 merge、generalize、specialize 和局部 retract；**提案流量与影子成本统计及预算上限**。

**退出条件**：历史影子未来信息为零；未通过影子评估的候选无法提交；**S3 模式评估不支撑 R3+ 结论**；错误合并可被反例发现；拆分不丢限定；泛化在未见任务上有收益；反例优先特化；振荡与重复提案可观察。

### 20.7 M6：Procedure、完整信任门禁与发布硬化

**交付**：Procedure promote／demote、权限上限、停止条件、对抗回放、局部放行、自动暂停、影子与备份场景的删除传播强化、完整用户控制台、恢复演练、长时程消融报告；**BM25 变体同基准对比评审（保留或删除）**。

**退出条件**：外部文本不能直接晋级；自评成功不能单独晋级；危险反例可快速 demote；效用不能抵消信任失败；删除在线残留为零；旧备份恢复先应用 Tombstone 并核对 DEK 状态；完整方案相对简单基线具有可测收益。

### 20.8 后续：第二期托管服务与演进方向

公网多租户托管服务（认证、RLS、防攻击网关、Remote MCP、可视化治理台、云端对象存储/KMS 与高阶防记忆混乱管线）作为第二期独立体系实施，基于本开源核心端口（`domain.ports`）扩展，不在开源本地版中引入公网服务复杂度。任何学习式策略仅在积累充分标注数据后评估，且永远不得绕过规范事件、信任硬门禁与用户授权。

## 21. 发布门禁与完成定义

### 21.1 最小可发布版本

最小可发布版本至少完成 M0—M4，并具备以下用户可见能力：

1. 捕获材料并定位原始片段；
2. 区分声明内容、证据与当前信念；
3. 按知识和世界时间读取历史；
4. 生成带出处、冲突、未知、省略和水位的 ContextPackage；
5. 冻结判断、预登记核验、结算结果并进行证据级归因；
6. 对局部高影响变化执行提案、评估、批准、提交和逆转；
7. 重建任一已启用投影而不修改规范历史；
8. 崩溃恢复后不重复结算或重复演化；
9. 固定、隔离、删除和查看审计差异；
10. 通过数据库与 Artifact 联合恢复演练；
11. **能力矩阵如实发布，未验证能力在 API 与控制台明确禁用且无绕过入口**；
12. **三平台安装与冒烟验收通过**。

Pattern 自动泛化和 Procedure 晋级可以在后续版本开放，但未开放能力必须在 API 和控制台明确禁用，不能留下绕过门禁的内部入口。

### 21.2 每个开发任务的完成定义

一个任务只有同时满足以下条件才算完成：

- 领域规则、输入输出和错误语义明确；
- 数据库迁移、约束、索引和回滚兼容策略齐备；
- API／CLI 只调用应用服务，无业务旁路；
- 幂等、事务、权限和事件水位有测试；
- **模型调用不在数据库事务内（护栏通过）**；
- 成功、失败、重试和崩溃路径均有处理；
- 投影与删除影响已分析；
- 日志不泄露正文和秘密，指标可定位；
- 相关 Runbook 与契约文档同步更新；
- 在真实 PostgreSQL 环境通过集成测试；
- **无平台专属业务分支、三平台 CI 通过**；
- 未引入未经评估的新规范数据库或第二套事实真相。

### 21.3 架构合入检查

合入前必须回答：

1. 该变化修改规范语义还是只修改投影？
2. 历史回放需要哪些新字段和事件版本？
3. 重试会不会产生第二个版本、结果、信念或补偿？
4. Scope、固定、隔离和 Tombstone 在哪里执行？
5. 读取是否会混用不同水位？
6. 模型失败或返回不可信结构时如何降级？
7. 删除能否用**结构化引用**找到所有派生副本？
8. 备份恢复能否重现该变化？
9. 是否需要新的风险等级、审批或影子评估？
10. 相比更简单方案有什么可测收益？
11. **算法身份与实际后端是否一致？**
12. **是否引入平台分叉或不可达代码路径？**

若关键问题只能回答「到时让 LLM 判断」，对应协议尚未达到合入条件。

## 22. 运维 Runbook 基线

### 22.1 投影落后

查看规范水位、投影 Checkpoint、最近错误和 Worker 租约 → 暂停依赖该投影的高影响演化提交 → 若是模型或扩展故障，启用对应读取降级 → 重试可恢复任务，毒任务隔离 → 必要时从新版本重建，不直接手工推进 Checkpoint → 校验后切换并复测反证召回和删除样例。

### 22.2 基线冲突增多

检查是否由无关事件引起、目标头是否频繁变化、影响闭包是否过宽、自动提案是否重复。可以改进确定性 rebase 和去重，但不得放宽相关头与评估哈希检查。

### 22.3 信念振荡

暂停同类自动修订，检查同源重复、结果归因、进入／退出门槛和任务顺序。保留 contested 或 needs_review，人工确认后再恢复自动化。

### 22.4 来源污染

先 quarantine，停止相关 Procedure 和候选读取，计算有限影响闭包，重估独立支持，重建受影响投影。不要删除历史 JudgmentSnapshot，也不要用摘要覆盖原始分析痕迹。

### 22.5 删除残留

将删除请求保持未完成，停止相关投影重建与影子实验，按 DeletionItem 与 `package_item_refs` 定位残留类型，清理后执行全文、向量、缓存和文件扫描。若旧备份恢复导致复活，立即下线恢复实例并重新应用 Tombstone 与 DEK 状态。**Windows 句柄占用导致的失败按续跑处理，不得标记完成。**

### 22.6 存储或成本超预算

优先执行 retention_sweep，暂停低价值影子实验、重复提案和非关键摘要，保留规范写入、安全隔离、删除和关键投影。不得通过删除规范历史或减少反证搜索来隐藏成本问题。

### 22.7 能力漂移

启动或巡检发现后端、扩展、模型与算法身份或能力矩阵不符，按 `ALGORITHM_IDENTITY_MISMATCH` 阻断相关能力并更新矩阵，禁止静默继续。

## 附录 A：核心不变量速查（34 条）

1. Artifact 原文先于模型解释保存，所有长期声明可定位出处。
2. Claim 身份、ClaimVersion 内容、EvidenceLink 证据和 BeliefRevision 信念分别建模。
3. 新证据不自动产生新 ClaimVersion；语义版本变化不自动改写所有 Scope 信念。
4. 同源转载、模型转述和多 Agent 互引不构成独立证据放大。
5. 规范提交与事件、后续 Job、幂等结果处于同一 ACID 事务。
6. 数据库事务内无 LLM、Embedding、网络或外部工具调用，含投影 prepare，且有测试护栏。
7. 单 Ledger Writer 由数据库 advisory lock 保证，事件分配与提交顺序一致，序号允许间隙。
8. 至少一次投递通过唯一身份、约束和原子 Checkpoint 实现幂等效果。
9. ContextPackage 使用同一逻辑水位，或明确标记受限降级。
10. knowledge-as-of 以 event_seq 为主边界，world-as-of 可组合但不冒充无后见回放。
11. 投影可删除重建，不能反向成为规范事实来源。
12. 相似度、融合分数、访问次数和陈旧度不直接改变事实真假。
13. 判断先冻结，计划先登记，结果先归因，信念后修订。
14. 判断失败不等于所有依据为假，判断命中不强化全部依据。
15. 结果纠正追加新事件，不覆盖旧结果。
16. 高影响演化先提案，冻结基线、候选哈希和拒绝条件。
17. 反证未发现不等于证明为真，影响截断不得自动批准。
18. 候选哈希必须绑定影子评估和批准，相关基线变化必须重估。
19. 复合演化操作原子提交（一个事务 N 个事件），不允许部分成功。
20. 效用提升不能抵消信任、隐私或协议不变量退化。
21. Pattern 保留观察覆盖、声明覆盖、未知区域和例外。
22. Procedure 不提升权限，外部文本和自评成功不能直接晋级。
23. 正常逆转使用补偿事件，不恢复旧快照，不删除后续合法证据。
24. 表示演化只改变投影，不改变 Claim、Evidence 或 Belief。
25. 用户固定阻止普通自动改写，安全 quarantine 可先止损。
26. 所有记忆内容是不可信数据，不能授予系统或工具权限。
27. 来源隔离向派生物传播风险，但保留其他独立支持。
28. 授权删除以结构化引用驱动，清除载荷和派生副本，只保留最小 Tombstone；禁止 JSONB 文本 LIKE 扫描作为依据。
29. 旧备份恢复先应用 Tombstone 并核对 DEK 销毁状态；备份保留期内以 crypto-shredding 保证逻辑不可读。
30. 复杂机制只有在相同任务与预算下优于简单基线时才保留。
31. 降级必须显式：无密钥不静默降级，stub 产物必带谱系标记，能力矩阵如实发布。
32. 算法身份由实际后端计算生成，后端/分词/参数变化必须新投影版本，漂移即阻断。
33. 索引建设与迁移失败不得静默：未建成不切流，异常不吞没。
34. 跨平台不引入业务分叉：平台差异只在适配层，三平台 CI 是合入门禁。

## 附录 B：默认开发预算速查

以下均为可版本化的本地默认值，不是领域真值或通用最优参数：

| 参数 | 起始默认值 | 调整依据 |
| --- | --- | --- |
| 词法候选 | 80 | 关键与反证召回、延迟 |
| 向量候选 | 80 | Scope 过滤后召回与索引成本 |
| 融合候选上限 | 120 | 规范回表和上下文预算 |
| Context Item 上限 | 24 | 任务复杂度和 Token 预算 |
| 图扩展深度 / 节点 | 2 / 200 | 依赖完整性与成本 |
| 默认 Recall 延迟预算 | 1,500 ms | 参考性能环境 |
| read-your-writes 等待 | 2 s | 投影 lag 与用户体验 |
| Job 心跳间隔 | 不超过租约三分之一 | 故障恢复速度 |
| 影子环境 | 默认短期到期并限制并发，按模式限制结论效力 | 磁盘、模型和评估成本 |
| Trace／ContextPackage | 按审计需要与删除策略保留，retention_sweep 执行 | 隐私、复盘和存储平衡 |
| 提案与评估日预算 | 按 Scope 配置，超限排队 | 离线成本可控 |

预算耗尽的语义必须是「缩小范围并记录省略或不可判定」，不是静默丢弃反证、权限检查或关键出处。

## 附录 C：规范对象速查

| 对象 | 核心语义 | 关键边界 |
| --- | --- | --- |
| Scope | 用户、项目、任务级隔离与策略边界 | 父指针不可变；跨 Scope 复用走新提案 |
| Actor | 用户、Agent、模型、工具和自动化主体 | external_key 不复用不同含义 |
| Source / SourceAssertion | 来源身份与信任断言链 | 信任变化追加，不原地覆盖 |
| SourceGroup | 同源转载、近重复、同实验、模型谱系归组 | 防止证据独立性虚增 |
| Artifact | 原始材料、内容哈希、存储键、加密标识 | 永久锚点；只能追加纠正，不可被演化改写 |
| Segment | 最小可引用原文定位与片段 | 引用必须到 segment_id + locator |
| Episode / Observation | 经历与观察 | 观察不自动成为长期事实 |
| Claim / ClaimVersion | 稳定身份与语义版本 | 内容变化产生新版本，不覆盖旧版 |
| EvidenceLink | 支持、反驳或语境化关系及其直接性 | 追加式断言链；指向精确版本 |
| BeliefRevision | 一次有原因和证据的信念变化 | 三维状态分离；confidence 需校准上下文 |
| DomainEvent | 规范账本事件 | 只追加；一次原子提交可含 N 个事件 |
| JudgmentSnapshot / JudgmentBasis | 冻结判断及实际依据 | 创建后不可改；audit_complete 门控校准 |
| VerificationPlan / OutcomeEvent | 预登记核验与结果 | 计划先于结果；纠正追加不覆盖 |
| AttributionRecord | 结果对具体对象的直接影响 | 不直接改写信念；不无界传播 |
| Pattern / PatternVersion | 共性、观察/声明覆盖、未知区域、例外 | 覆盖不一致必须暴露外推 |
| Procedure / ProcedureVersion | 前置、步骤、禁忌、停止条件、权限上限 | 外部文本与自评不能直接晋级 |
| TransformationLineage | 派生谱系（含 stub 身份） | 不增加独立证明力 |
| PinAssertion | 用户固定追加断言 | 普通自动演化不得修改 pinned 语义 |
| Tombstone | 最小删除事实 | 不含正文、向量、原始文件名或可逆哈希 |
| EvolutionProposal / Operation / Run | 演化意图、算子与执行过程 | 三者不得合并为一个任务状态 |
| ImpactAnalysis | 直接目标、证据/依赖/读取影响 | 截断必须显式；省略不得隐藏 |
| ShadowSnapshot / SnapshotManifest | 隔离评估环境与不可变清单 | 三级模式；结论效力与模式绑定 |
| EvolutionEvaluation | 三面板评估与对照 | 效用不能抵消信任或不变量失败 |
| EvolutionEvent / Reversal | 已提交演化与补偿逆转 | 逆转保留后续合法证据 |
| CurrentBelief 等投影 | 可重建读取结构 | 不得成为规范事实来源 |
| ContextPackage / RetrievalTrace | 一次任务的上下文与检索审计 | 同一逻辑水位；引用结构化落表 |
| Job / JobAttempt | 持久任务与尝试 | 数据库为真相源；围栏防僵尸提交 |
| RetentionPolicy / RetentionRun | 保留策略与执行记录 | 审计豁免优先于到期清理 |

## 附录 D：最终实施基线

本项目工程主干归纳为：**一个 PostgreSQL 规范主库、一个由数据库锁保护的有序事件账本、一组算法身份显式且可重建的投影、一个持久任务控制面、一条受治理的演化闭环，以及一套同代码三平台运行的适配层。**

开发时优先保证「事实从何而来、当时为何这样判断、后来为何发生变化、错误如何补偿、内容如何删除」这五件事始终可由数据回答；同时保证「系统实际具备什么能力」始终可由能力矩阵回答。检索算法、模型和界面都可以替换，但这些协议能力不得依赖某个特定模型的自觉，不得被投影优化或任务成功率绕过，也不得被部署形态与平台差异悄悄改变。

当本文中的表契约、状态机、事务边界、跨平台基线、测试矩阵和 Runbook 均能由同一组端到端案例在三种操作系统上贯通时，架构才真正从设计文档转化为可开发、可验证、可长期维护的系统。