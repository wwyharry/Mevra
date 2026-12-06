# 运维 Runbook 索引

对应文档第 22 章与 17.6 恢复演练。所有命令均跨平台（Python CLI + SQL），不依赖
Unix shell 工具链；数据库连接使用运行角色（无 DDL），管理操作使用迁移/管理角色。

## 快速诊断入口

| 视图 | 入口 |
| --- | --- |
| 进程存活 | `GET /health/live` |
| 就绪（DB/迁移/锁/投影/能力自检） | `GET /health/ready` |
| 规范与投影水位、降级、最近失败 | `GET /admin/consistency` |
| Worker 领取/心跳/过期租约/dead job | `GET /health/worker` |
| 能力矩阵（唯一对外口径） | `GET /admin/capability-matrix`、`agent-memory capability` |
| 迁移状态 | `agent-memory db status` |
| 备份 | `deploy/backup/README.md`；任务 `JobType.BACKUP` |
| 孤儿文件清理 | `agent-memory artifact-orphan-sweep --dry-run`（确认后去掉 dry-run） |

## Runbook 列表

1. [投影落后](projection-lag.md)（22.1）
2. [基线冲突增多](baseline-conflicts.md)（22.2）
3. [信念振荡](belief-oscillation.md)（22.3）
4. [来源污染](source-contamination.md)（22.4）
5. [删除残留](deletion-residue.md)（22.5）
6. [存储或成本超预算](storage-cost.md)（22.6）
7. [能力漂移](capability-drift.md)（22.7）
8. [备份与恢复演练](backup-restore.md)（17.5/17.6）

## 通用原则（18.5）

1. 权限、信任或隐私异常时先暂停相关自动化和候选读取；
2. 规范核心故障与投影故障分开处理，不用当前索引反推并覆盖历史；
3. 反证与影响分析不完整时默认不批准高影响提案；
4. 无法判断真值时保留 contested/unknown，不制造确定答案；
5. 预算不足时缩小范围并记录未完成项，不静默省略风险；
6. 修复后通过回放、重建和故障样例复测，不能只清除报警。
