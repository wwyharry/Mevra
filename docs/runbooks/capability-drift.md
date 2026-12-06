# Runbook：能力漂移（文档 22.7）

## 症状

- 启动/巡检发现实际后端（词法/BM25/向量模型/扩展）与投影算法身份不符；
- 报 `ALGORITHM_IDENTITY_MISMATCH`；
- 能力矩阵与实际可用能力不一致（代码有、部署没有）。

## 处置

1. **阻断相关能力**，不得静默继续：启动检查会拒绝启动或将该能力标
   `unavailable/degraded`；
2. 核对投影身份与实际后端：

```sql
SELECT projection_name, projection_version, status, algorithm_identity_json
FROM ops.projection_checkpoints ORDER BY projection_name, started_at DESC;
```

3. 核对扩展与版本：

```sql
SELECT extname, extversion FROM pg_extension;
SELECT version();  -- PostgreSQL 主版本
```

4. 若后端/分词/参数确实变化：创建新 `projection_version` 并蓝绿重建
   （不允许同版本热切换）；旧版本观察窗后清理；
5. 更新 `docs/CAPABILITY_MATRIX.md`（唯一对外口径，0.4：三条件未齐保持 unverified）；
6. 若模型供应方行为漂移：用固定探针集检测，评估内重跑基线配对比较（14.3）。

## 验证

- 启动检查全绿或降级项显式；
- `/admin/consistency` 的 `actual_backend` 与身份一致；
- 能力矩阵与 `/admin/capability-matrix` 一致。
