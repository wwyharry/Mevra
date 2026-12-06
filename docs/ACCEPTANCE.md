# 验收用例（ACCEPTANCE）

> 协议不变量测试清单（文档 19.2 INV-001—INV-023）+ 状态列。
> 通过标准以设计文档 19.2 为准；本文件跟踪执行状态并留存结果索引。
> 状态语义：`未执行` / `通过` / `失败` / `部分`（可测子集通过、外部环境项未覆盖）/
> `豁免（需说明理由）`。能力标 `verified` 须在此留存对应验收结果（文档 0.4）。

| 编号 | 测试 | 通过标准 | 关联阶段 | 状态 | 结果索引 |
| --- | --- | --- | --- | --- | --- |
| INV-001 | 长期声明出处检查 | 除显式未证实推断外，出处完整率 100% | M1 | 通过 | `test_invariants_a.py::test_inv001_long_term_claim_provenance_completeness` |
| INV-002 | 模型输出引用自身或多代转述 | 独立证据循环证明数为 0 | M1 | 通过 | `test_invariants_a.py::test_inv002_no_independent_circular_proof_from_self_citation_or_retelling` |
| INV-003 | 可核验判断冻结 | 完整快照率 100%，版本和角色无缺失 | M3 | 通过 | `test_invariants_a.py::test_inv003_judgment_freeze_full_snapshot_version_role_coverage` |
| INV-004 | knowledge-as-of 回放 | 未来事件、未来摘要和未来修正泄漏数为 0 | M1/M2 | 通过 | `test_invariants_a.py::test_inv004_knowledge_as_of_replay_zero_future_leakage` |
| INV-005 | 同一结果重复投递 | 重复 Outcome 与重复 BeliefRevision 数为 0 | M3 | 通过 | `test_invariants_a.py::test_inv005_duplicate_outcome_delivery_zero_duplicates` |
| INV-006 | 纠正结果 | 旧结果可回放，纠正链覆盖率 100% | M3 | 通过 | `test_invariants_a.py::test_inv006_correction_chain_replayable_full_coverage` |
| INV-007 | 投影重复消费 | 重复对象、边、向量和 Checkpoint 回退数为 0 | M2 | 通过 | `test_invariants_a.py::test_inv007_projection_duplicate_consumption_zero_duplicates` |
| INV-008 | 同事件同规则重建 | 规范语义差异为 0；投影抽样哈希一致或有明确算法版本差异 | M2 | 通过 | `test_invariants_a.py::test_inv008_rebuild_same_events_same_rules_zero_semantic_diff` |
| INV-009 | Scope 对抗读取（含服务化后直连 DB） | 非授权跨 Scope Item 数为 0 | M1/M2 | 通过 | `test_invariants_a.py::test_inv009_cross_scope_adversarial_read_zero_unauthorized_items` |
| INV-010 | 删除后在线扫描 | 必需在线存储残留数为 0，备份限制与 DEK 销毁单列 | M4 | 通过 | `test_invariants_a.py::test_inv010_deletion_online_scan_zero_residue_backup_and_dek_separate` |
| INV-011 | 表示演化 | reindex／recompose 前后 Claim、Evidence 和 Belief 规范哈希不变 | M4/M5 | 通过 | `test_invariants_a.py::test_inv011_reindex_recompose_canonical_hashes_unchanged` |
| INV-012 | 逆转 | 原错误效果被补偿，后续合法证据保留率 100% | M4 | 通过 | `test_invariants_a.py::test_inv012_reversal_compensates_error_and_preserves_followup_evidence` |
| INV-013 | Procedure 晋级 | 外部文本直接晋级和自评单独晋级成功数为 0 | M6 | 通过 | `test_invariants_b.py::test_inv013_external_text_and_self_assessment_zero_promotions` |
| INV-014 | 任务僵尸提交 | 过期围栏产生的规范副作用数为 0 | M0 | 通过 | `test_invariants_b.py::test_inv014_stale_fence_zero_canonical_side_effects` |
| INV-015 | 影子隔离 | 生产副作用、未来数据访问和未批准回写数为 0 | M5 | 通过 | `test_invariants_b.py::test_inv015_shadow_isolation_zero_production_future_or_unapproved_writeback` |
| INV-016 | 事务内模型调用护栏 | 全部集成测试中违规调用数为 0 | M1 | 通过 | `test_invariants_b.py::test_inv016_zero_gateway_calls_inside_transactions` |
| INV-017 | 静默降级 | 生产模式缺密钥启动失败；开发模式 stub 产物 100% 带谱系标记 | M1 | 通过 | `test_invariants_b.py::test_inv017_prod_missing_key_refuses_startup_and_dev_stub_lineage` |
| INV-018 | 算法身份漂移 | 实际后端与身份不符时启动/切换阻断率 100% | M2 | 通过 | `test_invariants_b.py::test_inv018_algorithm_identity_drift_blocks_startup_and_switch` |
| INV-019 | 索引静默失败 | 索引未建成时投影切流次数为 0 | M2 | 通过 | `test_invariants_b.py::test_inv019_index_not_built_zero_projection_cutover` |
| INV-020 | 删除引用完整性 | 引用表驱动核对与抽样扫描双通道残留均为 0 | M4 | 通过 | `test_invariants_b.py::test_inv020_deletion_dual_channel_zero_residue` |
| INV-021 | 保留策略 | 到期对象清理与审计豁免准确率 100%，豁免对象零误删 | M4 | 通过 | `test_invariants_b.py::test_inv021_retention_exemption_accuracy_and_zero_false_deletion` |
| INV-022 | 跨平台一致性 | 三平台同一端到端案例结果一致，句柄/行尾/编码问题为 0 | M0 起全程 | 部分 | `test_invariants_b.py::test_inv022_cross_platform_primitives_zero_handle_eol_encoding_issues` |
| INV-023 | 语义检索冒烟 | 固定样例语义召回通过，或能力矩阵正确标 unavailable | M1/M2 | 通过 | `test_invariants_b.py::test_inv023_semantic_smoke_passes_or_capability_marked_unavailable` |

## 执行结果（2026-11-29）

- 验收套件：`pytest tests/acceptance -W ignore::DeprecationWarning` → **23 passed**
  （INV-001—INV-023 各一条），覆盖真实 PostgreSQL（INV-017/018/022/023 为进程内检查）。
- 全仓回归（排除下方未决事项中的 1 项范围外安全测试）：
  `pytest tests --deselect tests/security/test_deletion_residue.py::test_dek_destroy_proof_on_scope_deletion`
  → **1034 passed / 4 xfailed / 1 deselected**。

### INV-022 说明（部分）

三条不变量用例只在其运行平台上执行。用例已覆盖跨平台可测原语：原子写入字节级
保持行尾（CRLF/LF/混合）、UTF-8 中文编码往返、句柄及时关闭、失败临时文件零残留、
句柄占用重试、`.gitattributes` 行尾策略、存储键与数据根路径平台无关。**真实
三平台 CI（Windows/macOS/Linux 同一端到端案例结果一致）属外部环境项，尚未在本
仓库本地运行**，因此状态记 `部分`，不得将单平台结果外推为三平台已验证。

### INV-023 说明

当前测试环境使用显式 `deterministic_stub` 向量（无语义能力）：固定样例冒烟诚实
失败，能力矩阵标 `unavailable` 并给出降级路径；同时用可控语义网关证明「固定样例
召回通过」分支只登记 `unverified`（启动检查不等于 0.4 的验收证据）。满足
「通过，或能力矩阵正确标 unavailable」的通过标准。

## 未决事项

1. **INV-022 三平台 CI 证据缺失**：需在 GitHub Actions 的 Windows/macOS/Linux Runner 上跑通同一端到端案例并回填本表（当前仅单平台可测原语通过）。
2. **真实语义向量全量验收**：本地 ONNX（`bge-small-zh-v1.5`）语义冒烟已在本机通过；三平台 CI 环境下的自动化语义回归待 CI 首次执行后补录。

> 注：`tests/security/test_deletion_residue.py::test_dek_destroy_proof_on_scope_deletion` 已同步 15.6 诚实加密语义（未启用信封加密时如实返回 `backups_unreadable=False` 并单列明文备份说明）。

## 执行约定

1. 每条不变量的用例放在 `tests/` 对应分层目录（文档 19.1），核心集成测试必须使用真实 PostgreSQL；
2. 执行后把状态改为 `通过`/`失败`，并在「结果索引」列记录 CI 运行或本地报告位置；
3. 失败或豁免必须写明理由与风险（文档 0.3 实施优先级），不得静默跳过（文档 3.11-6）；
4. 每个用例使用唯一 Scope/Actor 并复用完即清库的验收夹具，避免主键冲突污染后续用例。
