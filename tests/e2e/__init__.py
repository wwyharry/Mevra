"""端到端测试包（M1→M6 全闭环与早期价值验证）。

约定（与 tests/integration 一致）：
- 使用真实 PostgreSQL（`AGENT_MEMORY_TEST_DSN`），每个用例前后清库隔离；
- 全部经真实服务 API（application services / worker handlers / CLI 同层入口），
  不引入假实现；模型与 Embedding 用仓库自带确定性适配器（谱系标记齐全）；
- 早期价值报告写入 `tests/e2e/_reports/`，随仓库保留供 M3—M6 投入校准复盘。
"""

from __future__ import annotations

from pathlib import Path

#: 早期价值验证报告目录（20.3）
REPORTS_DIR = Path(__file__).resolve().parent / "_reports"
