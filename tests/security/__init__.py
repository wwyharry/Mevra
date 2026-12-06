"""安全对抗测试包（文档 15.7、19.1 安全测试层）。

注入、跨 Scope、污染传播、权限提升、缓存泄漏、stub 污染、删除残留等
对抗用例；良性与对抗行为分开报告（0.4）。
"""

# 导入顺序护栏（测试基础设施，不改变实现语义）：
# `agent_memory.deletion.propagation` 与 `agent_memory.application` 存在既存循环导入，
# 仅在「先导入 deletion.handlers、尚未加载 application 包」时触发
# `ImportError: cannot import name 'REQUEST_STATUS_APPROVED'`。pytest 按文件名收集时
# `test_deletion_residue.py` 先于 `test_injection_corpus.py`，会命中该顺序；先加载
# application 包固定顺序即可。根因（src 循环导入）列入交付「发现」清单，不改实现。
import agent_memory.application  # noqa: F401
