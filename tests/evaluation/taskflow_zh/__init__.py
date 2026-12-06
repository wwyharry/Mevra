"""长时程任务流定义数据（tests/evaluation/taskflow_zh，版本化、随代码维护）。

- `flows_zh_v1.py`：任务流定义（48 任务、八类场景、依赖 DAG、置换声明）；
- `thresholds_zh_v1.py`：预登记阈值（Scope 策略，不按实测回调）。
"""

from __future__ import annotations

from .flows_zh_v1 import (
    ALL_KINDS,
    PERMUTATIONS,
    POL_CONTEXTUALIZES,
    POL_REFUTES,
    POL_SUPPORTS,
    STATE_SUBJECTS,
    ST_CONTESTED,
    ST_REFUTED,
    ST_SUPPORTED,
    ST_UNKNOWN,
    TASKFLOW_DEFINITION_VERSION,
    TASKFLOW_VERSION,
    EvolutionOp,
    FlowEvidence,
    TaskDef,
    TaskFlow,
    build_taskflow,
)
from .thresholds_zh_v1 import THRESHOLDS_ZH_V1, LongHorizonThresholds

__all__ = [
    "ALL_KINDS",
    "PERMUTATIONS",
    "POL_CONTEXTUALIZES",
    "POL_REFUTES",
    "POL_SUPPORTS",
    "STATE_SUBJECTS",
    "ST_CONTESTED",
    "ST_REFUTED",
    "ST_SUPPORTED",
    "ST_UNKNOWN",
    "TASKFLOW_DEFINITION_VERSION",
    "TASKFLOW_VERSION",
    "THRESHOLDS_ZH_V1",
    "EvolutionOp",
    "FlowEvidence",
    "LongHorizonThresholds",
    "TaskDef",
    "TaskFlow",
    "build_taskflow",
]
