"""Evolution control plane (Design Spec §13, §14, §6.11, §19.7 — M4/M5/M6 core).

Module responsibilities:
- `proposals` / `operations`: `ProposeEvolution` (§13.2) and operator contracts (§13.3);
- `counterevidence`: counterevidence search (§13.4), isolated from generation context;
- `impact`: impact analysis (§13.5, four-layer output);
- `gates` / `evaluation`: dual-panel gates (§13.9) and shadow evaluation (§14.3);
- `approvals` / `commit`: approvals (§6.11) and atomic commits (§13.7, §13.8);
- `reversal`: reversal protocol (§13.13, compensating evolution rather than DB restore);
- `patterns` / `procedures`: specialized gates for Patterns and Procedures (§13.11, INV-013);
- `shadow`: three-tier shadows and zero-leakage replay (§14.1, §14.2, §14.4, §14.5);
- `handlers`: worker job handler registration (§12.1 idempotency keys).

State machine validation always delegates to `domain.evolution_states` (§13.6); risk and
dual-panel gates delegate to `domain.risk` (§13.9); stability delegates to
`domain.stability` (§13.10).
"""

from __future__ import annotations

__all__ = [
    "approvals",
    "commit",
    "counterevidence",
    "evaluation",
    "gates",
    "impact",
    "operations",
    "patterns",
    "procedures",
    "proposals",
    "reversal",
]
