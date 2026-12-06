"""Verification plan state machine (Design Spec §11.2).

scheduled -> due -> settling -> settled
    |         |        |
    |         |        +-> expired (adapter failure cap reached or window closed)
    |         +-> expired (window closed with no usable outcome)
    +-> cancelled (user-authorized cancellation or target deletion)

`settled` is the plan's current status and does not prevent appending corrective Outcomes;
`expired` is not equivalent to `miss`; `unverifiable` is an outcome status and must not be
excluded from coverage reports.
"""

from __future__ import annotations

from agent_memory.domain.enums import PlanStatus
from agent_memory.domain.errors import InvalidStateTransitionError

PLAN_TRANSITIONS: dict[PlanStatus, frozenset[PlanStatus]] = {
    PlanStatus.SCHEDULED: frozenset({PlanStatus.DUE, PlanStatus.CANCELLED}),
    PlanStatus.DUE: frozenset({PlanStatus.SETTLING, PlanStatus.EXPIRED, PlanStatus.CANCELLED}),
    PlanStatus.SETTLING: frozenset({PlanStatus.SETTLED, PlanStatus.EXPIRED, PlanStatus.CANCELLED}),
    # Corrective Outcomes may still be appended after `settled`, though plan status no longer transitions
    PlanStatus.SETTLED: frozenset(),
    PlanStatus.EXPIRED: frozenset(),
    PlanStatus.CANCELLED: frozenset(),
}


def check_plan_transition(current: PlanStatus, target: PlanStatus) -> None:
    allowed = PLAN_TRANSITIONS.get(current, frozenset())
    if target not in allowed:
        raise InvalidStateTransitionError(
            f"verification plan transition {current.value} -> {target.value} is not allowed",
            context={"current": current.value, "target": target.value},
        )
