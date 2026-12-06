"""Proposal state machine (Design Spec §13.6).

`active` indicates the evolution has taken effect, not that its content has been proven true;
`reversed` indicates the current state has been compensated, not that the original EvolutionEvent
was deleted. `committing -> reversed` is only allowed for `commit_kind=reversal`;
`committing -> active` is only allowed for normal candidate commits;
`committing -> validating` indicates a pre-commit baseline conflict with no partial canonical
changes written to the database. State updates, approvals, and commits must all validate the
current state rather than relying on console UI visibility to prevent illegal transitions.
"""

from __future__ import annotations

from agent_memory.domain.enums import CommitKind, ProposalStatus
from agent_memory.domain.errors import InvalidStateTransitionError

#: State transition table: current status -> {allowed next statuses}
PROPOSAL_TRANSITIONS: dict[ProposalStatus, frozenset[ProposalStatus]] = {
    ProposalStatus.DRAFT: frozenset({ProposalStatus.PROPOSED, ProposalStatus.CANCELLED}),
    ProposalStatus.PROPOSED: frozenset(
        {ProposalStatus.VALIDATING, ProposalStatus.CANCELLED}
    ),
    ProposalStatus.VALIDATING: frozenset(
        {
            ProposalStatus.EVALUATION_PENDING,
            ProposalStatus.APPROVAL_PENDING,
            ProposalStatus.REJECTED,
            ProposalStatus.FAILED,
        }
    ),
    ProposalStatus.EVALUATION_PENDING: frozenset(
        {ProposalStatus.EVALUATING, ProposalStatus.CANCELLED}
    ),
    ProposalStatus.EVALUATING: frozenset(
        {
            ProposalStatus.APPROVAL_PENDING,
            ProposalStatus.APPROVED,
            ProposalStatus.REJECTED,
            ProposalStatus.FAILED,
        }
    ),
    ProposalStatus.APPROVAL_PENDING: frozenset(
        {ProposalStatus.APPROVED, ProposalStatus.REJECTED, ProposalStatus.CANCELLED}
    ),
    ProposalStatus.APPROVED: frozenset(
        {ProposalStatus.COMMITTING, ProposalStatus.CANCELLED}
    ),
    # Targets from committing depend on commit_kind; refined by check_commit_transition
    ProposalStatus.COMMITTING: frozenset(
        {
            ProposalStatus.ACTIVE,
            ProposalStatus.REVERSED,
            ProposalStatus.VALIDATING,
            ProposalStatus.FAILED,
        }
    ),
    ProposalStatus.ACTIVE: frozenset(
        {ProposalStatus.SUPERSEDED, ProposalStatus.REVERSAL_PENDING, ProposalStatus.VALIDATING}
    ),
    ProposalStatus.REJECTED: frozenset(),
    ProposalStatus.FAILED: frozenset({ProposalStatus.VALIDATING}),
    ProposalStatus.CANCELLED: frozenset(),
    ProposalStatus.SUPERSEDED: frozenset({ProposalStatus.REVERSAL_PENDING}),
    ProposalStatus.REVERSAL_PENDING: frozenset({ProposalStatus.COMMITTING}),
    ProposalStatus.REVERSED: frozenset(),
}


def check_transition(current: ProposalStatus, target: ProposalStatus) -> None:
    """Validate state transition legality; raises `InvalidStateTransitionError` on illegal transitions."""
    allowed = PROPOSAL_TRANSITIONS.get(current, frozenset())
    if target not in allowed:
        raise InvalidStateTransitionError(
            f"proposal status transition {current.value} -> {target.value} is not allowed",
            context={"current": current.value, "target": target.value},
        )


def check_commit_transition(current: ProposalStatus, target: ProposalStatus, kind: CommitKind) -> None:
    """Refine `committing` transitions: only reversal commits may enter `reversed`, and only normal
    commits may enter `active`.
    """
    check_transition(current, target)
    if current is ProposalStatus.COMMITTING:
        if target is ProposalStatus.REVERSED and kind is not CommitKind.REVERSAL:
            raise InvalidStateTransitionError(
                "committing -> reversed is only allowed for commit_kind=reversal",
                context={"kind": kind.value},
            )
        if target is ProposalStatus.ACTIVE and kind is CommitKind.REVERSAL:
            raise InvalidStateTransitionError(
                "committing -> active is not allowed for reversal commits",
                context={"kind": kind.value},
            )


def is_terminal(status: ProposalStatus) -> bool:
    return not PROPOSAL_TRANSITIONS.get(status, frozenset())
