"""Append-only assertion chain utilities (Design Spec §6.5, §8.4, §8.5).

`link_group_id` identifies the logical identity of an evidence relationship; withdrawals and revisions
are appended as new assertions pointing to historical rows via `previous_link_id`. Historical rows are
retained solely for replay — **the chain head (maximum `event_seq` within the group) is the active
assertion** for that evidence relationship. Retrieval provenance and belief aggregation must share the
exact same chain-head rule so withdrawn evidence cannot resurrect on one side (§8.4, §8.5, §10.7).

This module depends only on a minimal structural protocol without importing database or application
layers, allowing shared reuse across domain, application, and retrieval.
"""

from __future__ import annotations

from typing import Protocol, TypeVar


class ChainLink(Protocol):
    """Minimal structural protocol for assertion chain rows (satisfied by both ORM rows and domain
    objects).
    """

    @property
    def link_group_id(self) -> object: ...

    @property
    def event_seq(self) -> int: ...


L = TypeVar("L", bound=ChainLink)


def chain_heads(links: list[L]) -> list[L]:
    """Group assertion chains by `link_group_id` and select each chain head (max `event_seq`) as the
    active assertion (Design Spec §6.5, §8.5).

    Withdrawals and revisions are appended as new chain entries; historical rows remain replayable
    but are excluded from active evidence inputs. Because `event_seq` is globally unique, strict
    greater-than comparison suffices.
    """
    heads: dict[object, L] = {}
    for link in links:
        current = heads.get(link.link_group_id)
        if current is None or link.event_seq > current.event_seq:
            heads[link.link_group_id] = link
    return list(heads.values())


__all__ = ["ChainLink", "chain_heads"]
