"""One publication generation shared by in-process stores — §31, NFR-P03.

The S0-compatible index publishes by swapping one immutable snapshot with a
single assignment, so a reader sees a whole generation or none of it. That
guarantee stops at the object's edge: two stores that each swap their own
snapshot are published at two different moments, and a reader between them sees
one updated and the other not. Document registration needs the registry and the
index to become visible **together** (api-specification.md §4.4), so they can
share one cell.

Stores and coupling.
    Every store `attach`es itself to its cell under a key. A cell with one
    store is **standalone**; a cell with more is **coupled**. Coupling happens
    only before the cell's first publication — a store joining a cell that
    already published would join state the other store never agreed to — and it
    is permanent: there is no detach, and a key has exactly one member object
    for the cell's lifetime (`member` returns it, so a composition retry reuses
    the store rather than attaching a second one).

Writes.
    `transaction(build)` is the only write. The cell takes its lock, reads
    `current`, calls `build(current)` for the next generation of **every**
    attached store, and publishes it with one assignment. A result that leaves
    out an attached store — a search-only write to a coupled cell, or a
    registry-only one — is refused with `PartialPublicationError` before
    anything is published. A member may also attach an **invariant** over the
    whole candidate generation (the registry's: the index and the registry
    hold the same documents), which the cell checks before every publication.
    So in a coupled cell a split state is not a convention to be followed; it is
    a generation the cell does not publish, whoever built it.

    The lock is never exposed and there is no publish-without-transaction, so no
    caller can publish while another owns the write. All fallible work happens
    inside `build`; a failure there leaves `current` as it was.

Reads.
    Readers never lock. `current` is one immutable mapping read once per
    operation, so a reader holds a consistent view of every store in the cell.

Readiness (M4-3).
    "Loading finished, searching may begin" (service baseline §2.3.2) belongs
    to the cell, not to each store. A standalone index has a private cell, so
    nothing changes for it. In a coupled cell every store reports the one flag,
    and `mark_ready()` flips it with a single assignment. So a hybrid reader
    can never see the dense index ready and the sparse index not ready: there
    is no second flag to lag behind. Readiness only goes from not ready to
    ready. A loader publishes before it marks ready, so a reader that sees
    ready and then reads `current` gets at least the loaded generation.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Mapping
from types import MappingProxyType

__all__ = ["Generations", "Invariant", "PartialPublicationError", "PublicationCell"]

Generations = Mapping[str, object]
Invariant = Callable[[Generations], None]


class PartialPublicationError(RuntimeError):
    """A write that does not cover every store of its cell.

    A composition fault, not a store fault: the stores are healthy, the caller
    tried to change only some of them.
    """


class PublicationCell:
    def __init__(self) -> None:
        self._current: Generations = MappingProxyType({})
        self._members: dict[str, object] = {}
        self._invariants: list[Invariant] = []
        self._lock = threading.Lock()
        self._owner: int | None = None
        self._ready = False

    @property
    def ready(self) -> bool:
        """Whether loading finished. One flag for every store of the cell."""
        return self._ready

    def mark_ready(self) -> None:
        """Declare every store of the cell searchable, in one assignment."""
        self._ready = True

    @property
    def current(self) -> Generations:
        """The published generation. Read it once and use that view."""
        return self._current

    @property
    def stores(self) -> frozenset[str]:
        return frozenset(self._members)

    @property
    def coupled(self) -> bool:
        return len(self._members) > 1

    def member(self, store: str) -> object | None:
        """The object attached under `store`, if any."""
        return self._members.get(store)

    def attach(self, store: str, member: object, invariant: Invariant | None = None) -> None:
        """Make `member` the cell's `store`. Only before the first publication.

        `invariant`, if given, is called with every candidate generation before
        it is published and refuses it by raising.
        """
        with self._lock:
            if store in self._members:
                raise ValueError(f"store {store!r} is already attached to this cell")
            if self._current:
                raise ValueError(
                    f"store {store!r} cannot join a publication cell that is not empty; "
                    "stores are coupled before the first publication"
                )
            self._members[store] = member
            if invariant is not None:
                self._invariants.append(invariant)

    def transaction(self, build: Callable[[Generations], Generations]) -> None:
        """Publish `build(current)` — the next generation of every attached store.

        `build` runs under the cell's lock with the generation it must build on.
        Nothing is published unless it returns exactly the attached stores.
        """
        if self._owner == threading.get_ident():
            # Would deadlock on the non-reentrant lock; it would also let an
            # inner write publish in the middle of an outer one.
            raise PartialPublicationError("nested publication transaction")
        with self._lock:
            self._owner = threading.get_ident()
            try:
                updates = build(self._current)
                if set(updates) != set(self._members):
                    raise PartialPublicationError(
                        f"a publication must cover every store of its cell "
                        f"{sorted(self._members)}; got {sorted(updates)}"
                    )
                for invariant in self._invariants:
                    invariant(updates)
                self._current = MappingProxyType(dict(updates))
            finally:
                self._owner = None
