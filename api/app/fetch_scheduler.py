"""Fair concurrency scheduler for shard fetches.

Every slice fetch sent to the shard source -- direct data-slice reads and
XOR-repair reads alike -- passes through one process-wide scheduler that
caps how many HTTP requests are in flight at any moment
(``SHARD_MAX_CONCURRENCY``).

Fairness model
--------------
Each incoming range request is a *session*.  Pending fetches wait in
per-session FIFO queues and sessions are served round-robin: when a slot
frees, the session at the front of the rotation is granted the slot and
moves to the back of the rotation.  A single-stripe read that arrives
while a large range read still has batches queued is therefore granted a
slot after at most a couple of releases -- it starts fetching long before
the large read's backlog has been fully sent, instead of waiting behind
it (which a plain FIFO semaphore would enforce).

Timeout model
-------------
Only the time *after* a fetch has been granted a slot counts against the
per-fetch timeout (enforced by the HTTP client when the request is actually
sent).  Queueing time is unbounded and is never reported as a fetch
timeout.
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Hashable, Iterator
from contextlib import asynccontextmanager


class FetchSession:
    """Fairness identity for one logical read (e.g. one range request).

    Fetches submitted under the same session are served FIFO; sessions are
    served round-robin against each other.  Identity (not ``label``) is
    what distinguishes sessions.
    """

    __slots__ = ("label",)

    def __init__(self, label: str = "") -> None:
        self.label = label

    def __repr__(self) -> str:
        return f"FetchSession({self.label!r})"


class FetchScheduler:
    """Async slot allocator: global capacity, round-robin across sessions."""

    def __init__(self, max_concurrency: int) -> None:
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")
        self._max_concurrency = max_concurrency
        self._running = 0
        # Sessions with queued waiters, in rotation order; each maps to a
        # FIFO of pending futures.  All mutations happen on the event loop
        # without awaits, so no locking is needed.
        self._order: deque[Hashable] = deque()
        self._queues: dict[Hashable, deque[asyncio.Future[None]]] = {}

    @property
    def max_concurrency(self) -> int:
        return self._max_concurrency

    @property
    def in_flight(self) -> int:
        """Fetches currently holding a slot (i.e. actually being sent)."""
        return self._running

    @property
    def queued(self) -> int:
        """Fetches waiting for a slot (queueing time is not fetch time)."""
        return sum(len(queue) for queue in self._queues.values())

    @asynccontextmanager
    async def slot(self, session: Hashable) -> Iterator[None]:
        """Context manager: hold a fetch slot for ``session``."""
        await self.acquire(session)
        try:
            yield
        finally:
            self.release()

    async def acquire(self, session: Hashable) -> None:
        """Wait until ``session`` is granted a fetch slot."""
        loop = asyncio.get_running_loop()
        waiter: asyncio.Future[None] = loop.create_future()
        queue = self._queues.get(session)
        if queue is None:
            queue = deque()
            self._queues[session] = queue
            self._order.append(session)
        queue.append(waiter)
        self._dispatch()
        try:
            await waiter
        except BaseException:
            if waiter.done() and not waiter.cancelled():
                # Cancelled in the tiny window after the slot was granted:
                # hand the slot back instead of leaking the capacity.
                self.release()
            else:
                # Never dispatched: drop the dead waiter so the queue does
                # not accumulate cancelled entries.
                waiter.cancel()
                self._discard(session, waiter)
            raise

    def release(self) -> None:
        """Return one slot and dispatch the next waiter, if any."""
        # Clamp defensively: a double release must neither corrupt the count
        # nor raise inside someone else's exception path.
        self._running = max(0, self._running - 1)
        self._dispatch()

    def _discard(self, session: Hashable, waiter: asyncio.Future[None]) -> None:
        queue = self._queues.get(session)
        if queue is None:
            return
        try:
            queue.remove(waiter)
        except ValueError:
            pass
        if not queue:
            del self._queues[session]
            try:
                self._order.remove(session)
            except ValueError:
                pass

    def _dispatch(self) -> None:
        while self._running < self._max_concurrency and self._order:
            session = self._order[0]
            queue = self._queues[session]
            waiter = queue.popleft()
            if queue:
                # Rotate: the next slot goes to the next session in line.
                self._order.rotate(-1)
            else:
                del self._queues[session]
                self._order.popleft()
            if waiter.cancelled():
                continue
            self._running += 1
            waiter.set_result(None)
