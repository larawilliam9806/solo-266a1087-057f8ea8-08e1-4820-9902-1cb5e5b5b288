"""HTTP client for the local shard source.

Concurrency and timeout model
-----------------------------
All slice fetches -- direct data-slice reads and XOR-repair reads alike --
share one :class:`~app.fetch_scheduler.FetchScheduler` whose capacity is
``SHARD_MAX_CONCURRENCY``.  A fetch waits for a scheduler slot *before* any
HTTP request is sent, and the per-request timeout only starts ticking once
the request is actually on the wire:

* time spent waiting for a slot is queueing time, never fetch time, so a
  large range read with many queued batches is not reported as a string of
  timeouts;
* sessions (one per incoming range request) are served round-robin, so a
  small read that arrives behind a large read's backlog still starts
  fetching after the next couple of slot releases.

The httpx pool is sized to the scheduler capacity so it can always serve a
granted slot immediately, and its acquisition timeout is disabled: the
scheduler is the only queue, and only the scheduler's (uncounted) waiting
may delay a request before it is sent.
"""

from __future__ import annotations

from collections.abc import Hashable

import httpx

from .fetch_scheduler import FetchScheduler, FetchSession


class SliceFetchError(Exception):
    """A slice could not be fetched as verified raw bytes.

    ``category`` is one of ``timeout`` / ``network`` / ``http`` and is used
    in the blocked-stripe report.  Checksum / length failures are reported by
    the recovery layer after a successful HTTP response.
    """

    def __init__(
        self,
        category: str,
        message: str,
        status_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.category = category
        self.message = message
        self.status_code = status_code


class ShardSourceClient:
    def __init__(
        self,
        base_url: str,
        timeout_seconds: float,
        max_concurrency: int = 16,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.scheduler = FetchScheduler(max(1, int(max_concurrency)))
        # Cap the connect timeout separately so a dead host fails fast even
        # when the overall per-request budget is generous.  Disable the pool
        # acquisition timeout entirely (pool=None): waiting for a connection
        # slot is queueing time and must never surface as a fetch timeout.
        timeout = httpx.Timeout(
            timeout_seconds,
            connect=min(3.0, max(0.5, timeout_seconds)),
            pool=None,
        )
        # The pool must never be the bottleneck: every granted scheduler
        # slot gets its own connection, so requests never queue inside
        # httpx behind other in-flight requests.
        limits = httpx.Limits(
            max_connections=self.scheduler.max_concurrency,
            max_keepalive_connections=self.scheduler.max_concurrency,
        )
        self._client = httpx.AsyncClient(
            timeout=timeout,
            limits=limits,
            follow_redirects=True,
            headers={"User-Agent": "archive-range-recovery/1.0"},
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    def new_session(self, label: str = "") -> FetchSession:
        """Start a fairness session; use one per incoming range request."""
        return FetchSession(label)

    def scheduler_stats(self) -> dict[str, int]:
        """Live view of the fetch scheduler for health/debug endpoints."""
        return {
            "max_concurrency": self.scheduler.max_concurrency,
            "in_flight": self.scheduler.in_flight,
            "queued": self.scheduler.queued,
        }

    def slice_url(self, object_id: str, stripe: int, slice_id: str) -> str:
        return (
            f"{self.base_url}/shards/{object_id}/{stripe}/{slice_id}"
        )

    async def fetch_slice(
        self,
        object_id: str,
        stripe: int,
        slice_id: str,
        *,
        session: Hashable | None = None,
    ) -> bytes:
        url = self.slice_url(object_id, stripe, slice_id)
        if session is None:
            # Ungrouped fetch: its own one-shot session, so ungrouped
            # fetches interleave fairly with everything else.
            session = self.new_session()
        # Wait for a fetch slot first.  The timeout budget below starts only
        # now, when the request is actually sent -- slot queueing time is
        # not counted.
        async with self.scheduler.slot(session):
            try:
                response = await self._client.get(url)
            except httpx.TimeoutException as exc:
                raise SliceFetchError(
                    "timeout",
                    f"GET {url} timed out after {self.timeout_seconds:g}s: {exc}",
                ) from exc
            except httpx.HTTPError as exc:  # connection reset, DNS, etc.
                raise SliceFetchError(
                    "network", f"GET {url} failed: {type(exc).__name__}: {exc}"
                ) from exc

        if response.status_code != 200:
            raise SliceFetchError(
                "http",
                f"GET {url} returned HTTP {response.status_code}: "
                f"{response.text[:200]}",
                status_code=response.status_code,
            )
        return response.content
