"""Unit tests for the fair fetch scheduler.

Run from the repository root:
    PYTHONPATH=api python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "api"))

from app.fetch_scheduler import FetchScheduler, FetchSession  # noqa: E402


class CapacityTests(unittest.IsolatedAsyncioTestCase):
    async def test_capacity_never_exceeded_and_all_complete(self) -> None:
        scheduler = FetchScheduler(3)
        running = 0
        peak = 0
        done = 0

        async def work(session: FetchSession) -> None:
            nonlocal running, peak, done
            async with scheduler.slot(session):
                running += 1
                peak = max(peak, running)
                await asyncio.sleep(0.01)
                running -= 1
                done += 1

        session = FetchSession("bulk")
        await asyncio.gather(*(work(session) for _ in range(20)))
        self.assertEqual(done, 20)
        self.assertLessEqual(peak, 3)
        self.assertEqual(scheduler.in_flight, 0)
        self.assertEqual(scheduler.queued, 0)

    async def test_invalid_capacity_rejected(self) -> None:
        with self.assertRaises(ValueError):
            FetchScheduler(0)

    async def test_stats_reflect_queue(self) -> None:
        scheduler = FetchScheduler(1)
        session = FetchSession("s")
        blocker = asyncio.create_task(self._hold(scheduler, session, 0.05))
        await asyncio.sleep(0)  # let the blocker take the only slot
        waiter = asyncio.create_task(self._hold(scheduler, session, 0))
        await asyncio.sleep(0)
        self.assertEqual(scheduler.in_flight, 1)
        self.assertEqual(scheduler.queued, 1)
        await asyncio.gather(blocker, waiter)
        self.assertEqual(scheduler.in_flight, 0)
        self.assertEqual(scheduler.queued, 0)

    @staticmethod
    async def _hold(
        scheduler: FetchScheduler, session: FetchSession, delay: float
    ) -> None:
        async with scheduler.slot(session):
            await asyncio.sleep(delay)


class OrderingTests(unittest.IsolatedAsyncioTestCase):
    async def test_fifo_within_one_session(self) -> None:
        scheduler = FetchScheduler(1)
        session = FetchSession("big")
        started: list[int] = []

        async def work(i: int) -> None:
            async with scheduler.slot(session):
                started.append(i)
                await asyncio.sleep(0.001)

        await asyncio.gather(*(work(i) for i in range(6)))
        self.assertEqual(started, [0, 1, 2, 3, 4, 5])

    async def test_small_session_not_stuck_behind_big_backlog(self) -> None:
        """A later single-fetch session starts before the big session's
        queued fetches have all been sent (round-robin fairness)."""
        scheduler = FetchScheduler(1)
        big = FetchSession("big-range")
        small = FetchSession("small-range")
        started: list[str] = []

        async def work(session: FetchSession, name: str) -> None:
            async with scheduler.slot(session):
                started.append(name)
                await asyncio.sleep(0.005)

        big_tasks = [
            asyncio.create_task(work(big, f"B{i}")) for i in range(5)
        ]
        await asyncio.sleep(0)  # B0 takes the slot, B1..B4 queue up
        small_task = asyncio.create_task(work(small, "S0"))
        await asyncio.gather(*big_tasks, small_task)

        # FIFO would give B0,B1,B2,B3,B4,S0; round-robin interleaves S0
        # right after the currently running fetch and one rotation.
        self.assertEqual(started[0], "B0")
        self.assertEqual(started.index("S0"), 2)
        self.assertLess(
            started.index("S0"),
            started.index("B3"),
            "small read must start before the big backlog is fully sent",
        )

    async def test_fairness_with_capacity_two(self) -> None:
        scheduler = FetchScheduler(2)
        big = FetchSession("big-range")
        small = FetchSession("small-range")
        started: list[str] = []

        async def work(session: FetchSession, name: str) -> None:
            async with scheduler.slot(session):
                started.append(name)
                await asyncio.sleep(0.005)

        big_tasks = [
            asyncio.create_task(work(big, f"B{i}")) for i in range(6)
        ]
        await asyncio.sleep(0)  # B0,B1 running; B2..B5 queued
        small_task = asyncio.create_task(work(small, "S0"))
        await asyncio.gather(*big_tasks, small_task)

        self.assertEqual(started[:2], ["B0", "B1"])
        self.assertLess(
            started.index("S0"),
            started.index("B4"),
            "small read interleaves instead of waiting for the whole backlog",
        )
        self.assertEqual(len(started), 7)

    async def test_late_sessions_not_stuck_behind_deep_backlog(self) -> None:
        """Two single-fetch sessions arriving behind a deep backlog both
        start before the backlog is exhausted (no head-of-line blocking)."""
        scheduler = FetchScheduler(1)
        big = FetchSession("big-range")
        small1 = FetchSession("small-1")
        small2 = FetchSession("small-2")
        started: list[str] = []

        async def work(session: FetchSession, name: str) -> None:
            async with scheduler.slot(session):
                started.append(name)
                await asyncio.sleep(0.002)

        big_tasks = [
            asyncio.create_task(work(big, f"B{i}")) for i in range(5)
        ]
        await asyncio.sleep(0)  # B0 running; B1..B4 queued
        s1 = asyncio.create_task(work(small1, "S1"))
        s2 = asyncio.create_task(work(small2, "S2"))
        await asyncio.gather(*big_tasks, s1, s2)

        self.assertEqual(started[0], "B0")
        # Rotation: B1, S1, S2, then the rest of the big backlog.
        self.assertEqual(started[1:4], ["B1", "S1", "S2"])
        self.assertLess(started.index("S2"), started.index("B2"))

    async def test_fifo_tie_break_by_arrival(self) -> None:
        """When fetches of different sessions interleave at arrival time,
        earlier arrivals are served first; per-session order stays FIFO."""
        scheduler = FetchScheduler(1)
        sessions = [FetchSession(f"s{i}") for i in range(3)]
        started: list[str] = []

        async def work(session: FetchSession, name: str) -> None:
            async with scheduler.slot(session):
                started.append(name)
                await asyncio.sleep(0.001)

        tasks = []
        for si, session in enumerate(sessions):
            for fi in range(2):
                tasks.append(asyncio.create_task(work(session, f"s{si}f{fi}")))
        await asyncio.gather(*tasks)
        self.assertEqual(len(started), 6)
        # FIFO within each session.
        for si in range(3):
            self.assertLess(
                started.index(f"s{si}f0"), started.index(f"s{si}f1")
            )


class CancellationTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancelled_waiter_is_removed_and_slot_not_leaked(self) -> None:
        scheduler = FetchScheduler(1)
        holder = FetchSession("holder")
        waiter_session = FetchSession("waiter")

        async with scheduler.slot(holder):
            task = asyncio.create_task(scheduler.acquire(waiter_session))
            await asyncio.sleep(0)
            self.assertEqual(scheduler.queued, 1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertEqual(scheduler.queued, 0)

        # The only slot must be reusable immediately afterwards.
        async with scheduler.slot(waiter_session):
            self.assertEqual(scheduler.in_flight, 1)
        self.assertEqual(scheduler.in_flight, 0)

    async def test_cancelled_waiter_is_skipped_during_dispatch(self) -> None:
        scheduler = FetchScheduler(1)
        session = FetchSession("s")

        async with scheduler.slot(session):
            doomed = asyncio.create_task(scheduler.acquire(session))
            survivor = asyncio.create_task(scheduler.acquire(session))
            await asyncio.sleep(0)
            doomed.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await doomed
        # Leaving the first slot dispatches the survivor, not the cancelled
        # waiter.
        await asyncio.wait_for(survivor, timeout=1.0)
        scheduler.release()
        self.assertEqual(scheduler.in_flight, 0)
        self.assertEqual(scheduler.queued, 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
