#!/usr/bin/env python3
"""Concurrency self-test for the archive range-recovery stack.

Verifies the range-read concurrency fix against a live stack that was
started with a LOW fetch concurrency limit, e.g.:

    SHARD_MAX_CONCURRENCY=4 SHARD_TIMEOUT_SECONDS=2 ...

(see scripts/local_concurrency_check.sh for a one-command local run, or
`SHARD_MAX_CONCURRENCY=4 OBJECT_SIZE=1572864 docker compose up` for the
containerized variant).

Checks, against an object with more stripes than the concurrency limit:

  1. queueing time is not fetch time: with every slice delayed (but well
     below the fetch timeout), a full-object read keeps batches queued
     far longer than the timeout yet returns 200 byte-identical with no
     spurious recovery;
  2. the configured concurrency cap is actually respected (observed via
     /healthz shard_fetch stats while a large read is in flight);
  3. fairness: a single-stripe read that arrives while a large read still
     has batches queued starts and finishes promptly, long before the
     large read's fetches have all been sent;
  4. a REAL timeout (injected sleep >> fetch timeout) still triggers XOR
     recovery and returns verified bytes;
  5. a REAL corruption still triggers XOR recovery;
  6. two broken slices on one stripe still reject the whole segment with
     502 stripe_blocked.

Exit code is 0 only if every check passes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import threading
import time
from pathlib import Path

import httpx


class Reporter:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.failures: list[str] = []

    def check(self, name: str, ok: bool, detail: str = "") -> None:
        if ok:
            self.passed += 1
            print(f"  PASS  {name}")
        else:
            self.failed += 1
            self.failures.append(f"{name} :: {detail}")
            print(f"  FAIL  {name} -- {detail}")

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===")


def wait_healthy(client: httpx.Client, path: str, tries: int = 90) -> None:
    for _ in range(tries):
        try:
            r = client.get(path)
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(1.0)
    raise RuntimeError(f"service did not become healthy at {path}")


def inject_delay_all(
    src: httpx.Client, oid: str, stripes: int, delay_ms: int
) -> None:
    for s in range(stripes):
        for sl in ("a", "b"):
            r = src.post(
                "/faults",
                json={
                    "object_id": oid,
                    "stripe": s,
                    "slice": sl,
                    "mode": "delay",
                    "sleep_ms": delay_ms,
                },
            )
            r.raise_for_status()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:18000")
    parser.add_argument("--source", default="http://127.0.0.1:18081")
    parser.add_argument("--object-id", default="demo-archive-001")
    parser.add_argument("--original", required=True,
                        help="path to object.bin for byte comparison")
    parser.add_argument("--concurrency", type=int, default=4,
                        help="SHARD_MAX_CONCURRENCY the API was started with")
    parser.add_argument("--timeout", type=float, default=2.0,
                        help="SHARD_TIMEOUT_SECONDS the API was started with")
    parser.add_argument("--delay-ms", type=int, default=500,
                        help="per-slice delay to inject (must stay well below "
                             "the fetch timeout)")
    args = parser.parse_args()

    original = Path(args.original).read_bytes()
    size = len(original)
    stripes = (size + 65535) // 65536
    if stripes < args.concurrency * 3:
        print(
            f"warning: object has only {stripes} stripes; "
            f"want at least 3x concurrency ({args.concurrency}) for a "
            "meaningful queueing test",
            file=sys.stderr,
        )

    rep = Reporter()
    api = httpx.Client(base_url=args.api, timeout=180.0)
    src = httpx.Client(base_url=args.source, timeout=30.0)
    oid = args.object_id

    print(f"API         : {args.api}")
    print(f"Source      : {args.source}")
    print(f"Object      : {oid} ({size} bytes, {stripes} stripes)")
    print(f"Expect      : concurrency={args.concurrency} "
          f"timeout={args.timeout:g}s delay={args.delay_ms}ms")

    try:
        rep.section("0. health, config and fault reset")
        wait_healthy(api, "/healthz")
        wait_healthy(src, "/health")
        hz = api.get("/healthz").json()
        stats = hz.get("shard_fetch", {})
        rep.check(
            "healthz reports configured concurrency",
            stats.get("max_concurrency") == args.concurrency,
            f"shard_fetch={stats}",
        )
        src.post("/faults/reset").raise_for_status()

        rep.section(
            "1. queueing time is not fetch time (all slices delayed "
            f"{args.delay_ms}ms < timeout {args.timeout:g}s)"
        )
        inject_delay_all(src, oid, stripes, args.delay_ms)
        t0 = time.monotonic()
        r = api.get(f"/api/v1/objects/{oid}/range",
                    params={"offset": 0, "length": size})
        big_elapsed = time.monotonic() - t0
        print(f"  full read: status={r.status_code} "
              f"elapsed={big_elapsed:.1f}s bytes={len(r.content)}")
        rep.check("full read status 200", r.status_code == 200,
                  f"status={r.status_code} body={r.text[:300]}")
        rep.check("full read byte-identical", r.content == original,
                  f"sha={hashlib.sha256(r.content).hexdigest()[:16]}")
        rep.check(
            "no spurious recovery (X-Recovered-Stripes: none)",
            r.headers.get("x-recovered-stripes") == "none",
            r.headers.get("x-recovered-stripes", ""),
        )
        rep.check(
            f"read took longer than the {args.timeout:g}s fetch timeout "
            "(queued fetches were NOT failed)",
            big_elapsed > args.timeout,
            f"elapsed={big_elapsed:.1f}s",
        )

        rep.section("2. concurrency cap respected while large read runs")
        result: dict[str, object] = {}

        def big_read() -> None:
            t = time.monotonic()
            resp = api.get(f"/api/v1/objects/{oid}/range",
                           params={"offset": 0, "length": size})
            result["status"] = resp.status_code
            result["content"] = resp.content
            result["done_at"] = time.monotonic()
            result["elapsed"] = time.monotonic() - t

        worker = threading.Thread(target=big_read, daemon=True)
        worker.start()
        max_in_flight = 0
        max_queued = 0
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and worker.is_alive():
            try:
                s = api.get("/healthz", timeout=2.0).json().get("shard_fetch", {})
                max_in_flight = max(max_in_flight, int(s.get("in_flight", 0)))
                max_queued = max(max_queued, int(s.get("queued", 0)))
            except httpx.HTTPError:
                pass
            time.sleep(0.05)
        rep.check(
            f"in_flight never exceeded cap {args.concurrency}",
            0 < max_in_flight <= args.concurrency,
            f"max in_flight observed={max_in_flight}",
        )
        rep.check(
            "fetches were actually queued (batches waiting for slots)",
            max_queued > 0,
            f"max queued observed={max_queued}",
        )

        rep.section("3. fairness: single-stripe read jumps the queued backlog")
        # The big read from section 2 is still running with most of its
        # batches queued.  A single-stripe read arrives now; with fair
        # (round-robin) scheduling it gets a slot after the next releases
        # instead of waiting behind the whole backlog.
        last_stripe_off = (stripes - 1) * 65536 + 10
        t0 = time.monotonic()
        r_small = api.get(
            f"/api/v1/objects/{oid}/range",
            params={"offset": last_stripe_off, "length": 100},
        )
        small_elapsed = time.monotonic() - t0
        small_done_at = time.monotonic()
        worker.join(timeout=120.0)
        big_done_at = float(result.get("done_at", time.monotonic()))
        print(f"  small read: status={r_small.status_code} "
              f"elapsed={small_elapsed:.1f}s")
        print(f"  big read  : status={result.get('status')} "
              f"elapsed={float(result.get('elapsed', 0)):.1f}s")
        rep.check("small read status 200", r_small.status_code == 200,
                  f"status={r_small.status_code}")
        rep.check("small read bytes correct",
                  r_small.content == original[last_stripe_off:last_stripe_off + 100])
        rep.check(
            "small read finished well before the big read",
            small_done_at < big_done_at - 1.0,
            f"small done {big_done_at - small_done_at:.1f}s before big",
        )
        rep.check(
            "small read did not wait for the backlog "
            f"(elapsed {small_elapsed:.1f}s << big "
            f"{float(result.get('elapsed', 0)):.1f}s)",
            small_elapsed < 0.5 * float(result.get("elapsed", 1)),
            f"small={small_elapsed:.1f}s",
        )
        rep.check("big read status 200", result.get("status") == 200,
                  f"status={result.get('status')}")
        rep.check("big read byte-identical",
                  result.get("content") == original)
        src.post("/faults/reset").raise_for_status()

        rep.section("4. REAL timeout still recovers (injected sleep 8s)")
        r = src.post("/faults", json={
            "object_id": oid, "stripe": 3, "slice": "a",
            "mode": "timeout", "sleep_ms": 8000,
        })
        rep.check("inject timeout (3,a)", r.status_code == 200, r.text[:200])
        t0 = time.monotonic()
        r = api.get(f"/api/v1/objects/{oid}/range",
                    params={"offset": 3 * 65536 + 5, "length": 200})
        elapsed = time.monotonic() - t0
        rep.check("timeout-recovery read 200", r.status_code == 200,
                  f"status={r.status_code} body={r.text[:300]}")
        rep.check("timeout-recovery bytes correct",
                  r.content == original[3 * 65536 + 5:3 * 65536 + 205])
        rep.check("stripe 3 flagged recovered",
                  "3" in (r.headers.get("x-recovered-stripes") or "").split(","),
                  r.headers.get("x-recovered-stripes", ""))
        rep.check("recovery bounded (<20s)", elapsed < 20, f"{elapsed:.1f}s")
        src.post("/faults/reset").raise_for_status()

        rep.section("5. REAL corruption still recovers")
        src.post("/faults", json={
            "object_id": oid, "stripe": 5, "slice": "b", "mode": "corrupt",
        }).raise_for_status()
        r = api.get(f"/api/v1/objects/{oid}/range",
                    params={"offset": 5 * 65536 + 40000, "length": 500})
        rep.check("corrupt-recovery read 200", r.status_code == 200,
                  f"status={r.status_code} body={r.text[:300]}")
        rep.check("corrupt-recovery bytes correct",
                  r.content == original[5 * 65536 + 40000:5 * 65536 + 40500])
        rep.check("stripe 5 flagged recovered",
                  "5" in (r.headers.get("x-recovered-stripes") or "").split(","),
                  r.headers.get("x-recovered-stripes", ""))
        src.post("/faults/reset").raise_for_status()

        rep.section("6. unrecoverable stripe still rejects the whole segment")
        src.post("/faults", json={
            "object_id": oid, "stripe": 6, "slice": "a", "mode": "corrupt",
        }).raise_for_status()
        src.post("/faults", json={
            "object_id": oid, "stripe": 6, "slice": "p",
            "mode": "timeout", "sleep_ms": 8000,
        }).raise_for_status()
        r = api.get(f"/api/v1/objects/{oid}/range",
                    params={"offset": 6 * 65536 + 1, "length": 100})
        rep.check("unrecoverable read -> 502", r.status_code == 502,
                  f"status={r.status_code} body={r.text[:400]}")
        try:
            err = r.json()
        except json.JSONDecodeError:
            err = {}
        rep.check("error code stripe_blocked",
                  err.get("error") == "stripe_blocked", str(err.get("error")))
        blocked = err.get("blocked_stripes", [])
        rep.check("blocked stripe is 6",
                  [b.get("stripe") for b in blocked] == [6], str(blocked)[:300])
        src.post("/faults/reset").raise_for_status()

        rep.section("7. baseline restored")
        r = api.get(f"/api/v1/objects/{oid}/range",
                    params={"offset": 0, "length": 1000})
        rep.check("baseline read 200", r.status_code == 200)
        rep.check("baseline bytes correct", r.content == original[:1000])

    finally:
        api.close()
        src.close()

    print(f"\n{'=' * 60}")
    print(f"CONCURRENCY-TEST RESULT: {rep.passed} passed, {rep.failed} failed")
    if rep.failures:
        print("Failures:")
        for f in rep.failures:
            print(f"  - {f}")
        return 1
    print("All concurrency, fairness and real-fault checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
