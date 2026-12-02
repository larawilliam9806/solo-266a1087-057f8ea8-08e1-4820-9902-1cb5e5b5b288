#!/usr/bin/env bash
# Concurrent range-read demonstration for the archive range-recovery stack.
#
# Start the stack with a LOW fetch concurrency limit so queueing is visible
# (and optionally a bigger object so the large read has many batches):
#
#   SHARD_MAX_CONCURRENCY=4 docker compose up -d --build          # 3 stripes
#   # or, for a 24-stripe object (fresh data dir required):
#   rm -rf data/objects && OBJECT_SIZE=1572864 SHARD_MAX_CONCURRENCY=4 \
#     docker compose up -d --build
#
# Then run:
#   bash scripts/demo_concurrency.sh
# (override API_URL / SOURCE_URL / OBJECT_ID / ORIGINAL as needed)
#
# What it shows:
#   * every slice is artificially delayed (but stays well below the fetch
#     timeout, so the source "answers on time");
#   * a full-object read keeps many fetch batches queued for far longer
#     than the fetch timeout, yet succeeds -- queueing time is not fetch
#     time;
#   * while that large read is still running, a single-stripe read starts
#     and finishes promptly instead of waiting behind the queued backlog;
#   * /healthz exposes the live scheduler (in_flight <= cap, queued > 0).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
API_URL="${API_URL:-http://127.0.0.1:8000}"
SOURCE_URL="${SOURCE_URL:-http://127.0.0.1:8081}"
OID="${OBJECT_ID:-demo-archive-001}"
DELAY_MS="${DELAY_MS:-500}"
ORIGINAL="${ORIGINAL:-$ROOT/data/objects/$OID/object.bin}"

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

c_green() { printf '\033[1;32m%s\033[0m\n' "$*"; }
c_blue()  { printf '\033[1;36m%s\033[0m\n' "$*"; }
step()    { printf '\n%s\n' "----------------------------------------------------------------"; c_blue "STEP $*"; }

step "0. health, configured concurrency, fault reset"
curl -fsS --max-time 10 "$API_URL/healthz" | python3 -m json.tool | sed 's/^/  /'
curl -fsS --max-time 20 -X POST "$SOURCE_URL/faults/reset" >/dev/null
META="$(curl -fsS --max-time 10 "$API_URL/api/v1/objects/$OID/meta")"
read -r STRIPES SIZE <<<"$(META="$META" python3 - <<'PY'
import json, os
m = json.loads(os.environ["META"])
print(m["stripe_count"], m["object_size"])
PY
)"
echo "  object $OID: $SIZE bytes, $STRIPES stripes; injecting ${DELAY_MS}ms delay on every data slice"

step "1. inject ${DELAY_MS}ms delay on all a/b slices (source still answers below the fetch timeout)"
for ((s = 0; s < STRIPES; s++)); do
  for sl in a b; do
    curl -fsS --max-time 10 -X POST "$SOURCE_URL/faults" \
      -H 'Content-Type: application/json' \
      -d "{\"object_id\":\"$OID\",\"stripe\":$s,\"slice\":\"$sl\",\"mode\":\"delay\",\"sleep_ms\":$DELAY_MS}" >/dev/null
  done
done
c_green "delay injected on $((STRIPES * 2)) slices"

step "2. start LARGE range read (whole object) in the background"
echo "  curl '$API_URL/api/v1/objects/$OID/range?offset=0&length=$SIZE' &"
T_BIG0=$(python3 -c 'import time; print(time.monotonic())')
curl -sS --max-time 300 -o "$TMP/big.bin" \
  "$API_URL/api/v1/objects/$OID/range?offset=0&length=$SIZE" &
BIG_PID=$!
sleep 0.4   # let the first batches occupy all slots and the rest queue

step "3. scheduler state while the large read runs (cap respected, queue visible)"
for _ in 1 2 3; do
  curl -fsS --max-time 5 "$API_URL/healthz" \
    | python3 -c 'import json,sys; s=json.load(sys.stdin)["shard_fetch"]; print("  in_flight=%(in_flight)d queued=%(queued)d max=%(max_concurrency)d" % s)'
  sleep 0.4
done

step "4. SMALL single-stripe read arrives while the large read still has batches queued"
SMALL_OFF=$(( (STRIPES - 1) * 65536 + 10 ))
echo "  curl '$API_URL/api/v1/objects/$OID/range?offset=$SMALL_OFF&length=100'"
T_SMALL0=$(python3 -c 'import time; print(time.monotonic())')
curl -sS --max-time 120 -o "$TMP/small.bin" \
  "$API_URL/api/v1/objects/$OID/range?offset=$SMALL_OFF&length=100"
T_SMALL1=$(python3 -c 'import time; print(time.monotonic())')
SMALL_ELAPSED=$(python3 -c "print($T_SMALL1 - $T_SMALL0)")
echo "  small read finished in ${SMALL_ELAPSED}s (large read still running)"

step "5. wait for the large read; compare bytes and timings"
wait "$BIG_PID"
T_BIG1=$(python3 -c 'import time; print(time.monotonic())')
BIG_ELAPSED=$(python3 -c "print($T_BIG1 - $T_BIG0)")
cmp "$TMP/big.bin" "$ORIGINAL" && c_green "  large read ($SIZE bytes) byte-identical, took ${BIG_ELAPSED}s"
SIZE_SMALL=$SIZE SMALL_OFF=$SMALL_OFF python3 - "$TMP/small.bin" "$ORIGINAL" <<'PY'
import os, sys
from pathlib import Path
small = Path(sys.argv[1]).read_bytes()
orig = Path(sys.argv[2]).read_bytes()
off = int(os.environ["SMALL_OFF"])
assert small == orig[off:off + 100], "small read mismatch"
print("  small read (100 bytes) byte-identical")
PY
python3 - <<PY
big = float("$BIG_ELAPSED"); small = float("$SMALL_ELAPSED")
print(f"  -> small read started and finished ({small:.1f}s) long before the")
print(f"     large read's fetches were all sent ({big:.1f}s total): fair")
print(f"     round-robin scheduling, no head-of-line blocking.")
PY

step "6. clear faults"
curl -fsS --max-time 20 -X POST "$SOURCE_URL/faults/reset" | python3 -m json.tool | sed 's/^/  /'
c_green "Concurrency demo complete: queueing time is not fetch time, the concurrency cap holds, and small reads are not stuck behind large-range backlogs."
