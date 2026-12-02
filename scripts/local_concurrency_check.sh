#!/usr/bin/env bash
# One-command local verification of the range-read concurrency fix
# (no Docker required): seeds a 24-stripe object into a temp dir, starts
# the shard source and the API with a LOW fetch concurrency limit
# (SHARD_MAX_CONCURRENCY=4), runs scripts/concurrency_check.py against
# them, and cleans up.
#
#   bash scripts/local_concurrency_check.sh
#
# Override ports/paths if needed:
#   API_PORT=18000 SOURCE_PORT=18081 bash scripts/local_concurrency_check.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON="${PYTHON:-python3}"
API_PORT="${API_PORT:-18000}"
SOURCE_PORT="${SOURCE_PORT:-18081}"
OID="${OBJECT_ID:-demo-archive-001}"
OBJECT_SIZE="${OBJECT_SIZE:-1572864}"   # 24 stripes of 64 KiB
CONCURRENCY="${SHARD_MAX_CONCURRENCY:-4}"
TIMEOUT="${SHARD_TIMEOUT_SECONDS:-2}"

DATA_DIR="$(mktemp -d /tmp/arc-concurrency-data.XXXXXX)"
LOG_DIR="$(mktemp -d /tmp/arc-concurrency-logs.XXXXXX)"
SRC_PID=""
API_PID=""

cleanup() {
  [[ -n "$API_PID" ]] && kill "$API_PID" 2>/dev/null || true
  [[ -n "$SRC_PID" ]] && kill "$SRC_PID" 2>/dev/null || true
  wait 2>/dev/null || true
  echo "[concurrency-check] data kept at $DATA_DIR"
  echo "[concurrency-check] logs kept at $LOG_DIR"
}
trap cleanup EXIT

echo "[concurrency-check] 1/4 seed $OBJECT_SIZE-byte object into $DATA_DIR"
"$PYTHON" "$ROOT/shard_source/seed.py" \
  --data-dir "$DATA_DIR" --object-id "$OID" --size "$OBJECT_SIZE"

echo "[concurrency-check] 2/4 start source :$SOURCE_PORT and api :$API_PORT (SHARD_MAX_CONCURRENCY=$CONCURRENCY SHARD_TIMEOUT_SECONDS=$TIMEOUT)"
DATA_DIR="$DATA_DIR" OBJECT_ID="$OID" PYTHONPATH="$ROOT/shard_source" \
  nohup "$PYTHON" -m uvicorn server:app --host 127.0.0.1 --port "$SOURCE_PORT" \
  >"$LOG_DIR/source.log" 2>&1 &
SRC_PID=$!

MANIFEST_URL="http://127.0.0.1:$SOURCE_PORT/manifest/$OID" \
SHARD_SOURCE_BASE_URL="http://127.0.0.1:$SOURCE_PORT" \
SHARD_TIMEOUT_SECONDS="$TIMEOUT" \
SHARD_MAX_CONCURRENCY="$CONCURRENCY" \
PYTHONPATH="$ROOT/api" \
  nohup "$PYTHON" -m uvicorn app.main:app --host 127.0.0.1 --port "$API_PORT" \
  >"$LOG_DIR/api.log" 2>&1 &
API_PID=$!

curl -fsS --retry 60 --retry-connrefused --retry-delay 1 \
  "http://127.0.0.1:$SOURCE_PORT/health" -o /dev/null
curl -fsS --retry 60 --retry-connrefused --retry-delay 1 \
  "http://127.0.0.1:$API_PORT/healthz" -o /dev/null
echo "[concurrency-check] both services healthy"

echo "[concurrency-check] 3/4 run concurrency assertions"
"$PYTHON" "$ROOT/scripts/concurrency_check.py" \
  --api "http://127.0.0.1:$API_PORT" \
  --source "http://127.0.0.1:$SOURCE_PORT" \
  --object-id "$OID" \
  --original "$DATA_DIR/objects/$OID/object.bin" \
  --concurrency "$CONCURRENCY" \
  --timeout "$TIMEOUT"

echo "[concurrency-check] 4/4 done"
