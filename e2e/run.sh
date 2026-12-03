#!/usr/bin/env bash
# Usage: e2e/run.sh axum|actix
# Builds the app, which serves and drives its own requests, then checks what reached the spec's mock ingest.
set -euo pipefail
APP=$1
ROOT=$(cd "$(dirname "$0")/.." && pwd)
SPEC=${SPEC_DIR:-$ROOT/../spec}
PORT=${INGEST_PORT:-4377}
export TASALIO_KEY=tsl_sk_e2e
export TASALIO_HOST=http://127.0.0.1:$PORT
export E2E_HEARTBEAT=0123456789abcdef0123456789abcdef

cargo build -q --manifest-path "$ROOT/e2e/apps/$APP/Cargo.toml"
node "$SPEC/mock-ingest/server.mjs" "$PORT" > /dev/null &
trap 'kill $! 2>/dev/null || true' EXIT
sleep 1
"$ROOT/e2e/apps/$APP/target/debug/e2e-$APP" 2> /dev/null
node "$ROOT/e2e/check.mjs" "$APP" "$TASALIO_HOST"
