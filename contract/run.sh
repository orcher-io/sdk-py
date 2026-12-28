#!/usr/bin/env bash
# Run the shared contract scenarios against the Python contract worker.
#
# The Orcher engine must already be listening on the gRPC port; this script
# does not start one.
#
# Requires the built native module (`maturin develop` or `pip install -e .`).
# Set PYTHON to use a different interpreter, such as a venv's.
#
# orcher-verify, sdk-core's scenario runner, runs every scenario and starts
# this SDK's worker (contract/run.py) itself, once for each queue a scenario
# needs. It is installed from sdk-core at the commit contract/orcher-verify.rev
# names (the commit CI's contract action runs too), on first use with cargo,
# under ORCHER_VERIFY_ROOT (default ~/.cache/orcher-verify). Set ORCHER_VERIFY
# to an orcher-verify binary to use that one instead. Arguments are passed on
# to orcher-verify scenarios (such as --only <id>).
set -euo pipefail

SERVER_URL="${ORCHER_SERVER_URL:-http://localhost:50051}"
PORT="${SERVER_URL##*:}"
PYTHON="${PYTHON:-python3}"

cd "$(dirname "$0")/.."

if ! nc -z localhost "$PORT" 2>/dev/null; then
  echo "error: no engine reachable on localhost:$PORT" >&2
  echo "       start one from the orcher repo: cargo run --release --bin orchestrator" >&2
  exit 2
fi

if [ -z "${ORCHER_VERIFY:-}" ]; then
  REV="$(tr -d '[:space:]' < contract/orcher-verify.rev)"
  ROOT="${ORCHER_VERIFY_ROOT:-$HOME/.cache/orcher-verify}/$REV"
  if [ ! -x "$ROOT/bin/orcher-verify" ]; then
    echo "contract: installing orcher-verify from sdk-core $REV" >&2
    cargo install -q --git https://github.com/orcher-io/sdk-core --rev "$REV" \
      --root "$ROOT" orcher-verify
  fi
  export ORCHER_VERIFY="$ROOT/bin/orcher-verify"
fi

QUEUE="contract-$$"
REPORTS="$(mktemp -d "${TMPDIR:-/tmp}/orcher-contract-wire.XXXXXX")"
trap 'rm -rf "$REPORTS"' EXIT

status=0
ORCHER_CONTRACT_WIRE_REPORT="$REPORTS" "$ORCHER_VERIFY" scenarios \
  --server-url "$SERVER_URL" \
  --namespace "${ORCHER_NAMESPACE:-contract}" \
  --sdk python \
  --task-queue "$QUEUE" \
  --worker-command "env PYTHONPATH=src:contract $PYTHON contract/run.py" \
  "$@" || status=$?

# The worker that served the suite checked its own wire measurements when stopped.
contract/check-wire-reports.sh "$REPORTS" "$QUEUE" || status=1
exit "$status"
