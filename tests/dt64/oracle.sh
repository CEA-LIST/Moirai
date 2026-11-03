#!/usr/bin/env bash
# DT.64 oracle: a governed model_node exports the signed governance operations it has admitted
# (GET /api/governance/export, and the operation in GET /api/governance/ops/<hash>), and
# audit_replay's step 10 passes on that export. Spec: cea-cdrt-knowledge/spec/items/DT.64.md,
# quick lane.
#
# Exit 0 only if model_node (B1), audit_replay (B2) and gov-mint (B3) build, the L2 run's test is
# ok, no harness error is printed, and the 20 registered checks are all printed and all PASS.
# Last line: `DT.64 ORACLE: PASS` or `DT.64 ORACLE: FAIL (...)`.
#
# No Docker, no network namespace, no bubblewrap: the run starts three model_node processes on
# 127.0.0.1 and port 0 over TCP, runs gov-mint and audit_replay directly as child processes, draws
# every seed from /dev/urandom into DT64_SCRATCH (never printed), and kills the nodes by PID.
#
# DT64_ROOT     tree under test (default: the workspace holding this script)
# DT64_LOGDIR   where each command's full output goes (default: $TMPDIR/dt64-oracle)
# DT64_SCRATCH  scratch for the run, its seed files and the audit files (default: $DT64_LOGDIR/scratch)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT64_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT64_LOGDIR:-${TMPDIR:-/tmp}/dt64-oracle}"
SCRATCH="${DT64_SCRATCH:-$LOGDIR/scratch}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
CHECKS=20
mkdir -p "$LOGDIR" "$SCRATCH"
REV="$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
CARGO=(nice -n 10 cargo)
fails=0
pass() { printf 'PASS %s\n' "$1"; }
fail() { printf 'FAIL %s: %s\n' "$1" "$2"; fails=$((fails + 1)); }

build() { # id, binary, log name, cargo args...
  local id="$1" bin="$2" log="$LOGDIR/$3.log"; shift 3
  rm -f "$bin"
  (cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked "$@") > "$log" 2>&1
  if [ -x "$bin" ] && ! grep -q '^error' "$log"; then pass "$id $(basename "$bin") builds"
  else fail "$id" "$(basename "$bin") does not build: $(grep -m3 '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi
}
build B1 "$TARGET/debug/examples/model_node" build_model_node -p moirai-interp --features network --example model_node
build B2 "$TARGET/debug/examples/audit_replay" build_audit_replay -p moirai-interp --features network --example audit_replay
build B3 "$TARGET/debug/gov-mint" build_gov_mint -p gov-mint

run="$LOGDIR/dt64_governance_export_l2.log"
(cd "$ROOT" && env -u MOIRAI_HISTORY_DIR -u MOIRAI_GOV_ADMIN_SEED_FILE -u HTTP_ALLOWED_ORIGINS \
   DT64_SCRATCH="$SCRATCH" DT64_REVISION="$REV" \
   DT64_GOV_MINT="$TARGET/debug/gov-mint" DT64_AUDIT_REPLAY="$TARGET/debug/examples/audit_replay" \
   MOIRAI_E2E_INTERP_NODE_BIN="$TARGET/debug/examples/model_node" \
   "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network --test dt64_governance_export_l2 \
     --no-fail-fast -- --test-threads=1 --show-output) > "$run" 2>&1
if grep -q 'error: could not compile' "$run"; then
  fail COMPILE "$(grep -m4 -E '^error' "$run" | tr '\n' ' ' | head -c 600)"
fi
if grep -qE '^test dt64_governance_export_run \.\.\. ok' "$run"; then pass "TEST dt64_governance_export_run ok"
else fail "TEST dt64_governance_export_run" "$(grep -E '^test dt64_governance_export_run \.\.\.' "$run" || echo 'not run')"; fi

harness="$(grep -cE 'DT\.(64|14) HARNESS ERROR' "$run")"
if [ "$harness" = 0 ]; then pass "no harness error"
else fail HARNESS "$harness harness errors: $(grep -m3 -E 'DT\.(64|14) HARNESS ERROR' "$run" | tr '\n' ' ' | head -c 600)"; fi
total="$(grep -cE '^DT\.64 CHECK ' "$run")"
passing="$(grep -cE '^DT\.64 CHECK RUN [A-Z0-9-]+ PASS' "$run")"
grep -E '^DT\.64 CASE .*: (PASS|FAIL)|^DT\.64 CHECK .* FAIL' "$run" | cut -c1-400 | sed 's/^/  /'
if [ "$total" = "$CHECKS" ] && [ "$passing" = "$CHECKS" ]; then pass "CHECKS $passing of $CHECKS registered checks PASS"
else fail CHECKS "$passing of $total printed checks PASS; $CHECKS registered"; fi
if pgrep -x model_node > /dev/null; then echo "note: a model_node runs on the host after the run (pids $(pgrep -x model_node | tr '\n' ' '))"; fi

if [ "$fails" = 0 ]; then echo "DT.64 ORACLE: PASS"; exit 0; fi
echo "DT.64 ORACLE: FAIL ($fails failing lines; $passing of $CHECKS checks PASS)"
exit 1
