#!/usr/bin/env bash
# DT.36 oracle: the audit replayer of DT.34's history (note 28 revision 3, section 5.7, steps 1 to 13;
# note 25 section 1.4, the history gate). Spec: cea-cdrt-knowledge/spec/items/DT.36.md, quick lane.
#
# Exit 0 only if model_node (B1) and audit_replay (B2) build, the L2 run passes with its 7 run checks,
# both case families pass (17 VEC, 19 TOOL), no harness error is printed, and the registered 43 checks
# are all printed and all PASS. Last line: `DT.36 ORACLE: PASS` or `DT.36 ORACLE: FAIL (...)`.
#
#   tests/dt36/oracle.sh           B1, B2, the run, VEC and TOOL (43 checks)
#   tests/dt36/oracle.sh vectors   B2 and VEC only (17 checks): no model_node process, no network;
#                                  runs inside the Codex sandbox when python3 has `cryptography`
#
# No gov-mint, no Docker, no network namespace: the run starts model_node processes on 127.0.0.1 and
# port 0 over TCP, with seeds drawn from /dev/urandom into DT36_SCRATCH and never printed, and kills
# them by PID when it ends.
#
# DT36_ROOT     tree under test (default: the workspace holding this script)
# DT36_LOGDIR   where each command's full output goes (default: $TMPDIR/dt36-oracle)
# DT36_SCRATCH  scratch for the run, its seed files, the bundle and the cases (default: $DT36_LOGDIR/scratch)
set -uo pipefail
export LC_ALL=C

MODE="${1:-full}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT36_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT36_LOGDIR:-${TMPDIR:-/tmp}/dt36-oracle}"
SCRATCH="${DT36_SCRATCH:-$LOGDIR/scratch}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
TOOL="$TARGET/debug/examples/audit_replay"
BUNDLE="$SCRATCH/bundle"
mkdir -p "$LOGDIR" "$SCRATCH"
rm -rf "$BUNDLE" "$SCRATCH/vec" "$SCRATCH/tool"
REV="$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"

case "$MODE" in
  full) CHECKS=43 ;;
  vectors) CHECKS=17 ;;
  *) echo "usage: oracle.sh [vectors]"; exit 2 ;;
esac
CARGO=(nice -n 10 cargo)
fails=0
pass() { printf 'PASS %s\n' "$1"; }
fail() { printf 'FAIL %s: %s\n' "$1" "$2"; fails=$((fails + 1)); }

logs=()
if [ "$MODE" = full ]; then
  log="$LOGDIR/build_model_node.log"
  (cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked -p moirai-interp --features network --example model_node) > "$log" 2>&1
  if [ -x "$TARGET/debug/examples/model_node" ] && ! grep -q '^error' "$log"; then pass "B1 model_node builds"
  else fail B1 "model_node does not build: $(grep -m3 '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi
fi

log="$LOGDIR/build_audit_replay.log"
rm -f "$TOOL"
(cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked -p moirai-interp --features network --example audit_replay) > "$log" 2>&1
if [ -x "$TOOL" ] && ! grep -q '^error' "$log"; then pass "B2 audit_replay builds"
else fail B2 "audit_replay does not build: $(grep -m3 '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi

if [ "$MODE" = full ]; then
  run="$LOGDIR/dt36_audit_replay_l2.log"
  (cd "$ROOT" && env -u MOIRAI_HISTORY_DIR DT36_SCRATCH="$SCRATCH" DT36_BUNDLE="$BUNDLE" \
     MOIRAI_E2E_INTERP_NODE_BIN="$TARGET/debug/examples/model_node" \
     "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network --test dt36_audit_replay_l2 \
       --no-fail-fast -- --test-threads=1 --show-output) > "$run" 2>&1
  logs+=("$run")
  if grep -q 'error: could not compile' "$run"; then
    fail COMPILE "$(grep -m4 -E '^error' "$run" | tr '\n' ' ' | head -c 600)"
  fi
  if grep -qE '^test dt36_audit_replay_run \.\.\. ok' "$run"; then pass "TEST dt36_audit_replay_run ok"
  else fail "TEST dt36_audit_replay_run" "$(grep -E '^test dt36_audit_replay_run \.\.\.' "$run" || echo 'not run')"; fi
fi

vec="$LOGDIR/cases_vectors.log"
python3 -I "$HERE/cases.py" vectors --tool "$TOOL" --out "$SCRATCH/vec" --revision "$REV" > "$vec" 2>&1
echo "exit $?" >> "$vec"
logs+=("$vec")
if grep -q '^DT\.36 CASE VEC: PASS' "$vec"; then pass "VEC"; else fail VEC "$(grep -E '^DT\.36 CASE VEC' "$vec" || tail -2 "$vec" | tr '\n' ' ')"; fi

if [ "$MODE" = full ]; then
  tool="$LOGDIR/cases_run.log"
  if [ -f "$BUNDLE/run.json" ]; then
    python3 -I "$HERE/cases.py" run --tool "$TOOL" --out "$SCRATCH/tool" --revision "$REV" --bundle "$BUNDLE" > "$tool" 2>&1
    echo "exit $?" >> "$tool"
  else
    echo "DT.36 HARNESS ERROR no bundle from the run" > "$tool"
  fi
  logs+=("$tool")
  if grep -q '^DT\.36 CASE TOOL: PASS' "$tool"; then pass "TOOL"; else fail TOOL "$(grep -E '^DT\.36 CASE TOOL' "$tool" || tail -2 "$tool" | tr '\n' ' ')"; fi
fi

harness="$(cat "${logs[@]}" | grep -cE 'DT\.(36|14) HARNESS ERROR')"
if [ "$harness" = 0 ]; then pass "no harness error"
else fail HARNESS "$harness harness errors: $(cat "${logs[@]}" | grep -m3 -E 'DT\.(36|14) HARNESS ERROR' | tr '\n' ' ' | head -c 600)"; fi
total="$(cat "${logs[@]}" | grep -cE '^DT\.36 CHECK ')"
passing="$(cat "${logs[@]}" | grep -cE '^DT\.36 CHECK [A-Z]+ [A-Za-z0-9-]+ PASS')"
cat "${logs[@]}" | grep -E '^DT\.36 CASE .*: (PASS|FAIL)|^DT\.36 CHECK .* FAIL' | cut -c1-400 | sed 's/^/  /'
if [ "$total" = "$CHECKS" ] && [ "$passing" = "$CHECKS" ]; then pass "CHECKS $passing of $CHECKS registered checks PASS"
else fail CHECKS "$passing of $total printed checks PASS; $CHECKS registered"; fi
if pgrep -x model_node > /dev/null; then echo "note: a model_node runs on the host after the run (pids $(pgrep -x model_node | tr '\n' ' '))"; fi

if [ "$fails" = 0 ]; then echo "DT.36 ORACLE: PASS"; exit 0; fi
echo "DT.36 ORACLE: FAIL ($fails failing lines; $passing of $CHECKS checks PASS)"
exit 1
