#!/usr/bin/env bash
# DT.03 oracle: the delivered per-model frontier on GET /api/model/{id}/version, on
# akira/detune-component (note 25 v2 row DT.03; note 27 revision 3 section 4; note 26 finding 12).
# Spec: cea-cdrt-knowledge/spec/items/DT.03.md (quick lane).
# Exit 0 only if: model_node, gov-mint and gov-submit build; the DT.03 target has its one registered
# test, passing, and no harness error; every DT.03 CHECK line is PASS and their number is the
# registered one; and, in full mode, the regression passes: tests/dt14/oracle.sh in full (DT.14's
# cases, DT.21's oracle in full with the suites it runs, moirai-interp's network suite with NW.02's
# n3 squeeze quarantined and reported) ends `DT.14 ORACLE: PASS`, and moirai-crdt's suite has 0 failed.
#
#   tests/dt03/oracle.sh          builds, cases, then the regression
#   tests/dt03/oracle.sh cases    builds and cases only (the control arms use this on a scratch copy)
#
# DT03_ROOT     tree under test (default: the workspace holding this script)
# DT03_LOGDIR   where each command's full output goes (default: $TMPDIR/dt03-oracle)
# DT03_SCRATCH  scratch directory for the node runs (default: $DT03_LOGDIR/scratch)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT03_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT03_LOGDIR:-${TMPDIR:-/tmp}/dt03-oracle}"
SCRATCH="${DT03_SCRATCH:-$LOGDIR/scratch}"
MODE="${1:-all}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
mkdir -p "$LOGDIR" "$SCRATCH"

# The registered checks (spec section 3): UP, F1, Q0 x2, Q1-DELIVERED, Q1 x2, H-HELD, H x2, H-DIFF,
# R-DELIVERED, R x2.
CHECKS=14
EXPECTED_TESTS="dt03_delivered_frontier ok"

CARGO=(nice -n 10 cargo)
fails=0
pass() { printf 'PASS %s\n' "$1"; }
fail() { printf 'FAIL %s: %s\n' "$1" "$2"; fails=$((fails + 1)); }

build() {
  local log="$LOGDIR/build_model_node.log"
  (cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked -p moirai-interp --features network --example model_node) > "$log" 2>&1
  if [ -x "$TARGET/debug/examples/model_node" ] && ! grep -q '^error' "$log"; then pass "B1 model_node builds"
  else fail B1 "model_node does not build: $(grep -m3 '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi
  log="$LOGDIR/build_tools.log"
  (cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked --bin gov-mint --bin gov-submit) > "$log" 2>&1
  if [ -x "$TARGET/debug/gov-mint" ] && [ -x "$TARGET/debug/gov-submit" ] && ! grep -q '^error' "$log"; then
    pass "B2 gov-mint and gov-submit build"
  else fail B2 "gov-mint and gov-submit: $(grep -m3 '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi
}

cases() {
  local log="$LOGDIR/dt03_frontier_l3.log" got total passing harness
  (cd "$ROOT" && DT14_SCRATCH="$SCRATCH" \
     MOIRAI_E2E_INTERP_NODE_BIN="$TARGET/debug/examples/model_node" \
     DT14_GOV_MINT="$TARGET/debug/gov-mint" DT14_GOV_SUBMIT="$TARGET/debug/gov-submit" \
     "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network \
       --test dt03_frontier_l3 --no-fail-fast -- --test-threads=1 --show-output) > "$log" 2>&1
  if grep -q 'error: could not compile' "$log"; then
    fail "CASES compile" "$(grep -m4 -E '^error' "$log" | tr '\n' ' ' | head -c 600)"
  fi
  harness="$(grep -c 'HARNESS ERROR' "$log")"
  if [ "$harness" != 0 ]; then
    fail "CASES HARNESS" "$harness harness errors: $(grep -m3 'HARNESS ERROR' "$log" | tr '\n' ' ' | head -c 600)"
  fi
  got="$(grep -E '^test .* \.\.\. (ok|FAILED|ignored)' "$log" | sed -E 's/^test (.*) \.\.\. ([a-zA-Z]+).*/\1 \2/' | sort | tr '\n' ';')"
  if [ "$got" = "$EXPECTED_TESTS;" ]; then pass "CASES (the registered test, passing)"
  else fail "CASES" "registered '$EXPECTED_TESTS', observed '${got:-nothing}'"; fi
  grep -E '^DT\.03 (CASE|CHECK|REPORT) ' "$log" | cut -c1-600 | sed 's/^/  /'
  total="$(grep -cE '^DT\.03 CHECK ' "$log")"
  passing="$(grep -cE '^DT\.03 CHECK .* PASS ' "$log")"
  if [ "$total" = "$CHECKS" ] && [ "$passing" = "$CHECKS" ]; then
    pass "CHECKS $passing of $CHECKS registered checks PASS"
  else fail "CHECKS" "$passing of $total printed checks PASS; $CHECKS registered"; fi
}

regression() {
  local out="$LOGDIR/dt14_oracle.out" line log p f
  DT14_ROOT="$ROOT" DT14_LOGDIR="$LOGDIR/dt14" DT14_SCRATCH="$SCRATCH/dt14" "$ROOT/tests/dt14/oracle.sh" > "$out" 2>&1
  grep -E '^(PASS|FAIL|REPORT) |^  \[DT\.21\] ' "$out" | sed 's/^/  [DT.14] /'
  line="$(tail -1 "$out")"
  if [ "$line" = "DT.14 ORACLE: PASS" ]; then pass "REGRESSION tests/dt14/oracle.sh (DT.14 cases; DT.21 in full; moirai-interp network suite)"
  else fail "REGRESSION DT.14" "tests/dt14/oracle.sh: ${line:-no verdict}"; fi
  log="$LOGDIR/crdt.log"
  (cd "$ROOT" && "${CARGO[@]}" test -j 2 --locked -p moirai-crdt --no-fail-fast) > "$log" 2>&1
  p="$(grep -E '^test result' "$log" | awk '{s += $4} END {print s + 0}')"
  f="$(grep -E '^test result' "$log" | awk '{s += $6} END {print s + 0}')"
  if grep -q '^test result' "$log" && [ "$f" = 0 ] && ! grep -q 'error: could not compile' "$log"; then
    pass "REGRESSION moirai-crdt ($p passed, 0 failed)"
  else fail "REGRESSION moirai-crdt" "$p passed, $f failed; $(grep -m3 -E '^error|FAILED' "$log" | tr '\n' ' ' | head -c 400)"; fi
}

build
cases
if [ "$MODE" != cases ]; then
  regression
fi

if [ "$fails" = 0 ]; then echo "DT.03 ORACLE: PASS"; exit 0; fi
echo "DT.03 ORACLE: FAIL ($fails failing checks; logs in $LOGDIR)"
exit 1
