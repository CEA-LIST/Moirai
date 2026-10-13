#!/usr/bin/env bash
# DT.14 oracle: the governed model_node as five processes on loopback, on akira/detune-component
# (note 25 v2 row DT.14; note 28 revision 3 sections 3 and 4; DT.40's decision R1m-f-p).
# Spec: cea-cdrt-knowledge/spec/items/DT.14.md (full lane).
# Exit 0 only if: model_node, gov-mint and gov-submit build; model_node installs the JSON CRDT's
# registered header hook (S1); the two DT.14 targets have every registered test with its registered
# status and no harness error; every DT.14 CHECK line is PASS and their number is the registered
# one; and, in full mode, the regression passes: DT.21's oracle in full
# (which runs DT.20's, and through it DT.13's, DT.18's, DT.12b's, DT.12a's, DT.11's, NW.11's and
# SI.01 races 3, and the unit suites of moirai-governance, moirai-protocol and moirai-network's
# library) ends `DT.21 ORACLE: PASS`, and moirai-interp's suite with the network feature (every target
# but the two DT.14 targets, then its doc tests; NW.02's n3 squeeze quarantined and reported) has 0
# failed and no E2E-SKIP.
#
#   tests/dt14/oracle.sh          builds, S1, cases, then the regression
#   tests/dt14/oracle.sh cases    builds, S1 and cases only (the MUT arms use this on a scratch copy)
#
# DT14_ROOT     tree under test (default: the workspace holding this script)
# DT14_LOGDIR   where each command's full output goes (default: $TMPDIR/dt14-oracle)
# DT14_SCRATCH  scratch directory for the node runs (default: $DT14_LOGDIR/scratch)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT14_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT14_LOGDIR:-${TMPDIR:-/tmp}/dt14-oracle}"
SCRATCH="${DT14_SCRATCH:-$LOGDIR/scratch}"
EXPECTED="$HERE/expected"
MODE="${1:-all}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
mkdir -p "$LOGDIR" "$SCRATCH"

# The registered number of DT.14 CHECK lines (spec section 4): HOOK 4, GOV 34, UNGOV 6, TRANSFER 9.
CHECKS=53

CARGO=(nice -n 10 cargo)
fails=0
pass() { printf 'PASS %s\n' "$1"; }
fail() { printf 'FAIL %s: %s\n' "$1" "$2"; fails=$((fails + 1)); }

parse_tests() {
  awk '
    /^ *Running / { src = $2; next }
    /^test .* \.\.\. (ok|FAILED|ignored)/ {
      name = $0; sub(/^test /, "", name); sub(/ \.\.\. .*/, "", name)
      st = $0; sub(/.* \.\.\. /, "", st); sub(/[, ].*/, "", st)
      print src "::" name " " st
    }' | sort
}

# ---------------------------------------------------------------- builds (B1, B2)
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

# ---------------------------------------------------------------- static (S1)
# model_node hands its node the JSON CRDT's own hook, the registered function, by name.
hook_static() {
  local text
  text="$(tr -d ' \t\n' < "$ROOT/moirai-interp/examples/model_node.rs")"
  if printf '%s' "$text" | grep -qE 'enable_transfer_header\((moirai_interp::network::)?transfer_header\)'; then
    pass "S1 model_node installs moirai_interp::network::transfer_header with enable_transfer_header"
  else fail S1 "model_node.rs does not call enable_transfer_header(transfer_header)"; fi
}

# ---------------------------------------------------------------- the cases
run_target() {
  local t="$1" log="$LOGDIR/$1.log"
  (cd "$ROOT" && DT14_SCRATCH="$SCRATCH" \
     MOIRAI_E2E_INTERP_NODE_BIN="$TARGET/debug/examples/model_node" \
     DT14_GOV_MINT="$TARGET/debug/gov-mint" DT14_GOV_SUBMIT="$TARGET/debug/gov-submit" \
     "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network \
       --test "$t" --no-fail-fast -- --test-threads=1 --show-output) > "$log" 2>&1
  parse_tests < "$log" >> "$LOGDIR/cases.list"
  if grep -q 'error: could not compile' "$log"; then
    fail "CASES $t compile" "$(grep -m4 -E '^error' "$log" | tr '\n' ' ' | head -c 600)"
  fi
}

cases() {
  local log="$LOGDIR/cases.log" got="$LOGDIR/cases.list" d total passing harness
  : > "$got"
  run_target dt14_transfer_header
  run_target dt14_governed_nodes_l3
  sort -o "$got" "$got"
  cat "$LOGDIR/dt14_transfer_header.log" "$LOGDIR/dt14_governed_nodes_l3.log" > "$log"
  harness="$(grep -c 'DT\.14 HARNESS ERROR' "$log")"
  if [ "$harness" != 0 ]; then
    fail "CASES HARNESS" "$harness harness errors: $(grep -m3 'DT\.14 HARNESS ERROR' "$log" | tr '\n' ' ' | head -c 600)"
  fi
  d="$(diff <(sort "$EXPECTED/cases.txt") "$got")"
  if [ -z "$d" ]; then pass "CASES ($(wc -l < "$got") registered tests, each with its registered status)"
  else
    fail "CASES" "differs from the registered list (< registered, > observed):"
    printf '%s\n' "$d" | head -20 | sed 's/^/    /'
  fi
  grep -E '^DT\.14 CASE .*: (PASS|FAIL)|^DT\.14 CHECK .* FAIL |^DT\.14 REPORT ' "$log" | cut -c1-500 | sed 's/^/  /'
  total="$(grep -cE '^DT\.14 CHECK ' "$log")"
  passing="$(grep -cE '^DT\.14 CHECK .* PASS ' "$log")"
  if [ "$total" = "$CHECKS" ] && [ "$passing" = "$CHECKS" ]; then
    pass "CHECKS $passing of $CHECKS registered checks PASS"
  else fail "CHECKS" "$passing of $total printed checks PASS; $CHECKS registered"; fi
}

# ---------------------------------------------------------------- regression
regression() {
  local out="$LOGDIR/dt21_oracle.out" line log p f
  DT21_ROOT="$ROOT" DT21_LOGDIR="$LOGDIR/dt21" DT21_SCRATCH="$SCRATCH/dt21" "$ROOT/tests/dt21/oracle.sh" > "$out" 2>&1
  grep -E '^(PASS|FAIL) ' "$out" | sed 's/^/  [DT.21] /'
  line="$(tail -1 "$out")"
  if [ "$line" = "DT.21 ORACLE: PASS" ]; then pass "REGRESSION tests/dt21/oracle.sh (DT.21; DT.20, DT.13, DT.18, DT.12b, DT.12a, DT.11, NW.11, SI.01 races 3; unit suites)"
  else fail "REGRESSION DT.21" "tests/dt21/oracle.sh: ${line:-no verdict}"; fi
  # Every target of moirai-interp but DT.14's own (so that an oracle target that does not compile
  # at the oracle commit cannot hide the regression), then its doc tests.
  local targets=() name
  for f in "$ROOT"/moirai-interp/tests/*.rs; do
    name="$(basename "$f" .rs)"
    case "$name" in dt14_*) ;; *) targets+=(--test "$name") ;; esac
  done
  # QUARANTINED is skipped here and run alone below, reported and not judged (spec section 5):
  # NW.02's squeeze, whose set-up depends on the kernel's ephemeral port picks, passed at the base
  # and failed its set-up in the red-proof run with no code change.
  log="$LOGDIR/interp_network.log"
  (cd "$ROOT" && export MOIRAI_E2E_INTERP_NODE_BIN="$TARGET/debug/examples/model_node"
   "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network --no-fail-fast --lib "${targets[@]}" \
     -- --skip "$QUARANTINED"
   "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network --doc) > "$log" 2>&1
  p="$(grep -E '^test result' "$log" | awk '{s += $4} END {print s + 0}')"
  f="$(grep -E '^test result' "$log" | awk '{s += $6} END {print s + 0}')"
  if grep -q '^test result' "$log" && [ "$f" = 0 ] && ! grep -q 'error: could not compile' "$log" \
     && ! grep -q 'E2E-SKIP' "$log"; then
    pass "REGRESSION moirai-interp --features network ($p passed, 0 failed, no E2E-SKIP; $QUARANTINED quarantined)"
  else fail "REGRESSION moirai-interp" "$p passed, $f failed; $(grep -m3 -E '^error|FAILED|E2E-SKIP' "$log" | tr '\n' ' ' | head -c 400)"; fi
  log="$LOGDIR/quarantined.log"
  (cd "$ROOT" && MOIRAI_E2E_INTERP_NODE_BIN="$TARGET/debug/examples/model_node" \
     "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network --test nw02_loopback_ports \
       -- --exact "$QUARANTINED") > "$log" 2>&1
  printf 'REPORT quarantined %s: %s\n' "$QUARANTINED" \
    "$(grep -E '^test result|set-up' "$log" | head -2 | tr '\n' ' ' | head -c 400)"
}

QUARANTINED=nw02_n3_clusters_come_up_on_their_own_ports_while_a_neighbour_holds_the_rest

build
hook_static
cases
if [ "$MODE" != cases ]; then
  regression
fi

if [ "$fails" = 0 ]; then echo "DT.14 ORACLE: PASS"; exit 0; fi
echo "DT.14 ORACLE: FAIL ($fails failing checks; logs in $LOGDIR)"
exit 1
