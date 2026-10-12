#!/usr/bin/env bash
# DT.21 oracle: governance submission on akira/detune-component (note 28 revision 3, section 4;
# Cam's O1, the complete tagged effect). Spec: cea-cdrt-knowledge/spec/items/DT.21.md (quick lane).
# Exit 0 only if: model_node, gov-mint and gov-submit build; gov-mint's package carries no
# networking crate; every registered test has its registered status with no harness error; every
# DT.21 CHECK line is PASS and their number is the registered one; and the regression passes:
# DT.20's oracle (which runs DT.13's, DT.18's, DT.12b's, DT.12a's, DT.11's and NW.11's) and the
# unit suites of moirai-governance, moirai-protocol and moirai-network's library with 0 failed.
#
#   tests/dt21/oracle.sh          builds, static, cases, outage runs, then the regression
#   tests/dt21/oracle.sh cases    builds, static and cases, without the outage runs and the
#                                 regression (the MUT arms use this on a scratch copy)
#
# DT21_ROOT     tree under test (default: the workspace holding this script)
# DT21_LOGDIR   where each command's full output goes (default: $TMPDIR/dt21-oracle)
# DT21_SCRATCH  scratch directory for the model_node runs (default: $DT21_LOGDIR/scratch)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT21_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT21_LOGDIR:-${TMPDIR:-/tmp}/dt21-oracle}"
SCRATCH="${DT21_SCRATCH:-$LOGDIR/scratch}"
EXPECTED="$HERE/expected"
MODE="${1:-all}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
mkdir -p "$LOGDIR" "$SCRATCH"

# The registered number of DT.21 CHECK lines per mode (spec section 4).
CHECKS_CASES=106
CHECKS_OUTAGE=31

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
    pass "B2 gov-mint and gov-submit build as binary targets"
  else fail B2 "gov-mint and gov-submit: $(grep -m3 '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi
}

# ---------------------------------------------------------------- static (G6)
# gov-mint's package carries no networking crate in its normal dependency closure (note 28
# section 4.2: no network code, no listening socket, no daemon).
offline_static() {
  local meta="$LOGDIR/metadata.json" pkg tree="$LOGDIR/gov_mint_tree.txt" bad
  (cd "$ROOT" && cargo metadata --format-version 1 --no-deps --locked) > "$meta" 2> "$LOGDIR/metadata.err"
  pkg="$(python3 -I -c '
import json, sys
m = json.load(open(sys.argv[1]))
for p in m["packages"]:
    for t in p["targets"]:
        if t["name"] == "gov-mint" and "bin" in t["kind"]:
            print(p["name"]); sys.exit(0)
' "$meta")"
  if [ -z "$pkg" ]; then fail G6 "no package has a binary target named gov-mint"; return; fi
  (cd "$ROOT" && cargo tree --locked -p "$pkg" -e normal --prefix none) > "$tree" 2>&1
  bad="$(grep -E '^(reqwest|tiny_http|hyper|tokio|ureq|curl|moirai-network|mio|socket2) ' "$tree" | sort -u | tr '\n' ' ')"
  if [ -s "$tree" ] && [ -z "$bad" ]; then pass "G6 gov-mint's package ($pkg) carries no networking crate"
  else fail G6 "gov-mint's package $pkg depends on: ${bad:-(no tree)}"; fi
}

# ---------------------------------------------------------------- one test target
run_target() {
  local label="$1" t="$2" log="$LOGDIR/$1-$2.log"
  (cd "$ROOT" && DT21_SCRATCH="$SCRATCH" \
     MOIRAI_E2E_INTERP_NODE_BIN="$TARGET/debug/examples/model_node" \
     DT21_GOV_MINT="$TARGET/debug/gov-mint" DT21_GOV_SUBMIT="$TARGET/debug/gov-submit" \
     "${CARGO[@]}" test -j 2 --locked -p moirai-network --test "$t" --no-fail-fast \
       -- --test-threads=1 --show-output) > "$log" 2>&1
  parse_tests < "$log" >> "$LOGDIR/$label.list"
  if grep -q 'error: could not compile' "$log"; then
    fail "$label $t" "does not compile: $(grep -m4 -E '^error' "$log" | tr '\n' ' ' | head -c 600)"
  fi
  local harness
  harness="$(grep -c 'DT\.21 HARNESS ERROR' "$log")"
  if [ "$harness" != 0 ]; then
    fail "$label $t HARNESS" "$harness harness errors: $(grep -m3 'DT\.21 HARNESS ERROR' "$log" | tr '\n' ' ' | head -c 600)"
  fi
  printf '  [%s %s] checks passing: %s/%s\n' "$label" "$t" \
    "$(grep -cE '^DT\.21 CHECK .* PASS ' "$log")" "$(grep -cE '^DT\.21 CHECK ' "$log")"
  grep -E '^DT\.21 CASE .*: (PASS|FAIL)|^DT\.21 CHECK .* FAIL ' "$log" | cut -c1-400 | sed "s/^/  [$label $t] /"
}

run_arm() {
  local label="$1" want="$EXPECTED/$2" registered="$3" got="$LOGDIR/$1.list" d total passing
  shift 3
  : > "$got"
  for t in "$@"; do run_target "$label" "$t"; done
  sort -o "$got" "$got"
  d="$(diff <(sort "$want") "$got")"
  if [ -z "$d" ]; then pass "$label ($(wc -l < "$got") registered tests, each with its registered status)"
  else
    fail "$label" "differs from the registered list (< registered, > observed):"
    printf '%s\n' "$d" | head -40 | sed 's/^/    /'
  fi
  total="$(cat "$LOGDIR/$label"-*.log | grep -cE '^DT\.21 CHECK ')"
  passing="$(cat "$LOGDIR/$label"-*.log | grep -cE '^DT\.21 CHECK .* PASS ')"
  if [ "$total" = "$registered" ] && [ "$passing" = "$registered" ]; then
    pass "$label CHECKS $passing of $registered registered checks PASS"
  else fail "$label CHECKS" "$passing of $total printed checks PASS; $registered registered"; fi
}

# ---------------------------------------------------------------- regression
check_regression() {
  local out="$LOGDIR/dt20_oracle.out" line log
  DT20_ROOT="$ROOT" DT20_LOGDIR="$LOGDIR/dt20" DT20_SCRATCH="$SCRATCH/dt20" "$ROOT/tests/dt20/oracle.sh" > "$out" 2>&1
  grep -E '^(PASS|FAIL) |^CHECKS ' "$out" | sed 's/^/  [DT.20] /'
  line="$(tail -1 "$out")"
  if [ "$line" = "DT.20 ORACLE: PASS" ]; then pass "REGRESSION tests/dt20/oracle.sh (DT.20, DT.13, DT.18, DT.12b, DT.12a, DT.11, NW.11, SI.01 races 3)"
  else fail "REGRESSION DT.20" "tests/dt20/oracle.sh: ${line:-no verdict}"; fi
  log="$LOGDIR/unit_gov_proto.log"
  (cd "$ROOT" && "${CARGO[@]}" test -j 2 --locked -p moirai-governance -p moirai-protocol --no-fail-fast) > "$log" 2>&1
  unit_summary "UNIT moirai-governance and moirai-protocol" "$log"
  log="$LOGDIR/unit_network_lib.log"
  (cd "$ROOT" && "${CARGO[@]}" test -j 2 --locked -p moirai-network --lib --no-fail-fast) > "$log" 2>&1
  unit_summary "UNIT moirai-network --lib" "$log"
}

unit_summary() {
  local label="$1" log="$2" p f
  p="$(grep -E '^test result' "$log" | awk '{s += $4} END {print s + 0}')"
  f="$(grep -E '^test result' "$log" | awk '{s += $6} END {print s + 0}')"
  if grep -q '^test result' "$log" && [ "$f" = 0 ] && ! grep -q 'error: could not compile' "$log"; then
    pass "$label ($p passed, 0 failed)"
  else fail "$label" "$p passed, $f failed; $(grep -m3 -E '^error|FAILED' "$log" | tr '\n' ' ' | head -c 400)"; fi
}

build
offline_static
run_arm CASES cases.txt "$CHECKS_CASES" dt21_premises dt21_door dt21_policy dt21_mint dt21_submit
if [ "$MODE" != cases ]; then
  run_arm OUTAGE outage.txt "$CHECKS_OUTAGE" dt21_outage
  check_regression
fi

if [ "$fails" = 0 ]; then echo "DT.21 ORACLE: PASS"; exit 0; fi
echo "DT.21 ORACLE: FAIL ($fails failing checks; logs in $LOGDIR)"
exit 1
