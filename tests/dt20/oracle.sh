#!/usr/bin/env bash
# DT.20 oracle: bootstrap snapshot trust on akira/detune-component (note 28 section 3, revision 3,
# S1 to S20; note 30 section 7 for S20). Spec: cea-cdrt-knowledge/spec/items/DT.20.md.
# Exit 0 only if every registered test has its registered status with no harness error, and the
# regression passes: DT.13's oracle (which runs DT.18's, DT.12b's, DT.12a's, DT.11's and NW.11's)
# and the amended SI.01 transfer (si01_store_identity_races_3).
#
#   tests/dt20/oracle.sh          vector, cases, then the regression
#   tests/dt20/oracle.sh cases    vector and cases only (the MUT arms use this on a scratch copy)
#
# DT20_ROOT     tree under test (default: the workspace holding this script)
# DT20_LOGDIR   where each command's full output goes (default: $TMPDIR/dt20-oracle)
# DT20_SCRATCH  scratch directory for the regression's model_node runs (default: $DT20_LOGDIR/scratch)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT20_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT20_LOGDIR:-${TMPDIR:-/tmp}/dt20-oracle}"
SCRATCH="${DT20_SCRATCH:-$LOGDIR/scratch}"
EXPECTED="$HERE/expected"
MODE="${1:-all}"
mkdir -p "$LOGDIR" "$SCRATCH"

CARGO=(nice -n 10 cargo)
fails=0
pass() { printf 'PASS %s\n' "$1"; }
fail() { printf 'FAIL %s: %s\n' "$1" "$2"; fails=$((fails + 1)); }

# cargo test output -> one line per test: "<source>::<test> <ok|FAILED|ignored>"
parse_tests() {
  awk '
    /^ *Running / { src = $2; next }
    /^test .* \.\.\. (ok|FAILED|ignored)/ {
      name = $0; sub(/^test /, "", name); sub(/ \.\.\. .*/, "", name)
      st = $0; sub(/.* \.\.\. /, "", st); sub(/[, ].*/, "", st)
      print src "::" name " " st
    }' | sort
}

# run_arm <label> <expected> <package args> -- <target>...: each target in its own cargo
# invocation (so that one target that does not compile hides no other), then every registered
# test of the arm with its registered status, nothing else, and no harness error.
run_arm() {
  local label="$1" want="$EXPECTED/$2" got d harness t log pkg=() checks
  shift 2
  while [ "$1" != -- ]; do pkg+=("$1"); shift; done
  shift
  got="$LOGDIR/${label}.list"
  : > "$got"
  for t in "$@"; do
    log="$LOGDIR/${label}-${t}.log"
    (cd "$ROOT" && "${CARGO[@]}" test -j 2 --locked "${pkg[@]}" --test "$t" --no-fail-fast -- --test-threads=1 --show-output) > "$log" 2>&1
    parse_tests < "$log" >> "$got"
    if grep -q 'error: could not compile' "$log"; then
      fail "$label $t" "does not compile: $(grep -m4 -E '^error' "$log" | tr '\n' ' ' | head -c 700)"
    fi
    harness="$(grep -cE 'DT\.(20|13|18|12[ab]) HARNESS ERROR' "$log")"
    if [ "$harness" != 0 ]; then
      fail "$label $t HARNESS" "$harness harness errors: $(grep -m3 -E 'DT\.(20|13|18|12[ab]) HARNESS ERROR' "$log" | tr '\n' ' ' | head -c 700)"
    fi
    checks="$(grep -cE '^DT\.20 CHECK .* PASS ' "$log")/$(grep -cE '^DT\.20 CHECK ' "$log")"
    printf '  [%s %s] checks passing: %s\n' "$label" "$t" "$checks"
    # Every case verdict and every failing check, for the record.
    grep -E '^DT\.20 CASE .*: (PASS|FAIL)|^DT\.20 CHECK .* FAIL ' "$log" | cut -c1-400 | sed "s/^/  [$label $t] /"
  done
  sort -o "$got" "$got"
  d="$(diff <(sort "$want") "$got")"
  if [ -z "$d" ]; then
    pass "$label ($(wc -l < "$got") registered tests, each with its registered status)"
  else
    fail "$label" "differs from the registered list (< registered, > observed):"
    printf '%s\n' "$d" | head -80 | sed 's/^/    /'
  fi
}

# ---------------------------------------------------------------- cases (L2, in process)
check_cases() {
  run_arm VECTOR vector.txt -p moirai-network -- dt20_vector
  run_arm NODE node.txt -p moirai-network -- dt20_nonce dt20_bytes dt20_content dt20_ungoverned
  local total passing
  total="$(cat "$LOGDIR"/VECTOR-*.log "$LOGDIR"/NODE-*.log 2>/dev/null | grep -cE '^DT\.20 CHECK ')"
  passing="$(cat "$LOGDIR"/VECTOR-*.log "$LOGDIR"/NODE-*.log 2>/dev/null | grep -cE '^DT\.20 CHECK .* PASS ')"
  printf 'CHECKS %s of %s registered in-process checks printed PASS\n' "$passing" "$total"
}

# ---------------------------------------------------------------- regression
# DT.13's oracle on the same tree (its cases, the lite build, one model_node, then DT.18's
# oracle, which runs DT.12b's, DT.12a's and DT.11's, and NW.11's), and the amended SI.01
# transfer, which no other oracle runs.
check_regression() {
  local out="$LOGDIR/dt13_oracle.out" line slog="$LOGDIR/si01_races_3.log"
  DT13_ROOT="$ROOT" DT13_LOGDIR="$LOGDIR/dt13" DT13_SCRATCH="$SCRATCH/dt13" "$ROOT/tests/dt13/oracle.sh" > "$out" 2>&1
  grep -E '^(PASS|FAIL) |^  \[DT\.18\] ' "$out" | sed 's/^/  [DT.13] /'
  line="$(tail -1 "$out")"
  if [ "$line" = "DT.13 ORACLE: PASS" ]; then pass "REGRESSION tests/dt13/oracle.sh (DT.13's cases, DT.18's, DT.12b's, DT.12a's, DT.11's required checks, NW.11)"
  else fail "REGRESSION DT.13" "tests/dt13/oracle.sh: ${line:-no verdict}"; fi
  (cd "$ROOT" && "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network \
     --test si01_store_identity_races_3 --no-fail-fast -- --test-threads=1) > "$slog" 2>&1
  if grep -qE '^test result: ok\. [1-9][0-9]* passed; 0 failed' "$slog"; then
    pass "REGRESSION si01_store_identity_races_3 ($(grep -m1 -oE '[0-9]+ passed' "$slog"))"
  else fail "REGRESSION SI.01" "$(grep -E '^test |^error|panicked' "$slog" | tr '\n' ' ' | head -c 600)"; fi
}

check_cases
if [ "$MODE" != cases ]; then
  check_regression
fi

if [ "$fails" = 0 ]; then echo "DT.20 ORACLE: PASS"; exit 0; fi
echo "DT.20 ORACLE: FAIL ($fails failing checks; logs in $LOGDIR)"
exit 1
