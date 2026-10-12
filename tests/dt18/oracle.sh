#!/usr/bin/env bash
# DT.18 oracle: destination-bound model signatures on akira/detune-component (note 28 section 2,
# revision 3, with Cam's O8). Spec: cea-cdrt-knowledge/spec/items/DT.18.md.
# Exit 0 only if every registered test is ok, no harness error is printed, and DT.12b's oracle
# (its cases, then DT.12a's oracle, which runs DT.11's required regression checks) passes on the
# same tree.
#
#   tests/dt18/oracle.sh          the cases (one cargo invocation per target), then the regression
#   tests/dt18/oracle.sh cases    the cases only (the MUT arms use this on a scratch copy)
#
# DT18_ROOT    tree under test (default: the workspace holding this script)
# DT18_LOGDIR  where each cargo command's full output goes (default: $TMPDIR/dt18-oracle)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT18_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT18_LOGDIR:-${TMPDIR:-/tmp}/dt18-oracle}"
EXPECTED="$HERE/expected"
MODE="${1:-all}"
mkdir -p "$LOGDIR"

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
  local label="$1" want="$EXPECTED/$2" got d harness t log pkg=()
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
    harness="$(grep -cE 'DT\.(18|12[ab]) HARNESS ERROR' "$log")"
    if [ "$harness" != 0 ]; then
      fail "$label $t HARNESS" "$harness harness errors: $(grep -m3 -E 'DT\.(18|12[ab]) HARNESS ERROR' "$log" | tr '\n' ' ' | head -c 700)"
    fi
    # Every case verdict and every failing check, for the record.
    grep -E '^DT\.18 CASE .*: (PASS|FAIL)|^DT\.18 CHECK .* FAIL ' "$log" | cut -c1-400 | sed "s/^/  [$label $t] /"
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

check_cases() {
  # The exact-bytes vector, in the governance crate (crypto build).
  run_arm VECTOR vector.txt -p moirai-governance -- dt18_vector
  # N1 to N7c and P1 by transport lines; the refuted counter on its own target.
  run_arm NODE node.txt -p moirai-network -- dt18_destination dt18_refuted_counter
}

# DT.12b's oracle on the same tree: its cases (with DT.18's registered amendment of
# governance_plane.rs), then DT.12a's oracle, which runs DT.11's twelve required checks.
check_regression() {
  local out="$LOGDIR/dt12b_oracle.out" line
  DT12B_ROOT="$ROOT" DT12B_LOGDIR="$LOGDIR/dt12b" "$ROOT/tests/dt12b/oracle.sh" > "$out" 2>&1
  grep -E '^(PASS|FAIL|REPORT) |^  \[DT\.12a\] ' "$out" | sed 's/^/  [DT.12b] /'
  line="$(tail -1 "$out")"
  if [ "$line" = "DT.12b ORACLE: PASS" ]; then pass "REGRESSION tests/dt12b/oracle.sh (DT.12b's cases, DT.12a's oracle, DT.11's required checks)"
  else fail "REGRESSION" "tests/dt12b/oracle.sh: ${line:-no verdict}"; fi
}

check_cases
if [ "$MODE" != cases ]; then
  check_regression
fi

if [ "$fails" = 0 ]; then echo "DT.18 ORACLE: PASS"; exit 0; fi
echo "DT.18 ORACLE: FAIL ($fails failing checks; logs in $LOGDIR)"
exit 1
