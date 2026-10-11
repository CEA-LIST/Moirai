#!/usr/bin/env bash
# DT.12b oracle: the remainder of the governance gate in the v0.7 Tcsb, with R1m-f-p, on
# akira/detune-component. Spec: cea-cdrt-knowledge/spec/items/DT.12b.md.
# Exit 0 only if every registered test has its registered status (ok, or ignored where
# eab1c73 ignored it), no harness error is printed, and DT.12a's oracle passes on the tree.
#
#   tests/dt12b/oracle.sh          the cases (three cargo invocations), then the regression
#   tests/dt12b/oracle.sh cases    the cases only (the MUT arms use this on a scratch copy)
#
# DT12B_ROOT    tree under test (default: the workspace holding this script)
# DT12B_LOGDIR  where each cargo command's full output goes (default: $TMPDIR/dt12b-oracle)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT12B_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT12B_LOGDIR:-${TMPDIR:-/tmp}/dt12b-oracle}"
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
# invocation (so that one target that does not compile hides no other), then every
# registered test of the arm with its registered status, nothing else, and no harness error.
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
    harness="$(grep -cE 'DT\.12[ab] HARNESS ERROR' "$log")"
    if [ "$harness" != 0 ]; then
      fail "$label $t HARNESS" "$harness harness errors: $(grep -m3 -E 'DT\.12[ab] HARNESS ERROR' "$log" | tr '\n' ' ' | head -c 700)"
    fi
    # Every case verdict line the tests printed, for the record.
    grep -E '^DT\.12b CASE .*: (PASS|FAIL)' "$log" | sed "s/^/  [$label $t] /"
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
  # Crypto build: the new cases, the roster, the compatibility cases, the ported suites.
  run_arm CRYPTO crypto.txt -p moirai-governance -- \
    dt12b_gate dt12b_hold dt12b_roster dt12b_compat governance_plane governance_ablation
  # Lite build, its own: the compatibility cases and the ablation suite.
  run_arm LITE lite.txt -p moirai-governance --no-default-features -- \
    dt12b_compat governance_ablation
  # The node boundary: F-forged and F-signed by transport lines.
  run_arm NODE node.txt -p moirai-network -- dt12b_node_boundary
}

# DT.12a's oracle on the same tree: its eleven slice tests, then DT.11's twelve required
# regression checks (T1, S1 and S3 reported, as DT.12a's spec F3 ruled).
check_regression() {
  local out="$LOGDIR/dt12a_oracle.out" line
  DT12A_ROOT="$ROOT" DT12A_LOGDIR="$LOGDIR/dt12a" "$ROOT/tests/dt12a/oracle.sh" > "$out" 2>&1
  grep -E '^(PASS|FAIL|REPORT) ' "$out" | sed 's/^/  [DT.12a] /'
  line="$(tail -1 "$out")"
  if [ "$line" = "DT.12a ORACLE: PASS" ]; then pass "REGRESSION tests/dt12a/oracle.sh (slice 11, DT.11's 12 required checks)"
  else fail "REGRESSION" "tests/dt12a/oracle.sh: ${line:-no verdict}"; fi
}

check_cases
if [ "$MODE" != cases ]; then
  check_regression
fi

if [ "$fails" = 0 ]; then echo "DT.12b ORACLE: PASS"; exit 0; fi
echo "DT.12b ORACLE: FAIL ($fails failing checks; logs in $LOGDIR)"
exit 1
