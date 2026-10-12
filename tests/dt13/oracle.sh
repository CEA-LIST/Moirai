#!/usr/bin/env bash
# DT.13 oracle: the governed multi-log node on akira/detune-component (note 25 row DT.13 as
# amended by v2, note 28 section 4.1 revision 3, note 33). Spec:
# cea-cdrt-knowledge/spec/items/DT.13.md.
# Exit 0 only if every registered test has its registered status with no harness error, the
# static and lite-build checks hold, an ungoverned model_node registers as before, and the
# regression passes: DT.18's oracle (which runs DT.12b's, DT.12a's and DT.11's) and NW.11's.
#
#   tests/dt13/oracle.sh          static, cases, lite build, model_node, then the regression
#   tests/dt13/oracle.sh cases    static and cases only (the MUT arms use this on a scratch copy)
#
# DT13_ROOT     tree under test (default: the workspace holding this script)
# DT13_LOGDIR   where each command's full output goes (default: $TMPDIR/dt13-oracle)
# DT13_SCRATCH  scratch directory for the model_node runs (default: $DT13_LOGDIR/scratch)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT13_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT13_LOGDIR:-${TMPDIR:-/tmp}/dt13-oracle}"
SCRATCH="${DT13_SCRATCH:-$LOGDIR/scratch}"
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
    harness="$(grep -cE 'DT\.(13|18|12[ab]) HARNESS ERROR' "$log")"
    if [ "$harness" != 0 ]; then
      fail "$label $t HARNESS" "$harness harness errors: $(grep -m3 -E 'DT\.(13|18|12[ab]) HARNESS ERROR' "$log" | tr '\n' ' ' | head -c 700)"
    fi
    if grep -q 'E2E-SKIP' "$log"; then
      fail "$label $t SKIP" "$(grep -m2 'E2E-SKIP' "$log" | tr '\n' ' ')"
    fi
    # Every case verdict and every failing check, for the record.
    grep -E '^DT\.13 CASE .*: (PASS|FAIL)|^DT\.13 CHECK .* FAIL ' "$log" | cut -c1-400 | sed "s/^/  [$label $t] /"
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

# ---------------------------------------------------------------- static (L0)
# X2: DiscoveryConfig.membership exists exactly in the crypto build, as at eab1c73
# (discovery.rs:75-83): the nearest line above the field that is not a doc comment or blank
# is `#[cfg(feature = "crypto")]`. X3: model_node's DiscoveryConfig literal takes the field
# from the node it runs (`node.membership_identity()`). X4: the default build of
# moirai-network is the crypto build (it pulls ed25519-dalek through moirai-governance).
check_static() {
  local f="$ROOT/moirai-network/src/discovery.rs" above
  above="$(awk '
    /^[[:space:]]*pub membership[[:space:]]*:/ { print prev; found = 1; exit }
    /^[[:space:]]*(\/\/\/.*)?$/ { next }
    { prev = $0 }
    END { if (!found) print "<no field>" }' "$f" | sed 's/^[[:space:]]*//')"
  if [ "$above" = '#[cfg(feature = "crypto")]' ]; then pass "X2 DiscoveryConfig.membership is gated on the crypto feature"
  else fail X2 "the line above \`pub membership\` in discovery.rs is \`$above\`"; fi
  if tr '\n' ' ' < "$ROOT/moirai-interp/examples/model_node.rs" \
     | grep -qE 'DiscoveryConfig[[:space:]]*\{[^}]*membership[[:space:]]*:[[:space:]]*node[[:space:]]*\.[[:space:]]*membership_identity[[:space:]]*\([[:space:]]*\)'; then
    pass "X3 model_node sets DiscoveryConfig.membership from node.membership_identity()"
  else fail X3 "model_node's DiscoveryConfig literal does not set membership: node.membership_identity()"; fi
}

check_tree() {
  local out
  if out="$(cd "$ROOT" && cargo tree --locked -p moirai-network -e normal --prefix none 2>&1)" \
     && printf '%s\n' "$out" | grep -q '^ed25519-dalek '; then pass "X4 the default moirai-network build is the crypto build"
  else fail X4 "the default moirai-network build does not pull ed25519-dalek: $(printf '%s' "$out" | tail -2 | tr '\n' ' ')"; fi
}

# ---------------------------------------------------------------- cases (L2, in process)
check_cases() {
  run_arm NODE node.txt -p moirai-network -- dt13_node dt13_transfer dt13_bootstrap dt13_discovery
}

# ---------------------------------------------------------------- the lite build (L0)
# X1: moirai-network builds without crypto; the discovery target compiles there with no
# `membership` field in its DiscoveryConfig literal.
check_lite() {
  if (cd "$ROOT" && "${CARGO[@]}" check -j 2 --locked -p moirai-network --no-default-features --lib) > "$LOGDIR/x1_lite_lib.log" 2>&1; then
    pass "X1a cargo check -p moirai-network --no-default-features --lib"
  else fail X1a "the lite network crate does not check: $(grep -m3 -E '^error' "$LOGDIR/x1_lite_lib.log" | tr '\n' ' ')"; fi
  if (cd "$ROOT" && "${CARGO[@]}" check -j 2 --locked -p moirai-network --no-default-features --test dt13_discovery) > "$LOGDIR/x1_lite_discovery.log" 2>&1; then
    pass "X1b dt13_discovery checks without crypto (no membership field there)"
  else fail X1b "dt13_discovery does not check without crypto: $(grep -m3 -E '^error' "$LOGDIR/x1_lite_discovery.log" | tr '\n' ' ')"; fi
}

# ---------------------------------------------------------------- one model_node (L2)
model_node_bin() {
  printf '%s/debug/examples/model_node' "${CARGO_TARGET_DIR:-$ROOT/target}"
}

check_model_node() {
  if (cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked -p moirai-interp --features network --example model_node) > "$LOGDIR/n_build.log" 2>&1; then
    pass "N0 model_node builds"
    export MOIRAI_E2E_INTERP_NODE_BIN="$(model_node_bin)" DT13_SCRATCH="$SCRATCH"
    run_arm INTERP interp.txt -p moirai-interp --features network -- dt13_model_node_discovery_l2
    unset MOIRAI_E2E_INTERP_NODE_BIN DT13_SCRATCH
  else fail N0 "model_node does not build: $(grep -m3 -E '^error' "$LOGDIR/n_build.log" | tr '\n' ' ')"; fi
}

# ---------------------------------------------------------------- regression
# DT.18's oracle on the same tree (its cases, then DT.12b's, DT.12a's and DT.11's), then
# NW.11's oracle (one model_node per scenario, HTTP policy).
check_regression() {
  local out="$LOGDIR/dt18_oracle.out" line nlog="$LOGDIR/nw11.log" summaries
  DT18_ROOT="$ROOT" DT18_LOGDIR="$LOGDIR/dt18" "$ROOT/tests/dt18/oracle.sh" > "$out" 2>&1
  grep -E '^(PASS|FAIL) |^  \[DT\.12b\] ' "$out" | sed 's/^/  [DT.18] /'
  line="$(tail -1 "$out")"
  if [ "$line" = "DT.18 ORACLE: PASS" ]; then pass "REGRESSION tests/dt18/oracle.sh (DT.18's cases, DT.12b's, DT.12a's, DT.11's required checks)"
  else fail "REGRESSION DT.18" "tests/dt18/oracle.sh: ${line:-no verdict}"; fi
  mkdir -p "$SCRATCH/nw11"
  (cd "$ROOT" && MOIRAI_E2E_INTERP_NODE_BIN="$(model_node_bin)" NW11_SCRATCH="$SCRATCH/nw11" \
     "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network \
     --test nw11_http_origin_policy_l2 -- --test-threads=1 --nocapture) > "$nlog" 2>&1
  summaries="$(grep -cE '^NW11-[A-Z]+ SUMMARY [0-9]+ checks, [0-9]+ passed, 0 failed' "$nlog")"
  if grep -q '^test result: ok. 4 passed; 0 failed' "$nlog" && [ "$summaries" = 4 ] && ! grep -q 'E2E-SKIP' "$nlog"; then
    pass "REGRESSION NW.11 oracle (4 scenarios, 4 summaries with 0 failed, no skip)"
  else fail "REGRESSION NW.11" "$(grep -E 'SUMMARY|E2E-SKIP|^test result' "$nlog" | tr '\n' ' ' | head -c 600)"; fi
}

check_static
check_cases
if [ "$MODE" != cases ]; then
  check_tree
  check_lite
  check_model_node
  check_regression
fi

if [ "$fails" = 0 ]; then echo "DT.13 ORACLE: PASS"; exit 0; fi
echo "DT.13 ORACLE: FAIL ($fails failing checks; logs in $LOGDIR)"
exit 1
