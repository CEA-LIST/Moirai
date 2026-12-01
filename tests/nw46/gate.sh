#!/usr/bin/env bash
# NW.46 gate (vault spec/items/NW.46.md): moirai-netstack-interp answers ReplicaPort::undelivered,
# so model_node asks a peer back after a one-sided pause and resume. Checks, each PASS, FAIL or
# NOT RUN:
#  0 oracle_unchanged: tests/nw46, adapters/interp/tests/undelivered.rs and
#    moirai-interp/tests/resume_two_way_l3.rs as at the newest commit whose subject starts
#    "NW.46 oracle" (NW46_SPEC overrides), and no #[test] or #[cfg(test)] line added or removed
#    in any other .rs file since then.
#  1 change_set since e96da1e: only adapters/interp/src/** besides the oracle's own files.
#  2 fmt: rustfmt --check on the changed .rs files of adapters/interp/src.
#  3 port: cargo test -p moirai-netstack-interp --test undelivered: its 3 tests ok.
#  4 resume: moirai-interp's resume_two_way_l3 (network feature) on this HEAD's model_node and
#    moirai-router: its 4 tests ok and 30 "RESUME CHECK" lines, every one PASS.
#  5 interp_crate: cargo test -p moirai-netstack-interp, every test target: 0 failed.
#  6 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh read as NW.39 read it at
#    e96da1e: exit 0 with GATE PASS, or exit 1 whose only FAIL is http, with PASS
#    oracle_unchanged, port_bytes, names, cluster, editor, and tests/nw39/g0_reread.py exit 0.
#  7 names (full run only): every name in tests/nw46/base-e96da1e-names.txt (G0's names.txt at
#    e96da1e) is in the names.txt of check 6's run.
# --subset runs 0 to 5 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The
# full run exits 0 with GATE PASS only when 0 to 7 pass. Exit 1 when a check fails or is not run, 2
# on a set-up error. NW46_ONLY (comma list of check names) runs those only and never passes (red
# proofs and arms). Takes cargo.lock and nodes.lock itself: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/nw46
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=e96da1eb33cfcd28dc4841d9bb5a085a5bf2fa18
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${NW46_OUT:-$LOCKS/NW.46/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
T=$CARGO_TARGET_DIR/debug
NAMES=$HERE/base-e96da1e-names.txt
NAMES_SHA=efba3cf8e038bf2acc74835ea07c0d9cb1df749ad8c6817b4636d63b86dcd086
ORACLE=(tests/nw46 adapters/interp/tests/undelivered.rs moirai-interp/tests/resume_two_way_l3.rs)
UNSET=(-u MOIRAI_TRANSPORT -u ZENOH_SCOUTING -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG -u BOOTNODE_URL -u PEERS -u RUST_LOG -u DASHBOARD_URL -u SESSION_ID -u ADVERTISE_ADDR -u RECONCILE_SECS -u MOIRAI_GOVERNANCE -u MOIRAI_GOVERNANCE_GENESIS -u MOIRAI_GOV_SEED)
ONLY=${NW46_ONLY:-}
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
cargo_nodes() { env "${UNSET[@]}" flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: NW46_ONLY=$ONLY"; fail=1; return 1; }; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
[ "$(sha256sum < "$NAMES" | cut -c1-64)" = "$NAMES_SHA" ] || { echo "SETUP: $NAMES is not the pinned e96da1e names"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT/tmp" || exit 2
export TMPDIR=$OUT/tmp
git rev-parse HEAD > "$OUT/head.txt"
changes() { { git diff --name-only "$BASE" -- "$@"; git ls-files --others --exclude-standard -- "$@"; } | sort -u; }

# 0
if on oracle_unchanged; then
  SPEC=${NW46_SPEC:-$(git log -1 --format=%H --grep='^NW\.46 oracle' -- "$HERE")}
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no NW.46 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- "${ORACLE[@]}"; git ls-files --others --exclude-standard -- "${ORACLE[@]}"; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  stray=$(changes . | grep -vxE 'adapters/interp/src/.+|tests/nw46/.+|adapters/interp/tests/undelivered\.rs|moirai-interp/tests/resume_two_way_l3\.rs')
  if [ -z "$stray" ]; then echo "PASS change_set ($(changes adapters/interp/src | grep -c .) files under adapters/interp/src since ${BASE:0:7})"
  else bad change_set "outside the registered paths: $(echo $stray | head -c 600)"; fi
fi

# 2
if on fmt; then
  files=$(changes adapters/interp/src | grep -E '\.rs$' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
  out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
  if [ $code = 0 ]; then echo "PASS fmt ($(echo $files | wc -w) files)"; else bad fmt "$(head -n 3 <<<"$out")"; fi
fi

# 3
if on port; then
  cargo_nodes test -j 2 --locked -p moirai-netstack-interp --test undelivered -- --test-threads=1 > "$OUT/port.log" 2>&1; code=$?
  grep -q '^error\[' "$OUT/port.log" && { echo "SETUP: the port test does not build: $(grep -E '^error' -A3 "$OUT/port.log" | head -n 6)"; exit 2; }
  n=0; for t in undelivered_names_the_missing_leads_of_a_frontier_ahead undelivered_is_empty_for_a_frontier_it_covers interp_one_sided_pause_then_resume; do
    if grep -qx "test $t ... ok" "$OUT/port.log"; then n=$((n+1)); else echo "  port $t: $(grep -E "^test $t \.\.\. " "$OUT/port.log" | cut -d' ' -f4)"; fi
  done
  if [ $code = 0 ] && [ $n = 3 ]; then echo "PASS port (3 of 3 tests ok)"
  else bad port "exit $code, $n of 3 tests ok; $(grep -E "panicked|assertion|left:|right:" -A0 "$OUT/port.log" | head -n 6 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 4
if on resume; then
  { cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
    && cargo_ build -j 2 --locked -p moirai-router --bin moirai-router; } > "$OUT/build.log" 2>&1 \
    || { echo "SETUP: a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
  sha256sum "$T/examples/model_node" "$T/moirai-router" > "$OUT/binaries.sha256"
  MOIRAI_E2E_INTERP_NODE_BIN=$T/examples/model_node MOIRAI_E2E_ROUTER_BIN=$T/moirai-router \
    cargo_nodes test -j 2 --locked -p moirai-interp --features network --test resume_two_way_l3 -- --test-threads=1 --show-output > "$OUT/resume.log" 2>&1; code=$?  # --show-output: a passing test's CHECK lines too, each at a line start
  grep -q '^error\[' "$OUT/resume.log" && { echo "SETUP: the resume test does not build: $(grep -E '^error' -A3 "$OUT/resume.log" | head -n 6)"; exit 2; }
  grep -qE '^RESUME HARNESS ERROR' "$OUT/resume.log" && { echo "SETUP: $(grep -E '^RESUME HARNESS ERROR' "$OUT/resume.log" | head -n 3 | cut -c1-400)"; exit 2; }
  grep -E '^RESUME CHECK ' "$OUT/resume.log" | cut -c1-400 | sed 's/^/  /'
  checks=$(grep -cE '^RESUME CHECK P[0-3] [A-Z-]+ (PASS|FAIL)( |$)' "$OUT/resume.log")
  passed=$(grep -cE '^RESUME CHECK P[0-3] [A-Z-]+ PASS( |$)' "$OUT/resume.log")
  ok=$(grep -cE '^test p[0-3]_[a-z_]+ \.\.\. ok$' "$OUT/resume.log")
  if [ $code = 0 ] && [ "$ok" = 4 ] && [ "$checks" = 30 ] && [ "$passed" = 30 ]; then echo "PASS resume (4 schedules, 30 of 30 checks PASS)"
  else bad resume "exit $code, $ok of 4 tests ok, $passed of $checks checks PASS (30 expected): $(grep -E '^RESUME CHECK .* FAIL' "$OUT/resume.log" | cut -d' ' -f3,4 | tr '\n' ' ')"; fi
fi

# 5
if on interp_crate; then
  cargo_nodes test -j 2 --locked --no-fail-fast -p moirai-netstack-interp -- --test-threads=1 > "$OUT/interp_crate.log" 2>&1; code=$?
  okn=$(grep -cE '^test .* \.\.\. ok$' "$OUT/interp_crate.log"); failn=$(grep -cE '^test .* \.\.\. FAILED$' "$OUT/interp_crate.log")
  if [ $code = 0 ] && [ "$failn" = 0 ]; then echo "PASS interp_crate ($okn ok, 0 failed)"
  else bad interp_crate "exit $code, $okn ok, $failn failed: $(grep -E '^test .* \.\.\. FAILED$' "$OUT/interp_crate.log" | head -n 5 | cut -d' ' -f2 | tr '\n' ' ')"; fi
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN g0, names: subset (the full run's)"
  echo "NW46_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 6
if on g0; then
  GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
  if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else
    held=1; for c in oracle_unchanged port_bytes names cluster editor; do grep -qE "^PASS $c( |$)" "$OUT/g0.log" || held=0; done
    others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/g0.log" | grep -vE '^FAIL http:|^NOT RUN cost:')
    python3 -I -B tests/nw39/g0_reread.py "$OUT/g0" > "$OUT/g0_reread.log" 2>&1; rc=$?
    sed 's/^/  /' "$OUT/g0_reread.log"
    if [ $code = 1 ] && [ $held = 1 ] && [ -z "$others" ] && [ $rc = 0 ]; then
      echo "PASS g0 (as at e96da1e: http differs only by join refusals; $(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
    else bad g0 "exit $code; reread exit $rc; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
  fi
fi

# 7
if on names; then
  now=$OUT/g0/names/names.txt
  if [ ! -s "$now" ]; then bad names "no $now (check 6 did not run its names part)"
  else
    lost=$(sort -u "$now" | comm -23 <(sort -u "$NAMES") -)
    if [ -z "$lost" ]; then echo "PASS names ($(grep -c . "$NAMES") names ok at e96da1e all ok; $(grep -c . "$now") ok here)"
    else bad names "$(grep -c . <<<"$lost") names ok at e96da1e are not ok here: $(head -n 5 <<<"$lost" | tr '\n' ';' | cut -c1-600)"; fi
  fi
fi

echo "NW46_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
