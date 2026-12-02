#!/usr/bin/env bash
# DT.170 gate (vault spec/items/DT.170.md): the Detune integration lane takes the model store M
# (akira/moirai-modelstore at 454f571) by one merge, M's tree byte for byte plus the kept Detune
# test files. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: tests/dt170 and the files of tests/dt170/kept.txt as at the oracle commit
#    (newest commit whose subject starts "DT.170 oracle"; DT170_SPEC overrides).
#  1 merge_shape: on akira/detune-integration-dt170, clean; HEAD has two parents, the oracle
#    commit and M; d300ea1 and 388715b are ancestors.
#  2 library_equal: git diff --no-renames M HEAD lists only additions, and exactly the files of
#    kept.txt and tests/dt170: every other path, library or not, is M's byte for byte.
#  3 removed_list: the test files of d300ea1 absent on HEAD are exactly removed.tsv's paths, each
#    tagged covered, retired, returning-with-<item> or kept-as:<kept path>.
#  4 kept_tests: the kept Detune tests by name on HEAD's model_node and moirai-router (network
#    feature): dt166a_mv_strings_l3 (DT.74 two-node multi-value strings), resume_two_way_l3 (DT.75's
#    schedules, M's copy), nw18_bridge_controls_l3, nw20_default_node_l2, nw20_default_p5a_l3;
#    11 tests ok, no CHECK line FAIL; the dt166a fixture equal to d300ea1's .json bytes.
#  5 g0 (full only): GV00_SPEC=4146aec tests/gv00/gate.sh read as NW.39 and NW.46 read it: exit 0
#    with GATE PASS, or exit 1 whose only FAIL is http, every other part PASS, and
#    tests/nw39/g0_reread.py exit 0.
#  6 names (full only): every name of tests/dt170/names-454f571.txt (G0's regression.sh at M) is in
#    the names.txt of check 5's run.
#  7 builds (full only): workspace all targets; moirai-interp with network all targets; the
#    launcher's release lines M provides (model_node, moirai-router); release target deleted after.
# --subset runs 0 to 4 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The
# full run exits 0 with GATE PASS only when 0 to 7 pass. Exit 1 when a check fails or is not run,
# 2 on a set-up error. DT170_ONLY (comma list) runs those checks only and never passes. Takes
# cargo.lock and nodes.lock itself: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/dt170
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
M=454f571c3642e8dfffd29ffe71b5ac32221449cb
D=d300ea10c7e5e2737b05ef8b8cf70584928b895a
BRANCH=akira/detune-integration-dt170
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${DT170_OUT:-$LOCKS/DT.170/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/detune}
T=$CARGO_TARGET_DIR/debug
NAMES=$HERE/names-454f571.txt
NAMES_SHA=3dbec729d4b1ebc6866b6c1e9f87dbcdfaea3aa640265359948923899c665fca
TESTPATH='(^|/)(tests|benches|testdata|fixtures)/|(^|/)tests\.rs$|_test\.rs$'
FIXTURE=moirai-interp/tests/fixtures/dt166a/json-mv.metamodel
UNSET=(-u MOIRAI_TRANSPORT -u ZENOH_SCOUTING -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG -u BOOTNODE_URL -u PEERS -u RUST_LOG -u DASHBOARD_URL -u SESSION_ID -u ADVERTISE_ADDR -u RECONCILE_SECS -u MOIRAI_GOVERNANCE -u MOIRAI_GOVERNANCE_GENESIS -u MOIRAI_GOV_SEED)
ONLY=${DT170_ONLY:-}
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
cargo_nodes() { env "${UNSET[@]}" flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: DT170_ONLY=$ONLY"; fail=1; return 1; }; }
for c in $M $D 388715b; do git cat-file -e "$c^{commit}" || { echo "SETUP: $c is not in this repository"; exit 2; }; done
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
[ -d "$ROOT/../model-editor/public/libraries" ] || { echo "SETUP: no $ROOT/../model-editor (md03a's tests and G0's editor part read it; a symlink to repos/model-editor)"; exit 2; }
[ "$(sha256sum < "$NAMES" | cut -c1-64)" = "$NAMES_SHA" ] || { echo "SETUP: $NAMES is not the pinned names of M"; exit 2; }
# Shared-target hygiene: a dep-info file naming another checkout's sources means stale binaries.
stale=$(grep -ohE "${DT170_REPOS:-$(dirname "$(dirname "$(dirname "$ROOT")")")}/[^ :]+" "$T"/deps/*.d 2>/dev/null | grep -v -e "^$ROOT/" -e "^$(cd "$(git rev-parse --git-common-dir)" && pwd)/" | cut -d/ -f1-12 | sort -u | head -n 3)
[ -z "$stale" ] || { echo "SETUP: $T holds binaries built from other checkouts (cargo clean -p their crates): $stale"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT/tmp" || exit 2
export TMPDIR=$OUT/tmp
git rev-parse HEAD > "$OUT/head.txt"
mapfile -t KEPT < "$HERE/kept.txt"
SPEC=${DT170_SPEC:-$(git log -1 --format=%H --grep='^DT\.170 oracle' -- "$HERE")}
SPEC=$(git rev-parse -q --verify "$SPEC^{commit}") || { echo "SETUP: no DT.170 oracle commit"; exit 2; }
echo "RECORD spec $SPEC, HEAD $(git rev-parse HEAD), M $M"

# 0
if on oracle_unchanged; then
  t=$({ git diff --name-only "$SPEC" -- "$HERE" "${KEPT[@]}"; git ls-files --others --exclude-standard -- "$HERE" "${KEPT[@]}"; } | sort -u)
  if [ -z "$t" ]; then echo "PASS oracle_unchanged ($SPEC)"; else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400)"; fi
fi

# 1
if on merge_shape; then
  why=""
  [ "$(git branch --show-current)" = "$BRANCH" ] || why+=" branch '$(git branch --show-current)';"
  dirty=$(git status --porcelain | head -n 5); [ -z "$dirty" ] || why+=" changed: $(echo $dirty);"
  read -r -a par <<<"$(git rev-list --parents -n 1 HEAD | cut -d' ' -f2-)"
  [ "${#par[@]}" = 2 ] && [ "${par[0]}" = "$SPEC" ] && [ "${par[1]}" = "$M" ] \
    || why+=" HEAD's parents are (${par[*]}), not (oracle $SPEC, M $M);"
  for a in $D 388715b; do git merge-base --is-ancestor $a HEAD || why+=" $a is not an ancestor;"; done
  if [ -z "$why" ]; then echo "PASS merge_shape (merge of M into the oracle commit, clean, on $BRANCH)"; else bad merge_shape "$why"; fi
fi

# 2
if on library_equal; then
  got=$(git diff --no-renames --name-status "$M" HEAD)
  want=$({ printf 'A\t%s\n' "${KEPT[@]}"; git ls-tree -r --name-only HEAD -- "$HERE" | sed 's/^/A\t/'; } | sort -u)
  extra=$(comm -23 <(sort -u <<<"$got") <(echo "$want")); missing=$(comm -13 <(sort -u <<<"$got") <(echo "$want"))
  if [ -z "$extra" ] && [ -z "$missing" ]; then echo "PASS library_equal (M's tree byte for byte plus $(grep -c . <<<"$want") added test files)"
  else bad library_equal "$(grep -c . <<<"$extra") paths differ from M beyond the kept files: $(head -n 6 <<<"$extra" | tr '\t\n' ' ' | cut -c1-500); missing: $(echo $missing | cut -c1-200)"; fi
fi

# 3
if on removed_list; then
  got=$(git diff --no-renames --name-only --diff-filter=D "$D" HEAD | grep -E "$TESTPATH" | sort -u)
  want=$(cut -f1 "$HERE/removed.tsv" | sort -u)
  badtag=$(awk -F'\t' -v kept="$(tr '\n' ' ' < "$HERE/kept.txt")" '{
      n = split($2, t, ","); ok = (n > 0)
      for (i = 1; i <= n; i++) {
        if (t[i] ~ /^(covered|retired|returning-with-(GV\.(09|1[0-9]|20)|NW\.42))$/) continue
        if (t[i] ~ /^kept-as:/ && index(" " kept, " " substr(t[i], 9) " ")) continue
        ok = 0 }
      if (!ok) print $1 }' "$HERE/removed.tsv")
  extra=$(comm -23 <(echo "$got") <(echo "$want")); missing=$(comm -13 <(echo "$got") <(echo "$want"))
  if [ -z "$extra" ] && [ -z "$missing" ] && [ -z "$badtag" ]; then echo "PASS removed_list ($(grep -c . <<<"$got") test files of d300ea1 gone, each tagged)"
  else bad removed_list "removed but not listed: $(echo $extra | cut -c1-300); listed but present: $(echo $missing | cut -c1-300); bad tags: $(echo $badtag | cut -c1-200)"; fi
fi

# 4
if on kept_tests; then
  BINS=(dt166a_mv_strings_l3 resume_two_way_l3 nw18_bridge_controls_l3 nw20_default_node_l2 nw20_default_p5a_l3)
  WANT=(dt166a_mv_strings_l3:dt166a_mv_strings_on_two_nodes
    resume_two_way_l3:p0_pause_on_both_sides_then_resume_both resume_two_way_l3:p1_pause_all_on_one_replica_then_resume_all
    resume_two_way_l3:p2_pause_one_peer_on_one_replica_then_resume_it resume_two_way_l3:p3_a_resume_brings_a_third_partys_write_held_by_the_peer
    nw18_bridge_controls_l3:nw18_bridge_controls
    nw20_default_node_l2:nw20_l2_unset_a_node_runs_on_zenoh nw20_default_node_l2:nw20_l2_unset_with_a_bootnode_is_refused_naming_tcp
    nw20_default_node_l2:nw20_l2_explicit_tcp_speaks_newline_json
    nw20_default_p5a_l3:nw20_p5a_with_peers_known_at_start_the_reported_socket_is_the_one_the_node_runs_on_default
    nw20_default_p5a_l3:nw20_p5a_with_a_fixed_port_and_peers_file_nothing_is_bound_before_the_session_default)
  absent=""; for b in "${BINS[@]}"; do [ -f "moirai-interp/tests/$b.rs" ] || absent+=" $b"; done
  if [ -n "$absent" ]; then bad kept_tests "not on this tree:$absent"
  elif ! cmp -s "$FIXTURE.txt" <(git show "$D:$FIXTURE.json"); then bad kept_tests "$FIXTURE.txt differs from d300ea1's $FIXTURE.json"
  else
    { cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
      && cargo_ build -j 2 --locked -p moirai-router --bin moirai-router; } > "$OUT/build.log" 2>&1 \
      || { echo "SETUP: a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
    sha256sum "$T/examples/model_node" "$T/moirai-router" > "$OUT/binaries.sha256"
    targs=(); for b in "${BINS[@]}"; do targs+=(--test "$b"); done
    if ! cargo_ test -j 2 --locked -p moirai-interp --features network "${targs[@]}" --no-run > "$OUT/kept-build.log" 2>&1; then
      bad kept_tests "the kept tests do not build: $(grep -E '^error' -A4 "$OUT/kept-build.log" | head -n 8 | cut -c1-300 | tr '\n' ' ')"
    else
      n=0; why=""
      for b in "${BINS[@]}"; do
        MOIRAI_E2E_INTERP_NODE_BIN=$T/examples/model_node MOIRAI_E2E_ROUTER_BIN=$T/moirai-router \
          cargo_nodes test -j 2 --locked -p moirai-interp --features network --test "$b" -- --test-threads=1 --show-output > "$OUT/kept-$b.log" 2>&1
        echo "  $b exit $?: $(grep -E '^test result' "$OUT/kept-$b.log" | tail -n 1)"
        f=$(grep -E 'CHECK( [^ ]+){1,2} FAIL( |$)|HARNESS ERROR' "$OUT/kept-$b.log" | head -n 3 | cut -c1-200)
        [ -z "$f" ] || why+=" [$b: $f]"
      done
      for w in "${WANT[@]}"; do
        if grep -qx "test ${w#*:} ... ok" "$OUT/kept-${w%%:*}.log"; then n=$((n+1)); else why+=" ${w#*:} not ok;"; fi
      done
      if [ "$n" = ${#WANT[@]} ] && [ -z "$why" ]; then echo "PASS kept_tests ($n of ${#WANT[@]} tests ok, no CHECK FAIL)"
      else bad kept_tests "$n of ${#WANT[@]} ok;$(echo "$why" | cut -c1-900)"; fi
    fi
  fi
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN g0, names, builds: subset (the full run's)"
  echo "DT170_GATE subset fail=$fail"
  [ $fail = 0 ] && [ -z "$ONLY" ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 5
if on g0; then
  GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
  if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else
    held=1; for c in oracle_unchanged port_bytes names cluster editor; do grep -qE "^PASS $c( |$)" "$OUT/g0.log" || held=0; done
    others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/g0.log" | grep -vE '^FAIL http:|^NOT RUN cost:')
    python3 -I -B tests/nw39/g0_reread.py "$OUT/g0" > "$OUT/g0_reread.log" 2>&1; rc=$?
    sed 's/^/  /' "$OUT/g0_reread.log"
    if [ $code = 1 ] && [ $held = 1 ] && [ -z "$others" ] && [ $rc = 0 ]; then
      echo "PASS g0 (as NW.39 read it: http differs only by join refusals; $(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
    else bad g0 "exit $code; reread exit $rc; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
  fi
fi

# 6
if on names; then
  now=$OUT/g0/names/names.txt
  if [ ! -s "$now" ]; then bad names "no $now (check 5 did not run its names part)"
  else
    lost=$(sort -u "$now" | comm -23 <(sort -u "$NAMES") -)
    if [ -z "$lost" ]; then echo "PASS names ($(grep -c . "$NAMES") names ok at M all ok; $(grep -c . "$now") ok here)"
    else bad names "$(grep -c . <<<"$lost") names ok at M are not ok here: $(head -n 5 <<<"$lost" | tr '\n' ';' | cut -c1-600)"; fi
  fi
fi

# 7
if on builds; then
  why=""
  for args in "--workspace --all-targets" "-p moirai-interp --features network --all-targets"; do
    cargo_ build -j 2 --locked $args > "$OUT/builds.log" 2>&1 || why+=" [$args: $(grep -E '^error' "$OUT/builds.log" | head -n 2 | tr '\n' ' ')]"
  done
  for args in "-p moirai-interp --features network --example model_node" "-p moirai-router"; do
    RUSTUP_TOOLCHAIN=stable cargo_ build --release -j 2 --offline --locked $args > "$OUT/builds-release.log" 2>&1 \
      || why+=" [release $args: $(grep -E '^error' "$OUT/builds-release.log" | head -n 2 | tr '\n' ' ')]"
  done
  rm -rf "$CARGO_TARGET_DIR/release"
  echo "RECORD builds: the launcher's audit_replay example returns with GV.18 and gov-mint with GV.14 (not on M)"
  if [ -z "$why" ]; then echo "PASS builds (workspace and moirai-interp network all targets; release model_node, moirai-router)"; else bad builds "$why"; fi
fi

echo "DT170_GATE full fail=$fail"
[ $fail = 0 ] && [ -z "$ONLY" ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
