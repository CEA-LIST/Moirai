#!/usr/bin/env bash
# DT.171 gate (vault spec/items/DT.171.md): the Detune integration lane takes the model store M
# (akira/moirai-modelstore at af66cc0) again by one merge; M's tree byte for byte plus DT.170's kept
# Detune test files and the returning Detune tests this item brings back, re-pointed to M's API.
# Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: tests/dt171, DT.170's tests/dt170 and kept files, and the BACK files of
#    tests/dt171/returned.tsv as at the oracle commit (newest commit whose subject starts
#    "DT.171 oracle"; DT171_SPEC overrides).
#  1 merge_shape: on akira/detune-integration-dt171, clean; HEAD has two parents, the oracle commit
#    and M; ab7e1df (DT.170's merge) and 388715b are ancestors.
#  2 library_equal: git diff --no-renames --name-status M HEAD lists only additions, exactly the
#    files of tests/dt170/kept.txt, tests/dt170, tests/dt171 and the BACK files of returned.tsv:
#    every other path (each moirai-*/ crate, adapters/, tools/, Cargo.toml, Cargo.lock, docker/,
#    the top-level tests/ folders) is M's byte for byte.
#  3 returned_list: returned.tsv (path, ruling, citations) names every path of tests/dt170/removed.tsv
#    tagged returning-with-<item>, each exactly once and nothing else; the ruling is BACK (present on
#    HEAD), COVERED (at least one M:<path>[::<name>] citation, each path in M's tree and each name
#    found in that file at M) or RETIRED (a record:<vault path> citation that exists in the vault).
#  4 dt170_kept: DT.170's kept tests by name on HEAD's model_node and moirai-router: 11 ok, no CHECK
#    line FAIL, the dt166a fixture equal to d300ea1's .json bytes.
#  5 q_group: the BACK tests by name (the NW.18 matrix over TCP and Zenoh for dt03, dt16, dt53,
#    transfer and gov, and nw20_default_dt53_l2): every name of Q_NAMES below ok, no CHECK line FAIL,
#    no HARNESS ERROR; nw18_witness_watch's watch run beside nw18_zenoh_gov_l3 ends ok and witnesses
#    every process that row started under the principal its own configuration names (one WITNESS
#    line, same=true, per ports file; no NONE line).
#  6 g0 (full only): GV00_SPEC=4146aec tests/gv00/gate.sh read as NW.39 and NW.46 read it: exit 0
#    with GATE PASS, or exit 1 whose only FAIL is http, every other part PASS, and
#    tests/nw39/g0_reread.py exit 0.
#  7 names (full only): every name of tests/dt171/names-af66cc0.txt (G0's names at M, NW.49's
#    assessment) is in the names.txt of check 6's run.
#  8 builds (full only): the launcher's release line, cargo build --release -p moirai-interp
#    --features network --example model_node --example audit_replay, and moirai-router; the release
#    target is deleted after.
# Checks 4 and 5 run only on a tree whose library is M's (check 2 PASS): the tests need M's API;
# otherwise they FAIL as not run on M's library.
# --subset runs 0 to 5 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The
# full run exits 0 with GATE PASS only when 0 to 8 pass. Exit 1 when a check fails or is not run,
# 2 on a set-up error. DT171_ONLY (comma list) runs those checks only and never passes. Takes
# cargo.lock and nodes.lock itself: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/dt171
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
M=af66cc007002d21089b006073d97187c7a168c24
L0=ab7e1df8cad9f30164e415bddb30f92a3192326d
D=d300ea10c7e5e2737b05ef8b8cf70584928b895a
BRANCH=akira/detune-integration-dt171
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${DT171_OUT:-$LOCKS/DT.171/gate}
VAULT=${DT171_VAULT:-/volatile/home/vp242103/Documents/Projects/cea-crdt/cea-cdrt-knowledge}
TSREPO=${DT16_TS_REPO:-/volatile/home/vp242103/Documents/Projects/cea-crdt/repos/json-editor-detune}
TSHEAD=60fbb8e
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/detune}
T=$CARGO_TARGET_DIR/debug
NAMES=$HERE/names-af66cc0.txt
NAMES_SHA=17c7f5bfd8f548dd6c9ecf64bbd9635a4d02be00ee7a3ae17d2aa69e0ab469d8
FIXTURE=moirai-interp/tests/fixtures/dt166a/json-mv.metamodel
UNSET=(-u MOIRAI_TRANSPORT -u ZENOH_SCOUTING -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG -u BOOTNODE_URL -u PEERS -u RUST_LOG -u DASHBOARD_URL -u SESSION_ID -u ADVERTISE_ADDR -u RECONCILE_SECS -u MOIRAI_GOVERNANCE -u MOIRAI_GOVERNANCE_GENESIS -u MOIRAI_GOV_SEED)
ONLY=${DT171_ONLY:-}
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
cargo_nodes() { env "${UNSET[@]}" flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
fail=0; lib_ok=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: DT171_ONLY=$ONLY"; fail=1; return 1; }; }
for c in $M $L0 $D 388715b; do git cat-file -e "$c^{commit}" || { echo "SETUP: $c is not in this repository"; exit 2; }; done
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
[ -d "$ROOT/../model-editor/public/libraries" ] || { echo "SETUP: no $ROOT/../model-editor (G0's editor part reads it; a symlink to repos/model-editor)"; exit 2; }
[ "$(sha256sum < "$NAMES" | cut -c1-64)" = "$NAMES_SHA" ] || { echo "SETUP: $NAMES is not the pinned names of M"; exit 2; }
[ "$(git -C "$TSREPO" rev-parse --short=7 HEAD 2>/dev/null)" = "$TSHEAD" ] && [ -f "$TSREPO/package.json" ] \
  || { echo "SETUP: $TSREPO is not json-editor-detune at $TSHEAD (dt16's TypeScript verifier, read only)"; exit 2; }
# Shared-target hygiene: a dep-info file naming another checkout's sources means stale binaries.
stale=$(grep -ohE "${DT171_REPOS:-$(dirname "$(dirname "$(dirname "$ROOT")")")}/[^ :]+" "$T"/deps/*.d 2>/dev/null | grep -v -e "^$ROOT/" -e "^$(cd "$(git rev-parse --git-common-dir)" && pwd)/" | cut -d/ -f1-12 | sort -u | head -n 3)
[ -z "$stale" ] || { echo "SETUP: $T holds binaries built from other checkouts (cargo clean -p their crates): $stale"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT/tmp" "$OUT/scratch" || exit 2
export TMPDIR=$OUT/tmp
git rev-parse HEAD > "$OUT/head.txt"
mapfile -t KEPT < tests/dt170/kept.txt
mapfile -t BACKS < <(awk -F'\t' '$2 == "BACK" {print $1}' "$HERE/returned.tsv")
SPEC=${DT171_SPEC:-$(git log -1 --format=%H --grep='^DT\.171 oracle' -- "$HERE")}
SPEC=$(git rev-parse -q --verify "$SPEC^{commit}") || { echo "SETUP: no DT.171 oracle commit"; exit 2; }
echo "RECORD spec $SPEC, HEAD $(git rev-parse HEAD), M $M"

# 0
if on oracle_unchanged; then
  t=$({ git diff --name-only "$SPEC" -- "$HERE" tests/dt170 "${KEPT[@]}" "${BACKS[@]}"; git ls-files --others --exclude-standard -- "$HERE" tests/dt170 "${KEPT[@]}" "${BACKS[@]}"; } | sort -u)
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
  for a in $L0 388715b; do git merge-base --is-ancestor $a HEAD || why+=" $a is not an ancestor;"; done
  if [ -z "$why" ]; then echo "PASS merge_shape (merge of M into the oracle commit, clean, on $BRANCH)"; else bad merge_shape "$why"; fi
fi

# 2
if on library_equal; then
  got=$(git diff --no-renames --name-status "$M" HEAD)
  want=$({ printf 'A\t%s\n' "${KEPT[@]}" "${BACKS[@]}"; git ls-tree -r --name-only HEAD -- tests/dt170 "$HERE" | sed 's/^/A\t/'; } | sort -u)
  extra=$(comm -23 <(sort -u <<<"$got") <(echo "$want")); missing=$(comm -13 <(sort -u <<<"$got") <(echo "$want"))
  if [ -z "$extra" ] && [ -z "$missing" ]; then lib_ok=1; echo "PASS library_equal (M's tree byte for byte plus $(grep -c . <<<"$want") added test files)"
  else bad library_equal "$(grep -c . <<<"$extra") paths differ from M beyond the added test files: $(head -n 6 <<<"$extra" | tr '\t\n' ' ' | cut -c1-500); missing: $(echo $missing | cut -c1-200)"; fi
fi

# 3
if on returned_list; then
  why=""
  want=$(awk -F'\t' '$2 ~ /returning-with-/ {print $1}' tests/dt170/removed.tsv | sort)
  have=$(cut -f1 "$HERE/returned.tsv" | sort)
  dup=$(uniq -d <<<"$have"); extra=$(comm -13 <(echo "$want") <(uniq <<<"$have")); missing=$(comm -23 <(echo "$want") <(uniq <<<"$have"))
  [ -z "$dup" ] || why+=" listed twice: $(echo $dup | cut -c1-200);"
  [ -z "$extra" ] || why+=" not returning in removed.tsv: $(echo $extra | cut -c1-200);"
  [ -z "$missing" ] || why+=" returning but not ruled: $(echo $missing | cut -c1-300);"
  n=0
  while IFS=$'\t' read -r path ruling cites; do
    n=$((n+1))
    case "$ruling" in
      BACK) [ -f "$path" ] || why+=" BACK $path is not on HEAD;" ;;
      COVERED)
        k=0
        for tok in $cites; do
          [[ $tok == M:* ]] || continue; k=$((k+1)); ref=${tok#M:}; p=${ref%%::*}
          if ! git cat-file -e "$M:$p" 2>/dev/null; then why+=" $path cites $p, not in M;"
          elif [[ $ref == *::* ]] && ! git grep -q -F -e "${ref#*::}" "$M" -- "$p"; then why+=" $path cites ${ref#*::}, not in M's $p;"; fi
        done
        [ $k -ge 1 ] || why+=" COVERED $path cites no M test;" ;;
      RETIRED)
        k=0
        for tok in $cites; do [[ $tok == record:* ]] || continue; k=$((k+1)); [ -f "$VAULT/${tok#record:}" ] || why+=" $path cites ${tok#record:}, not in the vault;"; done
        [ $k -ge 1 ] || why+=" RETIRED $path cites no record;" ;;
      *) why+=" $path has ruling '$ruling';" ;;
    esac
  done < "$HERE/returned.tsv"
  if [ -z "$why" ]; then echo "PASS returned_list ($n returning files ruled: $(cut -f2 "$HERE/returned.tsv" | sort | uniq -c | tr -s ' ' | tr '\n' ' '))"
  else bad returned_list "$(echo "$why" | cut -c1-900)"; fi
fi

# 4 and 5 share their binaries
built=0
binaries() {
  [ $built = 1 ] && return 0
  { cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
    && cargo_ build -j 2 --locked -p moirai-router --bin moirai-router \
    && cargo_ build -j 2 --locked -p gov-mint; } > "$OUT/build.log" 2>&1 \
    || { echo "SETUP: a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
  sha256sum "$T/examples/model_node" "$T/moirai-router" "$T/gov-mint" > "$OUT/binaries.sha256"
  built=1
}
export MOIRAI_E2E_INTERP_NODE_BIN=$T/examples/model_node MOIRAI_E2E_ROUTER_BIN=$T/moirai-router \
  DT14_GOV_MINT=$T/gov-mint DT16_TS_REPO=$TSREPO DT14_SCRATCH=$OUT/scratch
# run_tests <label> <log prefix> <test binaries...>: builds them all, then runs each once but those in
# NORUN; why gets the CHECK FAIL lines.
NORUN=""
run_tests() {
  local label=$1 pre=$2; shift 2
  local targs=(); for b in "$@"; do targs+=(--test "$b"); done
  if ! cargo_ test -j 2 --locked -p moirai-interp --features network "${targs[@]}" --no-run > "$OUT/$pre-build.log" 2>&1; then
    why+=" the $label tests do not build: $(grep -E '^error' -A4 "$OUT/$pre-build.log" | head -n 8 | cut -c1-300 | tr '\n' ' ')"; return 1
  fi
  for b in "$@"; do
    [[ " $NORUN " == *" $b "* ]] && continue
    cargo_nodes test -j 2 --locked -p moirai-interp --features network --test "$b" -- --test-threads=1 --show-output > "$OUT/$pre-$b.log" 2>&1
    echo "  $b exit $?: $(grep -E '^test result' "$OUT/$pre-$b.log" | tail -n 1)"
    f=$(grep -E 'CHECK( [^ ]+){1,2} FAIL( |$)|HARNESS ERROR' "$OUT/$pre-$b.log" | head -n 3 | cut -c1-200)
    [ -z "$f" ] || why+=" [$b: $f]"
  done
}
# count_ok <log prefix> <bin:name...>: n gets the names ok, why the others.
count_ok() {
  local pre=$1; shift; n=0
  for w in "$@"; do
    if grep -qx "test ${w#*:} ... ok" "$OUT/$pre-${w%%:*}.log" 2>/dev/null; then n=$((n+1)); else why+=" ${w#*:} not ok;"; fi
  done
}

# 4
if on dt170_kept; then
  if [ $lib_ok = 0 ]; then bad dt170_kept "not run on M's library (check 2 did not pass): the tests need M's API"
  elif ! cmp -s "$FIXTURE.txt" <(git show "$D:$FIXTURE.json"); then bad dt170_kept "$FIXTURE.txt differs from d300ea1's $FIXTURE.json"
  else
    binaries; why=""
    KBINS=(dt166a_mv_strings_l3 resume_two_way_l3 nw18_bridge_controls_l3 nw20_default_node_l2 nw20_default_p5a_l3)
    KWANT=(dt166a_mv_strings_l3:dt166a_mv_strings_on_two_nodes
      resume_two_way_l3:p0_pause_on_both_sides_then_resume_both resume_two_way_l3:p1_pause_all_on_one_replica_then_resume_all
      resume_two_way_l3:p2_pause_one_peer_on_one_replica_then_resume_it resume_two_way_l3:p3_a_resume_brings_a_third_partys_write_held_by_the_peer
      nw18_bridge_controls_l3:nw18_bridge_controls
      nw20_default_node_l2:nw20_l2_unset_a_node_runs_on_zenoh nw20_default_node_l2:nw20_l2_unset_with_a_bootnode_is_refused_naming_tcp
      nw20_default_node_l2:nw20_l2_explicit_tcp_speaks_newline_json
      nw20_default_p5a_l3:nw20_p5a_with_peers_known_at_start_the_reported_socket_is_the_one_the_node_runs_on_default
      nw20_default_p5a_l3:nw20_p5a_with_a_fixed_port_and_peers_file_nothing_is_bound_before_the_session_default)
    run_tests kept kept "${KBINS[@]}" && count_ok kept "${KWANT[@]}"
    if [ "${n:-0}" = ${#KWANT[@]} ] && [ -z "$why" ]; then echo "PASS dt170_kept ($n of ${#KWANT[@]} tests ok, no CHECK FAIL)"
    else bad dt170_kept "${n:-0} of ${#KWANT[@]} ok;$(echo "$why" | cut -c1-900)"; fi
  fi
fi

# 5
QBINS=(nw18_tcp_dt03_l3 nw18_zenoh_dt03_l3 nw18_tcp_dt16_l3 nw18_zenoh_dt16_l3 nw18_tcp_dt53_l2 nw18_zenoh_dt53_l2
  nw20_default_dt53_l2 nw18_tcp_transfer_l3 nw18_zenoh_transfer_l3 nw18_tcp_gov_l3)
Q_NAMES=(
  nw18_tcp_dt03_l3:nw18_dt03_frontier_tcp
  nw18_zenoh_dt03_l3:nw18_dt03_frontier_zenoh
  nw18_tcp_dt16_l3:nw18_dt16_capture_tcp
  nw18_zenoh_dt16_l3:nw18_dt16_capture_zenoh
  nw18_tcp_dt53_l2:scen::dt53_seed_file_without_genesis_refuses
  nw18_tcp_dt53_l2:scen::dt53_seed_file_with_blank_genesis_refuses
  nw18_tcp_dt53_l2:scen::dt53_missing_seed_file_without_genesis_refuses
  nw18_tcp_dt53_l2:scen::dt53_neither_starts_ungoverned
  nw18_tcp_dt53_l2:scen::dt53_empty_seed_file_var_starts_ungoverned
  nw18_tcp_dt53_l2:scen::dt53_seed_file_and_genesis_start_governed
  nw18_tcp_dt53_l2:scen::dt53_wipe_accepted_seed
  nw18_tcp_dt53_l2:scen::dt53_wipe_malformed_seed
  nw18_tcp_dt53_l2:scen::dt53_wipe_non_utf8_seed
  nw18_zenoh_dt53_l2:scen::dt53_seed_file_without_genesis_refuses
  nw18_zenoh_dt53_l2:scen::dt53_seed_file_with_blank_genesis_refuses
  nw18_zenoh_dt53_l2:scen::dt53_missing_seed_file_without_genesis_refuses
  nw18_zenoh_dt53_l2:scen::dt53_neither_starts_ungoverned
  nw18_zenoh_dt53_l2:scen::dt53_empty_seed_file_var_starts_ungoverned
  nw18_zenoh_dt53_l2:scen::dt53_seed_file_and_genesis_start_governed
  nw18_zenoh_dt53_l2:scen::dt53_wipe_accepted_seed
  nw18_zenoh_dt53_l2:scen::dt53_wipe_malformed_seed
  nw18_zenoh_dt53_l2:scen::dt53_wipe_non_utf8_seed
  nw20_default_dt53_l2:scen::dt53_seed_file_without_genesis_refuses
  nw20_default_dt53_l2:scen::dt53_seed_file_with_blank_genesis_refuses
  nw20_default_dt53_l2:scen::dt53_missing_seed_file_without_genesis_refuses
  nw20_default_dt53_l2:scen::dt53_neither_starts_ungoverned
  nw20_default_dt53_l2:scen::dt53_empty_seed_file_var_starts_ungoverned
  nw20_default_dt53_l2:scen::dt53_seed_file_and_genesis_start_governed
  nw20_default_dt53_l2:scen::dt53_wipe_accepted_seed
  nw20_default_dt53_l2:scen::dt53_wipe_malformed_seed
  nw20_default_dt53_l2:scen::dt53_wipe_non_utf8_seed
  nw18_tcp_transfer_l3:nw18_dt14_transfer_tcp
  nw18_zenoh_transfer_l3:nw18_dt14_transfer_zenoh
  nw18_tcp_gov_l3:p3b_1_discovery_listed
  nw18_tcp_gov_l3:p3b_1_ungoverned_control_listed
  nw18_tcp_gov_l3:p3b_3_missing_cut
  nw18_tcp_gov_l3:p3b_4_destination
  nw18_tcp_gov_l3:p3b_5_6_transfer_binding
  nw18_tcp_gov_l3:p3b_7_early_listed
  nw18_zenoh_gov_l3:p3b_1_discovery_listed
  nw18_zenoh_gov_l3:p3b_1_discovery_router_peers
  nw18_zenoh_gov_l3:p3b_1_discovery_router_clients
  nw18_zenoh_gov_l3:p3b_1_ungoverned_control_listed
  nw18_zenoh_gov_l3:p3b_1_ungoverned_control_router_peers
  nw18_zenoh_gov_l3:p3b_1_ungoverned_control_router_clients
  nw18_zenoh_gov_l3:p3b_3_missing_cut
  nw18_zenoh_gov_l3:p3b_4_destination
  nw18_zenoh_gov_l3:p3b_5_6_transfer_binding
  nw18_zenoh_gov_l3:p3b_7_early_listed
  nw18_zenoh_gov_l3:p3b_7_early_router_clients
  nw18_witness_watch:watch
)
if on q_group; then
  if [ $lib_ok = 0 ]; then bad q_group "not run on M's library (check 2 did not pass): the tests need M's API"
  else
    binaries; why=""
    NORUN="nw18_witness_watch nw18_zenoh_gov_l3"
    run_tests "Q group" q "${QBINS[@]}" nw18_witness_watch nw18_zenoh_gov_l3
    NORUN=""
    # The Zenoh gov row beside the witness watch (its binary, run directly), in a scratch of its own.
    W=$OUT/watch; mkdir -p "$W/scratch"
    wbin=$(grep -oE 'Executable tests/nw18_witness_watch\.rs \([^)]+\)' "$OUT/q-build.log" | sed -E 's/.*\((.*)\)/\1/' | head -n 1)
    [ -x "$wbin" ] || { echo "SETUP: no nw18_witness_watch binary in $OUT/q-build.log"; exit 2; }
    env "${UNSET[@]}" NW18_WATCH_DIR=$W/scratch NW18_WATCH_OUT=$W/watch.out NW18_WATCH_STOP=$W/stop \
      nice -n 10 "$wbin" --ignored --exact watch --show-output > "$OUT/q-nw18_witness_watch.log" 2>&1 &
    wpid=$!; sleep 1
    DT14_SCRATCH=$W/scratch cargo_nodes test -j 2 --locked -p moirai-interp --features network --test nw18_zenoh_gov_l3 -- --test-threads=1 --show-output > "$OUT/q-nw18_zenoh_gov_l3.log" 2>&1
    echo "  nw18_zenoh_gov_l3 exit $?: $(grep -E '^test result' "$OUT/q-nw18_zenoh_gov_l3.log" | tail -n 1)"
    touch "$W/stop"; wait $wpid; echo "  nw18_witness_watch exit $?: $(grep -E '^test result' "$OUT/q-nw18_witness_watch.log" | tail -n 1)"
    f=$(grep -E 'CHECK( [^ ]+){1,2} FAIL( |$)|HARNESS ERROR' "$OUT/q-nw18_zenoh_gov_l3.log" | head -n 3 | cut -c1-200)
    [ -z "$f" ] || why+=" [nw18_zenoh_gov_l3: $f]"
    count_ok q "${Q_NAMES[@]}"
    ports=$(find "$W/scratch" -name '*.ports.json' ! -name 'router.*' | wc -l); lines=$(grep -c . "$W/watch.out" 2>/dev/null || echo 0)
    good=$(grep -c ' same=true WITNESS ' "$W/watch.out" 2>/dev/null || echo 0)
    [ "$ports" -ge 1 ] && [ "$lines" = "$ports" ] && [ "$good" = "$ports" ] \
      || why+=" watch: $ports processes started, $lines lines, $good witnessed under their principal: $(grep -v ' same=true WITNESS ' "$W/watch.out" 2>/dev/null | head -n 2 | cut -c1-250 | tr '\n' ' ');"
    if [ "${n:-0}" = ${#Q_NAMES[@]} ] && [ -z "$why" ]; then echo "PASS q_group ($n of ${#Q_NAMES[@]} tests ok, no CHECK FAIL; watch witnessed $good of $ports processes)"
    else bad q_group "${n:-0} of ${#Q_NAMES[@]} ok;$(echo "$why" | cut -c1-1200)"; fi
  fi
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN g0, names, builds: subset (the full run's)"
  echo "DT171_GATE subset fail=$fail"
  [ $fail = 0 ] && [ -z "$ONLY" ] && { echo "SUBSET PASS"; exit 3; }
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
      echo "PASS g0 (as NW.39 read it: http differs only by join refusals; $(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
    else bad g0 "exit $code; reread exit $rc; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
  fi
fi

# 7
if on names; then
  now=$OUT/g0/names/names.txt
  if [ ! -s "$now" ]; then bad names "no $now (check 6 did not run its names part)"
  else
    lost=$(sort -u "$now" | comm -23 <(sort -u "$NAMES") -)
    if [ -z "$lost" ]; then echo "PASS names ($(grep -c . "$NAMES") names ok at M all ok; $(grep -c . "$now") ok here)"
    else bad names "$(grep -c . <<<"$lost") names ok at M are not ok here: $(head -n 5 <<<"$lost" | tr '\n' ';' | cut -c1-600)"; fi
  fi
fi

# 8
if on builds; then
  why=""
  for args in "-p moirai-interp --features network --example model_node --example audit_replay" "-p moirai-router"; do
    RUSTUP_TOOLCHAIN=stable cargo_ build --release -j 2 --offline --locked $args > "$OUT/builds-release.log" 2>&1 \
      || why+=" [release $args: $(grep -E '^error' "$OUT/builds-release.log" | head -n 2 | tr '\n' ' ')]"
  done
  rm -rf "$CARGO_TARGET_DIR/release"
  if [ -z "$why" ]; then echo "PASS builds (the launcher's release model_node and audit_replay, moirai-router)"; else bad builds "$why"; fi
fi

echo "DT171_GATE full fail=$fail"
[ $fail = 0 ] && [ -z "$ONLY" ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
