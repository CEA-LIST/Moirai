#!/usr/bin/env bash
# NW.49 gate (vault spec/items/NW.49.md): the PR line's state-answer behaviour (NW.42, NW.45, NW.47,
# NW.48) on the model store's netstack node. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject
#    starts "NW.49 oracle" (NW49_SPEC overrides), and no #[test] or #[cfg(test)] line added or
#    removed in any other .rs file since then.
#  1 change_set since af098a9: only moirai-netstack-node/src/**, moirai-netstack-testkit/src/** and
#    moirai-netstack/src/frame.rs, besides the files the oracle commits changed.
#  2 fmt: rustfmt --check on the changed .rs files of those paths.
#  3 items: every name of tests/nw49/item-names.txt ok in its target, and 0 failed in each target
#    it names (per group: nw42, nw45, nw47, nw48, mstore).
#  4 e2e: moirai-interp's nw49_unasked_state_l3 on this HEAD's model_node, in a network namespace
#    with only loopback: exit 0, the 4 checks PASS, "NW49 E2E OK", no E2E-SKIP.
#  5 netstack: cargo test of the eight netstack packages, no FAILED name but the registered baseline
#    failure nw32a_default_features_refuse_bootnode_url_and_dashboard_url_and_ignore_the_other_two
#    and the quarantined z2_three_nodes_converge_partition_heal_converge (an INFO line);
#    NW31I_ROUTER_BIN is this HEAD's moirai-netstack-router, as G0 sets it.
#  6 nw37: bash tests/nw37/gate.sh subset ends SUBSET PASS, or exits 1 with PASS fmt, race_first,
#    bootnode_restart, lone_first, nw35, nw34 and no FAIL but oracle_unchanged and change_set.
#  7 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh read as NW.39 read it: exit 0 with
#    GATE PASS, or exit 1 whose only FAIL is http, with PASS oracle_unchanged, port_bytes, names,
#    cluster, editor, and tests/nw39/g0_reread.py exit 0.
#  8 names (full run only): every name of tests/nw49/base-af098a9-names.txt (G0's names.txt at
#    af098a9) is in check 7's names.txt, z2 (quarantined, INFO) aside.
# --subset runs 0 to 6 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The full
# run exits 0 with GATE PASS only when 0 to 8 pass. Exit 1 when a check fails or is not run, 2 on a
# set-up error. NW49_ONLY (comma list of check names) runs those only and never passes (red proofs
# and arms). Takes cargo.lock and nodes.lock itself, as do the gates it runs: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/nw49
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=af098a96ed49f16630cd7c6a42683c86c3040f26
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${NW49_OUT:-$LOCKS/NW.49/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
T=$CARGO_TARGET_DIR/debug
NAMES=$HERE/base-af098a9-names.txt
NAMES_SHA=fe7ad53a4ca6c5c2a59f32a30a23930d12d5f0a5cbb82cc0566be9765bfeb7ef
ITEMS=$HERE/item-names.txt
QUARANTINE=z2_three_nodes_converge_partition_heal_converge
BASELINE_FAIL=nw32a_default_features_refuse_bootnode_url_and_dashboard_url_and_ignore_the_other_two
UNSET=(-u MOIRAI_TRANSPORT -u ZENOH_SCOUTING -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG -u BOOTNODE_URL -u PEERS -u RUST_LOG -u DASHBOARD_URL -u SESSION_ID -u ADVERTISE_ADDR -u RECONCILE_SECS -u MOIRAI_GOVERNANCE -u MOIRAI_GOVERNANCE_GENESIS -u MOIRAI_GOV_SEED)
ONLY=${NW49_ONLY:-}
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
cargo_nodes() { env "${UNSET[@]}" flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
ns() { flock "$LOCKS/nodes.lock" timeout "$1" unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' "${@:2}"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: NW49_ONLY=$ONLY"; fail=1; return 1; }; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
[ "$(sha256sum < "$NAMES" | cut -c1-64)" = "$NAMES_SHA" ] || { echo "SETUP: $NAMES is not the pinned af098a9 names"; exit 2; }
[ -s "$ITEMS" ] || { echo "SETUP: no $ITEMS"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT/tmp" || exit 2
export TMPDIR=$OUT/tmp
git rev-parse HEAD > "$OUT/head.txt"
changes() { { git diff --name-only "$BASE" -- "$@"; git ls-files --others --exclude-standard -- "$@"; } | sort -u; }
SPEC=${NW49_SPEC:-$(git log -1 --format=%H --grep='^NW\.49 oracle' -- "$HERE")}

# 0
if on oracle_unchanged; then
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no NW.49 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  oracle=$([ -n "$SPEC" ] && git diff --name-only "$BASE" "$SPEC")
  stray=$(changes . | grep -vxE 'moirai-netstack-(node|testkit)/src/.+|moirai-netstack/src/frame\.rs' | grep -vxF -f <(printf '%s\n' $oracle "$ITEMS" | grep .))
  if [ -z "$stray" ]; then echo "PASS change_set ($(changes moirai-netstack-node/src moirai-netstack-testkit/src moirai-netstack/src | grep -c .) files under the netstack src since ${BASE:0:7})"
  else bad change_set "outside the registered paths: $(echo $stray | head -c 600)"; fi
fi

# 2
if on fmt; then
  files=$(changes moirai-netstack-node/src moirai-netstack-testkit/src moirai-netstack/src/frame.rs | grep -E '\.rs$' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
  out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
  if [ $code = 0 ]; then echo "PASS fmt ($(echo $files | wc -w) files)"; else bad fmt "$(head -n 3 <<<"$out")"; fi
fi

# 3: item-names.txt lines are "<group> <package> <target> <test name>".
if on items; then
  : > "$OUT/items.status"
  for pkg in $(grep -v '^#' "$ITEMS" | awk '{print $2}' | sort -u); do
    targets=$(grep -v '^#' "$ITEMS" | awk -v p="$pkg" '$2==p {print "--test " $3}' | sort -u)
    cargo_nodes test -j 2 --locked --no-fail-fast -p "$pkg" $targets -- --test-threads=1 > "$OUT/items-$pkg.log" 2>&1
    echo "$pkg $?" >> "$OUT/items.status"
  done
  miss=""; summary=""
  for g in $(grep -v '^#' "$ITEMS" | awk '{print $1}' | sort -u); do
    n=0; okn=0
    while read -r grp pkg target name; do
      n=$((n+1))
      if grep -qx "test $name ... ok" "$OUT/items-$pkg.log"; then okn=$((okn+1)); else miss="$miss $grp:$name"; fi
    done < <(grep -v '^#' "$ITEMS" | awk -v g="$g" '$1==g')
    summary="$summary $g $okn/$n,"
  done
  failed=$(cat "$OUT"/items-*.log | grep -E '^test .* \.\.\. FAILED$' | grep -vc " $QUARANTINE ")
  builderr=$(grep -lE '^error: could not compile' "$OUT"/items-*.log | sed 's#.*/items-##; s#\.log##' | tr '\n' ' ')
  if [ -z "$miss" ] && [ "$failed" = 0 ] && [ -z "$builderr" ]; then echo "PASS items ($summary 0 failed)"
  else bad items "$summary $failed failed; not built: ${builderr:-none}; not ok:$(echo $miss | head -c 700)"; fi
fi

# 4
if on e2e; then
  { cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
    && cargo_ test -j 2 --locked --no-run -p moirai-interp --features network --test nw49_unasked_state_l3; } > "$OUT/e2e-build.log" 2>&1 \
    || { echo "SETUP: the e2e does not build: $(grep -E '^error' -A3 "$OUT/e2e-build.log" | head -n 6)"; exit 2; }
  bin=$(grep -oE 'Executable tests/nw49_unasked_state_l3\.rs \(([^)]+)\)' "$OUT/e2e-build.log" | sed -E 's/.*\((.*)\)/\1/' | tail -n 1)
  [ -x "$bin" ] || { echo "SETUP: no nw49 test binary in $OUT/e2e-build.log"; exit 2; }
  sha256sum "$T/examples/model_node" "$bin" > "$OUT/binaries.sha256"
  ns 300 env "${UNSET[@]}" MOIRAI_E2E_INTERP_NODE_BIN="$T/examples/model_node" "$bin" --test-threads=1 --nocapture > "$OUT/e2e.log" 2>&1; code=$?
  grep -oE 'NW49 E2E CHECK .*' "$OUT/e2e.log" | cut -c1-400 | sed 's/^/  /'
  passed=$(grep -oE 'NW49 E2E CHECK (refused|not_adopted|joined|writes) PASS' "$OUT/e2e.log" | sort -u | grep -c .)
  if [ $code = 0 ] && [ "$passed" = 4 ] && grep -qx 'NW49 E2E OK' "$OUT/e2e.log" && ! grep -q 'E2E-SKIP' "$OUT/e2e.log"; then echo "PASS e2e (4 of 4 checks; model_node $(cut -c1-12 < "$OUT/binaries.sha256" | head -n 1))"
  else bad e2e "exit $code, $passed of 4 checks PASS: $(grep -oE 'NW49 E2E CHECK [a-z_]+ FAIL|HARNESS ERROR.*|E2E-SKIP.*' "$OUT/e2e.log" | tr '\n' ' ' | head -c 400)"; fi
fi

# 5
if on netstack; then
  cargo_ build -j 2 --locked -p moirai-netstack-router > "$OUT/router-build.log" 2>&1 && [ -x "$T/moirai-netstack-router" ] \
    || { echo "SETUP: moirai-netstack-router does not build: $(grep -E '^error' -A3 "$OUT/router-build.log" | head -n 6)"; exit 2; }
  export NW31I_ROUTER_BIN=$T/moirai-netstack-router
  : > "$OUT/netstack.log"; unbuilt=""
  for p in moirai-netstack moirai-netstack-node moirai-netstack-testkit moirai-netstack-crdt moirai-netstack-interp moirai-netstack-transport moirai-netstack-http moirai-netstack-start; do
    cargo_nodes test -j 2 --locked --no-fail-fast -p "$p" -- --test-threads=1 > "$OUT/netstack-$p.log" 2>&1
    grep -qE '^error: could not compile' "$OUT/netstack-$p.log" && unbuilt="$unbuilt $p"
    cat "$OUT/netstack-$p.log" >> "$OUT/netstack.log"
  done
  okn=$(grep -cE '^test .* \.\.\. ok$' "$OUT/netstack.log")
  others=$(grep -E '^test .* \.\.\. FAILED$' "$OUT/netstack.log" | cut -d' ' -f2 | grep -vxE "$BASELINE_FAIL|$QUARANTINE")
  grep -qx "test $QUARANTINE ... FAILED" "$OUT/netstack.log" && echo "INFO netstack: quarantined $QUARANTINE FAILED (not counted)"
  if [ -z "$others" ] && [ -z "$unbuilt" ]; then echo "PASS netstack ($okn ok; no FAILED but the registered $BASELINE_FAIL)"
  else bad netstack "$okn ok; not built:${unbuilt:- none}; FAILED: $(echo $others | head -c 600)"; fi
fi

# A sub-gate passes on exit 3 with SUBSET PASS, or exit 1 with every named check PASS and no
# FAIL, SETUP or NOT RUN line but the allowed FAIL names and "NOT RUN ...: subset ...".
sub() { # name log code allowed-fail-regex check...
  local name=$1 log=$2 code=$3 allow=$4 held=1 c others; shift 4
  for c in "$@"; do grep -qE "^PASS $c( |$)" "$log" || held=0; done
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | grep -vE "^FAIL ($allow)(:|$)|^NOT RUN [^:]*: subset")
  if { [ "$code" = 3 ] && grep -qx 'SUBSET PASS' "$log"; } || { [ "$code" = 1 ] && [ $held = 1 ] && [ -z "$others" ]; }; then
    echo "PASS $name ($(grep -E '^PASS' "$log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad "$name" "exit $code; $(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
}

# 6
if on nw37; then
  NW37_SCRATCH="$OUT/nw37" bash tests/nw37/gate.sh subset > "$OUT/nw37.log" 2>&1; code=$?
  grep -E '^  NW37 [a-z_]+ (PASS|FAIL) [0-9]+/[0-9]+$' "$OUT/nw37.log"
  sub nw37 "$OUT/nw37.log" $code 'oracle_unchanged|change_set' fmt race_first bootnode_restart lone_first nw35 nw34
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN g0, names: subset (the full run's)"
  echo "NW49_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 7
if on g0; then
  GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
  if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else
    held=1; for c in oracle_unchanged port_bytes names cluster editor; do grep -qE "^PASS $c( |$)" "$OUT/g0.log" || held=0; done
    others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/g0.log" | grep -vE '^FAIL http:|^NOT RUN cost:')
    python3 -I -B tests/nw39/g0_reread.py "$OUT/g0" > "$OUT/g0_reread.log" 2>&1; rc=$?
    sed 's/^/  /' "$OUT/g0_reread.log"
    if [ $code = 1 ] && [ $held = 1 ] && [ -z "$others" ] && [ $rc = 0 ]; then
      echo "PASS g0 (as at af098a9: http differs only by join refusals; $(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
    else bad g0 "exit $code; reread exit $rc; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
  fi
fi

# 8
if on names; then
  now=$OUT/g0/names/names.txt
  if [ ! -s "$now" ]; then bad names "no $now (check 7 did not run its names part)"
  else
    lost=$(sort -u "$now" | comm -23 <(sort -u "$NAMES") -)
    q=$(grep -E "^nw31f_node .* $QUARANTINE$" <<<"$lost"); lost=$(grep -vE "^nw31f_node .* $QUARANTINE$" <<<"$lost")
    [ -n "$q" ] && echo "INFO names: quarantined $QUARANTINE not ok (not counted)"
    if [ -z "$lost" ]; then echo "PASS names ($(grep -c . "$NAMES") names ok at af098a9 all ok; $(grep -c . "$now") ok here)"
    else bad names "$(grep -c . <<<"$lost") names ok at af098a9 are not ok here: $(head -n 5 <<<"$lost" | tr '\n' ';' | cut -c1-600)"; fi
  fi
fi

echo "NW49_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
