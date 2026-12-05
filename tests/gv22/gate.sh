#!/usr/bin/env bash
# GV.22 gate (vault spec/items/GV.22.md): a signed model_node in Zenoh client mode obtains the governance
# operations it lacks from any reachable member, not only from the peer that relayed a held operation.
# Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject starts
#    "GV.22 oracle" (GV22_SPEC overrides), and no #[test] or #[cfg(test)] line added or removed in any other
#    .rs file since then.
#  1 change_set since af66cc0: only adapters/governed/src/**.rs, adapters/interp/src/**.rs,
#    moirai-interp/examples/model_node.rs, moirai-network/src/**.rs and tests/gv22/**.
#  2 fmt: rustfmt --check on the changed .rs files outside tests/.
#  3 nodes: tests/gv22/nodes.py on this HEAD's model_node, moirai-router and gov_bootstrap, in a network
#    namespace with only loopback: frontier_gap, relay_absent and late_approved PASS, "GV22 NODES OK", exit 0.
#  4 crates: cargo test of moirai-netstack-governed and moirai-netstack-interp, and moirai-interp's gv04_admission,
#    gv06_signed, gv09_log_bound, gv10_caps, gv11_transfer, gv11_rules and gv19_gate (network feature): exit 0,
#    no FAILED line.
#  5 lite_nodes: GV.04's tests/gv04/lite_nodes.py (TCP, lite, bootnode; hold_then_release is the relaying-peer
#    case): its 5 schedules PASS, "GV04 NODES OK".
#  6 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh read as NW.39 read it: exit 0 with GATE PASS,
#    or exit 1 whose only FAIL is http, with PASS oracle_unchanged, port_bytes, names, cluster, editor, and
#    tests/nw39/g0_reread.py exit 0. Its workspace log is $OUT/g0/names/workspace.log.
#  7 names (full run only): every name of tests/gv22/base-af66cc0-names.txt (G0's names.txt at af66cc0, from
#    NW.49's assessment) is in check 6's names.txt, the quarantined z2 aside (an INFO line).
# --subset runs 0 to 5 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The full run exits 0
# with GATE PASS only when 0 to 7 pass. Exit 1 when a check fails or is not run, 2 on a set-up error. GV22_ONLY
# (comma list of check names) runs those only and never passes (arms). GV22_CASES (comma list) is passed to
# nodes.py as --cases, which never passes either. Takes cargo.lock and nodes.lock itself, as do the gates it runs:
# never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/gv22
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=af66cc007002d21089b006073d97187c7a168c24
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV22_OUT:-$LOCKS/GV.22/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
T=$CARGO_TARGET_DIR/debug
OPS=tests/gv00/model-ops.json
OPS_SHA=05b2656365c69ce12f5d7071920709a3585fe42dedc0fe014a48bc1e6050b516
NAMES=$HERE/base-af66cc0-names.txt
NAMES_SHA=17c7f5bfd8f548dd6c9ecf64bbd9635a4d02be00ee7a3ae17d2aa69e0ab469d8
QUARANTINE=z2_three_nodes_converge_partition_heal_converge
CASES=(frontier_gap relay_absent late_approved)
SCHEDULES=(online_then_paused fresh_late_joiner late_joiner_with_history hold_then_release revoke_silent)
ONLY=${GV22_ONLY:-}
UNSET=(-u MOIRAI_TRANSPORT -u ZENOH_SCOUTING -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG -u BOOTNODE_URL -u PEERS -u RUST_LOG -u DASHBOARD_URL -u SESSION_ID -u ADVERTISE_ADDR -u RECONCILE_SECS -u MOIRAI_GOVERNANCE -u MOIRAI_GOVERNANCE_GENESIS -u MOIRAI_GOV_SEED)
cargo_() { env "${UNSET[@]}" flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
ns() { flock "$LOCKS/nodes.lock" timeout "$1" unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' "${@:2}"; }
fail=0
built=1
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: GV22_ONLY=$ONLY"; fail=1; return 1; }; }
picked() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]]; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
[ "$(sha256sum < "$OPS" | cut -c1-64)" = "$OPS_SHA" ] || { echo "SETUP: $OPS is not GV.00's pinned op script"; exit 2; }
[ "$(sha256sum < "$NAMES" | cut -c1-64)" = "$NAMES_SHA" ] || { echo "SETUP: $NAMES is not the pinned af66cc0 names"; exit 2; }
other=$(grep -lE 'moirai-lanes/' "$T"/deps/*.d 2>/dev/null | xargs -r grep -hoE '/[^ :]*moirai-lanes/[^ /]+/moirai-model-plane' | grep -vxF "$ROOT" | sort -u | head -n 3)
[ -z "$other" ] || { echo "SETUP: $CARGO_TARGET_DIR holds builds of $other: cargo clean -p those crates first"; exit 2; }
[ -z "${GV22_CASES:-}" ] || { [ -n "$ONLY" ] || ONLY=nodes; }
rm -rf "$OUT"; mkdir -p "$OUT/tmp" || exit 2
export TMPDIR=$OUT/tmp
git rev-parse HEAD > "$OUT/head.txt"
changes() { { git diff --name-only "$BASE" -- "$@"; git ls-files --others --exclude-standard -- "$@"; } | sort -u; }

# 0
if on oracle_unchanged; then
  SPEC=${GV22_SPEC:-$(git log -1 --format=%H --grep='^GV\.22 oracle')}
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no GV.22 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  stray=$(changes . | grep -vE '^(adapters/(governed|interp)/src/.+\.rs|moirai-interp/examples/model_node\.rs|moirai-network/src/.+\.rs|tests/gv22/.+)$')
  if [ -z "$stray" ]; then echo "PASS change_set ($(changes . | grep -c .) files since $BASE)"
  else bad change_set "outside the registered paths: $(echo $stray | head -c 600)"; fi
fi

# 2
if on fmt; then
  files=$(changes . | grep -E '\.rs$' | grep -vE '(^|/)tests/' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
  # shellcheck disable=SC2086
  out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
  if [ $code = 0 ]; then echo "PASS fmt ($(echo $files | wc -w) files)"; else bad fmt "$(head -n 3 <<<"$out")"; fi
fi

# the binaries of checks 3 and 5
if picked nodes || picked lite_nodes; then
  { cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
    && cargo_ build -j 2 --locked -p moirai-router --bin moirai-router \
    && cargo_ build -j 2 --locked -p moirai-bootnode --bin moirai-bootnode \
    && cargo_ build -j 2 --locked -p moirai-governance --example gov_bootstrap; } > "$OUT/build.log" 2>&1; built=$?
  sha256sum "$T/examples/model_node" "$T/moirai-router" "$T/moirai-bootnode" "$T/examples/gov_bootstrap" > "$OUT/binaries.sha256" 2>&1
  mkdir -p "$OUT/metamodels" && cp moirai-interp/tests/fixtures/json.metamodel.json "$OUT/metamodels/json.json" || exit 2
fi

# 3
if on nodes; then
  if [ "$built" != 0 ]; then bad nodes "a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6 | tr '\n' ' ')"
  else
    ns 900 python3 -I -B "$HERE/nodes.py" --out "$OUT/nodes" --node "$T/examples/model_node" --router "$T/moirai-router" \
      --bootstrap "$T/examples/gov_bootstrap" --mm "$OUT/metamodels" --ops "$OPS" ${GV22_CASES:+--cases "$GV22_CASES"} > "$OUT/nodes.log" 2>&1; code=$?
    grep -E '^GV22 ' "$OUT/nodes.log" | cut -c1-700 | sed 's/^/  /'
    missing=""; for c in "${CASES[@]}"; do grep -qE "^GV22 nodes $c PASS( |$)" "$OUT/nodes.log" || missing="$missing $c"; done
    if [ $code = 0 ] && [ -z "$missing" ] && grep -qx 'GV22 NODES OK' "$OUT/nodes.log"; then echo "PASS nodes (${#CASES[@]} cases)"
    else bad nodes "exit $code; not passed:$missing"; fi
  fi
fi

# 4
if on crates; then
  cargo_ test -j 2 --locked --no-fail-fast -p moirai-netstack-governed -p moirai-netstack-interp > "$OUT/crates.log" 2>&1; code=$?
  cargo_ test -j 2 --locked --no-fail-fast -p moirai-interp --features network --test gv04_admission --test gv06_signed --test gv09_log_bound \
    --test gv10_caps --test gv11_transfer --test gv11_rules --test gv19_gate -- --test-threads=1 > "$OUT/ports.log" 2>&1; ports=$?
  n=$(cat "$OUT/crates.log" "$OUT/ports.log" | grep -cE '^test .* \.\.\. ok$')
  failed=$(grep -hE '^test .* \.\.\. FAILED$|^error' "$OUT/crates.log" "$OUT/ports.log" | head -n 5 | cut -c1-200 | tr '\n' ' ')
  if [ $code = 0 ] && [ $ports = 0 ] && [ -z "$failed" ]; then echo "PASS crates ($n ok)"
  else bad crates "exits $code $ports; $failed"; fi
fi

# 5
if on lite_nodes; then
  if [ "$built" != 0 ]; then bad lite_nodes "a binary does not build"
  else
    ns 1500 python3 -I -B tests/gv04/lite_nodes.py --out "$OUT/lite" --node "$T/examples/model_node" --boot "$T/moirai-bootnode" \
      --bootstrap "$T/examples/gov_bootstrap" --mm "$OUT/metamodels" --ops "$OPS" > "$OUT/lite.log" 2>&1; code=$?
    missing=""; for s in "${SCHEDULES[@]}"; do grep -qx "GV04 nodes $s PASS" "$OUT/lite.log" || missing="$missing $s"; done
    if [ $code = 0 ] && [ -z "$missing" ] && grep -qx 'GV04 NODES OK' "$OUT/lite.log"; then echo "PASS lite_nodes (${#SCHEDULES[@]} schedules)"
    else bad lite_nodes "exit $code; not passed:$missing; $(grep -E '^GV04 nodes .* FAIL|SETUP' "$OUT/lite.log" | cut -c1-400 | head -n 3 | tr '\n' ' ')"; fi
  fi
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN g0, names: subset (the full run's)"
  echo "GV22_GATE subset fail=$fail"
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
      echo "PASS g0 (as at af66cc0: http differs only by join refusals; $(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
    else bad g0 "exit $code; reread exit $rc; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
  fi
fi

# 7
if on names; then
  now=$OUT/g0/names/names.txt
  if [ ! -s "$now" ]; then bad names "no $now (check 6 did not run its names part)"
  else
    lost=$(sort -u "$now" | comm -23 <(sort -u "$NAMES") -)
    q=$(grep -E " $QUARANTINE$" <<<"$lost"); lost=$(grep -vE " $QUARANTINE$" <<<"$lost")
    [ -n "$q" ] && echo "INFO names: quarantined $QUARANTINE not ok (not counted)"
    if [ -z "$lost" ]; then echo "PASS names ($(grep -c . "$NAMES") names ok at af66cc0 all ok; $(grep -c . "$now") ok here)"
    else bad names "$(grep -c . <<<"$lost") names ok at af66cc0 are not ok here: $(head -n 5 <<<"$lost" | tr '\n' ';' | cut -c1-600)"; fi
  fi
fi

echo "GV22_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
