#!/usr/bin/env bash
# GV.04 gate (vault spec/items/GV.04.md): model_node under MOIRAI_GOVERNANCE=lite admits or holds
# every remote model op by the governance fold. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: tests/gv04 and moirai-interp/tests/gv04_admission.rs as at the last commit of
#    this file (GV04_SPEC overrides).
#  1 change_set: since b935757 only adapters/governed/**, adapters/interp/** (not its tests/gv00*),
#    moirai-interp/examples/model_node.rs, moirai-interp/Cargo.toml, Cargo.lock, the oracle change, and
#    of moirai-protocol only src/replica.rs (Replica::set_masked, Cam 2026-11-29).
#  2 admission: moirai-interp's gv04_admission (--features network), every name below ok.
#  3 nodes: tests/gv04/lite_nodes.py, its five schedules, in a network namespace with only loopback.
#  4 gv02_nodes: GV.02's tests/gv02/gov_nodes.py on the same binaries, GV02 NODES OK.
#  5 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh, exit 0 with GATE PASS.
# --subset runs 0 to 4 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof).
# The full run exits 0 only when 0 to 5 pass. Exit 1 when a check fails (or, in the full run, is
# not run), 2 on a set-up error. Takes cargo.lock and nodes.lock itself, and runs G0 outside both:
# never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/gv04
BASE=b935757
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV04_OUT:-$LOCKS/GV.04/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/GV.04/target}
T=$CARGO_TARGET_DIR/debug
OPS=tests/gv00/model-ops.json
OPS_SHA=05b2656365c69ce12f5d7071920709a3585fe42dedc0fe014a48bc1e6050b516
ORACLE="$HERE moirai-interp/tests/gv04_admission.rs"
NAMES=(gv04_a_held_op_is_delivered_by_the_governance_arrival_alone gv04_a_held_op_is_never_served_to_a_third_peer
  gv04_six_delivery_orders_give_one_verdict_per_op gv04_an_offline_admitted_member_pins_and_its_revoke_masks_it
  gv04_model_logs_take_one_member_order_from_the_fold gv04_a_non_member_local_write_is_refused_with_its_cause
  gv04_an_adopt_over_a_pending_inbox_delivers_the_resent_op gv04_a_fenced_hold_the_adopted_snapshot_covers_is_dropped
  gv04_an_unauthorized_op_received_twice_is_refused_once gv04_a_refusal_is_not_sticky_after_readmission)
SCHEDULES=(online_then_paused fresh_late_joiner late_joiner_with_history hold_then_release revoke_silent)
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
[ "$(sha256sum < "$OPS" | cut -c1-64)" = "$OPS_SHA" ] || { echo "SETUP: $OPS is not GV.00's pinned op script"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"

# 0
SPEC=${GV04_SPEC:-$(git log -1 --format=%H -- "$HERE/gate.sh")}
# shellcheck disable=SC2086
changed=$( { git diff --name-only "$SPEC" -- $ORACLE; git ls-files --others --exclude-standard -- $ORACLE; } | sort -u)
if [ -n "$SPEC" ] && [ -z "$changed" ]; then echo "PASS oracle_unchanged ($SPEC)"
else bad oracle_unchanged "since ${SPEC:-no commit}: $(echo $changed | head -c 400)"; fi

# 1
files=$( { git diff --name-only "$BASE" --; git ls-files --others --exclude-standard; } | sort -u)
outside=$( { grep -vE '^(adapters/governed/.*|adapters/interp/.*|moirai-interp/examples/model_node\.rs|moirai-interp/Cargo\.toml|Cargo\.lock|moirai-protocol/src/replica\.rs|moirai-interp/tests/gv04_admission\.rs|tests/gv04/.*)$' <<<"$files"; grep -E '^adapters/interp/tests/gv00' <<<"$files"; } | sort -u)
if [ -z "$outside" ]; then echo "PASS change_set ($(grep -c . <<<"$files") files since $BASE)"
else bad change_set "outside the registered paths: $(echo $outside | head -c 600)"; fi

# 2
cargo_ test -j 2 --locked -p moirai-interp --features network --test gv04_admission -- --test-threads=1 > "$OUT/admission.log" 2>&1; code=$?
notok=""; for n in "${NAMES[@]}"; do grep -qx "test $n ... ok" "$OUT/admission.log" || notok="$notok $n"; done
if [ $code = 0 ] && [ -z "$notok" ] && grep -q "test result: ok. ${#NAMES[@]} passed; 0 failed" "$OUT/admission.log"; then echo "PASS admission (${#NAMES[@]} tests)"
else bad admission "exit $code; not ok:$notok; $(grep -E '^error|panicked at' -A2 "$OUT/admission.log" | grep -vE '^--$|note: run with' | head -n 12 | cut -c1-300 | tr '\n' ' ')"; fi

# 3, 4
{ cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
  && cargo_ build -j 2 --locked -p moirai-bootnode --bin moirai-bootnode \
  && cargo_ build -j 2 --locked -p moirai-governance --example gov_bootstrap; } > "$OUT/build.log" 2>&1 \
  || { echo "SETUP: a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
sha256sum "$T/examples/model_node" "$T/moirai-bootnode" "$T/examples/gov_bootstrap" > "$OUT/binaries.sha256"
mkdir -p "$OUT/metamodels" && cp moirai-interp/tests/fixtures/json.metamodel.json "$OUT/metamodels/json.json" || exit 2
ns() { flock "$LOCKS/nodes.lock" timeout "$1" unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' "${@:2}"; }
ns 1500 python3 -I -B "$HERE/lite_nodes.py" --out "$OUT/nodes" --node "$T/examples/model_node" --boot "$T/moirai-bootnode" \
  --bootstrap "$T/examples/gov_bootstrap" --mm "$OUT/metamodels" --ops "$OPS" > "$OUT/nodes.log" 2>&1; code=$?
[ $code = 2 ] && { echo "SETUP: lite_nodes.py: $(grep -E 'SETUP|Error' "$OUT/nodes.log" | head -n 3 | cut -c1-600)"; exit 2; }
missing=""; for s in "${SCHEDULES[@]}"; do grep -qx "GV04 nodes $s PASS" "$OUT/nodes.log" || missing="$missing $s"; done
if [ $code = 0 ] && [ -z "$missing" ] && grep -qx 'GV04 NODES OK' "$OUT/nodes.log"; then echo "PASS nodes (${#SCHEDULES[@]} schedules)"
else bad nodes "exit $code; not passed:$missing; $(grep -E '^GV04 nodes .* FAIL' "$OUT/nodes.log" | cut -c1-500 | head -n 5 | tr '\n' ' ')"; fi
ns 900 python3 -I -B tests/gv02/gov_nodes.py --out "$OUT/gv02" --node "$T/examples/model_node" --boot "$T/moirai-bootnode" \
  --bootstrap "$T/examples/gov_bootstrap" > "$OUT/gv02.log" 2>&1; code=$?
[ $code = 2 ] && { echo "SETUP: gov_nodes.py: $(grep -E 'SETUP|Error' "$OUT/gv02.log" | head -n 3 | cut -c1-600)"; exit 2; }
if [ $code = 0 ] && grep -qx 'GV02 NODES OK' "$OUT/gv02.log"; then echo "PASS gv02_nodes ($(grep -cE '^GV02 .* PASS$' "$OUT/gv02.log") verdicts)"
else bad gv02_nodes "exit $code; $(grep -E '^GV02 .* FAIL' "$OUT/gv02.log" | cut -c1-400 | head -n 4 | tr '\n' ' ')"; fi

# 5
if [ $SUBSET = 1 ]; then
  echo "NOT RUN g0: subset (the full run's)"
  [ "$fail" = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi
GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
else bad g0 "exit $code; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 6 | cut -c1-400)"; fi
[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
