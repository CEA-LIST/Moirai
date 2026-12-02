#!/usr/bin/env bash
# GV.06 gate (vault spec/items/GV.06.md, step S6 of plan D3): model_node under
# MOIRAI_GOVERNANCE=signed on the gov-crypto build (moirai-interp's feature gov-crypto). Checks,
# each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: tests/gv06, moirai-interp/tests/gv06_signed.rs and gv06_cost.rs as at the
#    last commit of this file (GV06_SPEC overrides), and their two [[test]] entries in
#    moirai-interp/Cargo.toml.
#  1 change_set: since f133dc5 only adapters/governed/** and adapters/interp/** outside their tests/,
#    moirai-interp/examples/model_node.rs, moirai-interp/Cargo.toml, moirai-governance/Cargo.toml,
#    moirai-governance/src/**.rs, moirai-governance/examples/gov_bootstrap.rs, Cargo.lock and this
#    oracle.
#  2 curve_crates: the default build's tree (model_node's, dev-dependencies included) has no
#    ed25519-dalek or curve25519-dalek; the gov-crypto build's has ed25519-dalek with "batch".
#  3 signed: moirai-interp's gv06_signed (--features network,gov-crypto), every name below ok, and
#    the malformed-signature test run alone uncaptured prints a refused line naming the signature.
#  4 modes: tests/gv06/modes.py, six cases, in a network namespace with only loopback.
#  5 nodes: tests/gv06/signed_nodes.py, GV.04's online_then_paused and revoke_silent as signed nodes.
#  6 cost: moirai-interp's gv06_cost (release, --ignored) under cargo.lock and nodes.lock with no
#    cargo, rustc, model_node or moirai-bootnode running (else NOT RUN, which fails); a fact, no bound.
#  7 gv04 (full run only): GV04_SPEC=188e5b8 bash tests/gv04/gate.sh --subset ends SUBSET PASS, or
#    exits 1 with PASS oracle_unchanged, admission, nodes and gv02_nodes and its only FAIL change_set
#    (GV.04's allowlist predates GV.05's oracle and this step's paths; check 1 rules the change set).
#  8 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh, exit 0 with GATE PASS.
# The gov-crypto build goes to its own target (GV06_SIGNED_TARGET, default <target>-signed); a
# gov-crypto build that fails fails checks 3 to 6. Writes $OUT/facts.json (cost facts, commits,
# binaries, commands). --subset runs 0 to 6 and ends "SUBSET PASS", exit 3, when they pass (the
# executor's proof). The full run exits 0 only when 0 to 8 pass. Exit 1 when a check fails (or, in
# the full run, is not run), 2 on a set-up error. Takes cargo.lock and nodes.lock itself, and runs
# GV.04's gate and G0 outside both: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/gv06
BASE=f133dc5
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV06_OUT:-$LOCKS/GV.06/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/GV.06/target}
TS=${GV06_SIGNED_TARGET:-$CARGO_TARGET_DIR-signed}
T=$CARGO_TARGET_DIR/debug S=$TS/debug
OPS=tests/gv00/model-ops.json
OPS_SHA=05b2656365c69ce12f5d7071920709a3585fe42dedc0fe014a48bc1e6050b516
ORACLE="$HERE moirai-interp/tests/gv06_signed.rs moirai-interp/tests/gv06_cost.rs"
NAMES=(gv06_signed_a_held_op_is_delivered_by_the_governance_arrival_alone gv06_signed_a_held_op_is_never_served_to_a_third_peer
  gv06_signed_six_delivery_orders_give_one_verdict_per_op gv06_signed_an_offline_admitted_member_pins_and_its_revoke_masks_it
  gv06_signed_model_logs_take_one_member_order_from_the_fold gv06_signed_a_non_member_local_write_is_refused_with_its_cause
  gv06_signed_an_adopt_over_a_pending_inbox_delivers_the_resent_op gv06_signed_a_fenced_hold_the_adopted_snapshot_covers_is_dropped
  gv06_g_ops_and_model_ops_are_signed_and_verified gv06_a_forged_revoke_is_not_applied_and_is_refused_with_its_cause
  gv06_a_forged_or_unsigned_model_op_is_refused_with_its_cause gv06_a_forged_op_in_a_batch_of_eight_is_refused_wherever_it_sits
  gv06_an_equivocation_voids_both_arms_and_is_shown gv06_a_malformed_signature_in_a_batch_refuses_that_event_alone
  gv06_an_unauthorized_g_op_is_refused_once_and_the_frame_goes_on gv06_a_non_admin_local_g_submit_is_refused_at_intake)
MALFORMED=gv06_a_malformed_signature_in_a_batch_refuses_that_event_alone
MODES=(signed_on_default lite_on_signed lite_genesis_on_signed signed_genesis_on_lite signed_starts lite_starts)
SCHEDULES=(online_then_paused revoke_silent)
COST=gv06_signed_receive_cost_is_recorded
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
scargo() { CARGO_TARGET_DIR=$TS cargo_ "$@"; }
ns() { flock "$LOCKS/nodes.lock" timeout "$1" unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' "${@:2}"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
[ "$(sha256sum < "$OPS" | cut -c1-64)" = "$OPS_SHA" ] || { echo "SETUP: $OPS is not GV.00's pinned op script"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"

# 0
SPEC=${GV06_SPEC:-$(git log -1 --format=%H -- "$HERE/gate.sh")}
# shellcheck disable=SC2086
changed=$( { git diff --name-only "$SPEC" -- $ORACLE; git ls-files --others --exclude-standard -- $ORACLE; } | sort -u)
entries=""; for t in gv06_signed gv06_cost; do
  grep -A1 -x "name = \"$t\"" moirai-interp/Cargo.toml | grep -qx 'required-features = \["network"\]' || entries="$entries $t"; done
if [ -n "$SPEC" ] && [ -z "$changed" ] && [ -z "$entries" ]; then echo "PASS oracle_unchanged ($SPEC)"
else bad oracle_unchanged "since ${SPEC:-no commit}: $(echo $changed | head -c 400); [[test]] entries missing:${entries:- none}"; fi

# 1
files=$( { git diff --name-only "$BASE" --; git ls-files --others --exclude-standard; } | sort -u)
outside=$( { grep -vE '^(adapters/(governed|interp)/.*|moirai-interp/examples/model_node\.rs|moirai-interp/Cargo\.toml|moirai-governance/(Cargo\.toml|src/.+\.rs|examples/gov_bootstrap\.rs)|Cargo\.lock|tests/gv06/.*|moirai-interp/tests/gv06_(signed|cost)\.rs)$' <<<"$files"; grep -E '^adapters/[^/]+/tests/' <<<"$files"; } | sort -u)
if [ -z "$outside" ]; then echo "PASS change_set ($(grep -c . <<<"$files") files since $BASE)"
else bad change_set "outside the registered paths: $(echo $outside | head -c 600)"; fi

# 2
cargo_ tree --locked -p moirai-interp --features network -e normal,build,dev --prefix none > "$OUT/tree-default.txt" 2>&1 \
  || { echo "SETUP: cargo tree of the default build: $(tail -n 3 "$OUT/tree-default.txt")"; exit 2; }
curve=$(grep -oE '^(ed25519-dalek|curve25519-dalek) v[^ ]+' "$OUT/tree-default.txt" | sort -u | tr '\n' ' ')
cargo_ tree --locked -p moirai-interp --features network,gov-crypto -e features -i ed25519-dalek > "$OUT/tree-signed.txt" 2>&1; code=$?
if [ -z "$curve" ] && [ $code = 0 ] && grep -q 'ed25519-dalek feature "batch"' "$OUT/tree-signed.txt"; then echo "PASS curve_crates (default: none; gov-crypto: ed25519-dalek with batch)"
else bad curve_crates "default build has: ${curve:-none}; gov-crypto tree exit $code: $(grep -m1 -E 'ed25519-dalek feature "batch"|^error' "$OUT/tree-signed.txt" || echo 'no batch feature on ed25519-dalek')"; fi

# builds
{ cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
  && cargo_ build -j 2 --locked -p moirai-bootnode --bin moirai-bootnode \
  && cargo_ build -j 2 --locked -p moirai-governance --example gov_bootstrap; } > "$OUT/build.log" 2>&1 \
  || { echo "SETUP: a default binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
{ scargo build -j 2 --locked -p moirai-interp --features network,gov-crypto --example model_node \
  && scargo build -j 2 --locked -p moirai-governance --features gov-crypto --example gov_bootstrap \
  && scargo test -j 2 --locked --release -p moirai-interp --features network,gov-crypto --test gv06_cost --no-run --message-format=json > "$OUT/cost-build.json"; } > "$OUT/signed-build.log" 2>&1
sb=$?
why_sb="the gov-crypto build fails: $(grep -E '^error' -A3 "$OUT/signed-build.log" | head -n 6 | cut -c1-200 | tr '\n' ' ')"
CBIN=$(grep -o '"executable":"[^"]*gv06_cost[^"]*"' "$OUT/cost-build.json" 2>/dev/null | tail -n 1 | cut -d'"' -f4)
{ sha256sum "$T/examples/model_node" "$T/moirai-bootnode" "$T/examples/gov_bootstrap"
  [ $sb = 0 ] && sha256sum "$S/examples/model_node" "$S/examples/gov_bootstrap" "$CBIN"; } > "$OUT/binaries.sha256" 2>&1
mkdir -p "$OUT/metamodels" && cp moirai-interp/tests/fixtures/json.metamodel.json "$OUT/metamodels/json.json" || exit 2

# 3
scargo test -j 2 --locked -p moirai-interp --features network,gov-crypto --test gv06_signed -- --test-threads=1 > "$OUT/signed.log" 2>&1; code=$?
notok=""; for n in "${NAMES[@]}"; do grep -qx "test $n ... ok" "$OUT/signed.log" || notok="$notok $n"; done
scargo test -j 2 --locked -p moirai-interp --features network,gov-crypto --test gv06_signed -- --exact "$MALFORMED" --nocapture > "$OUT/signed-stderr.log" 2>&1
grep -qiE 'refused an op from [0-9a-f]{64}: .*signature' "$OUT/signed-stderr.log" || notok="$notok stderr_line"
if [ $code = 0 ] && [ -z "$notok" ] && grep -q "test result: ok. ${#NAMES[@]} passed; 0 failed" "$OUT/signed.log"; then echo "PASS signed (${#NAMES[@]} tests, stderr line)"
else bad signed "exit $code; not ok:$notok; $(grep -E '^error|panicked at' -A2 "$OUT/signed.log" | grep -vE '^--$|note: run with' | head -n 12 | cut -c1-300 | tr '\n' ' ')"; fi

# 4, 5
if [ $sb = 0 ]; then
  ns 600 python3 -I -B "$HERE/modes.py" --out "$OUT/modes" --lite-node "$T/examples/model_node" --lite-bootstrap "$T/examples/gov_bootstrap" \
    --signed-node "$S/examples/model_node" --signed-bootstrap "$S/examples/gov_bootstrap" > "$OUT/modes.log" 2>&1; code=$?
  [ $code = 2 ] && { echo "SETUP: modes.py: $(grep -E 'SETUP|Error' "$OUT/modes.log" | head -n 3 | cut -c1-600)"; exit 2; }
  missing=""; for m in "${MODES[@]}"; do grep -qx "GV06 modes $m PASS" "$OUT/modes.log" || missing="$missing $m"; done
  if [ $code = 0 ] && [ -z "$missing" ] && grep -qx 'GV06 MODES OK' "$OUT/modes.log"; then echo "PASS modes (${#MODES[@]} cases)"
  else bad modes "exit $code; not passed:$missing; $(grep -E '^GV06 modes .* FAIL' "$OUT/modes.log" | cut -c1-400 | head -n 6 | tr '\n' ' ')"; fi
  ns 1200 python3 -I -B "$HERE/signed_nodes.py" --out "$OUT/nodes" --node "$S/examples/model_node" --boot "$T/moirai-bootnode" \
    --bootstrap "$S/examples/gov_bootstrap" --mm "$OUT/metamodels" --ops "$OPS" > "$OUT/nodes.log" 2>&1; code=$?
  [ $code = 2 ] && { echo "SETUP: signed_nodes.py: $(grep -E 'SETUP|Error' "$OUT/nodes.log" | head -n 3 | cut -c1-600)"; exit 2; }
  missing=""; for s in "${SCHEDULES[@]}"; do grep -qx "GV06 nodes $s PASS" "$OUT/nodes.log" || missing="$missing $s"; done
  if [ $code = 0 ] && [ -z "$missing" ] && grep -qx 'GV06 NODES OK' "$OUT/nodes.log"; then echo "PASS nodes (${#SCHEDULES[@]} schedules)"
  else bad nodes "exit $code; not passed:$missing; $(grep -E '^GV06 nodes .* FAIL' "$OUT/nodes.log" | cut -c1-500 | head -n 3 | tr '\n' ' ')"; fi
else
  bad modes "$why_sb"; bad nodes "$why_sb"
fi

# 6
if [ $sb = 0 ] && [ -x "$CBIN" ]; then
  flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" bash -c '
    busy=$(for p in cargo rustc model_node moirai-bootnode; do pgrep -x "$p" > /dev/null && printf "%s " "$p"; done)
    [ -z "$busy" ] || { echo "BUSY: $busy"; exit 9; }
    echo "uptime: $(uptime)"
    GV06_COST_OUT="$1" exec "$2" --ignored --exact "$3" --nocapture --test-threads=1' _ "$OUT/cost.json" "$CBIN" "$COST" > "$OUT/cost.log" 2>&1; code=$?
  shapes=$(python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); r=[(l["load"], s["batch"], s["median_ratio"]) for l in d["loads"] for s in l["shapes"] if isinstance(s.get("median_ratio"), (int, float))]; print(len(r), " ".join(f"{a}/{b}:{c:.3f}" for a, b, c in r))' "$OUT/cost.json" 2>/dev/null)
  if [ $code = 9 ]; then echo "NOT RUN cost: not quiet, $(grep '^BUSY' "$OUT/cost.log")"; fail=1
  elif [ $code = 0 ] && grep -q '^test result: ok. 1 passed; 0 failed' "$OUT/cost.log" && [ "${shapes%% *}" = 4 ]; then echo "PASS cost (signed/off median ratio, load/batch: ${shapes#* })"
  else bad cost "exit $code; facts: ${shapes:-none}; $(grep -E 'panicked|refused' "$OUT/cost.log" | head -n 3 | cut -c1-300 | tr '\n' ' ')"; fi
else bad cost "$why_sb"; fi

facts() {
  python3 -I - "$OUT" <<'PY'
import json, sys
from pathlib import Path
out = Path(sys.argv[1])
cost = json.loads((out / "cost.json").read_text()) if (out / "cost.json").is_file() else None
(out / "facts.json").write_text(json.dumps({
    "item": "GV.06", "registered_at": "2026-11-29T19:51:24+01:00", "commit": (out / "head.txt").read_text().strip(),
    "base": "f133dc5", "binaries": (out / "binaries.sha256").read_text().splitlines(), "cost": cost, "cost_bound": None,
    "method": "GV.05's: paired interleaved off/signed blocks of 2000 puts at the adapter, 9 pairs per shape, idle and with 11 busy threads; per pair signed p50 / off p50 of the receive time per op; the median over pairs",
    "commands": {"subset": "bash tests/gv06/gate.sh --subset", "full": "bash tests/gv06/gate.sh",
                 "cost": "GV06_COST_OUT=<file> <gv06_cost release test binary, --features network,gov-crypto> --ignored --exact gv06_signed_receive_cost_is_recorded --nocapture --test-threads=1"},
}, indent=2))
PY
}

# 7, 8
if [ $SUBSET = 1 ]; then
  echo "NOT RUN gv04, g0: subset (the full run's)"
  facts
  [ "$fail" = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi
GV04_SPEC=188e5b8 GV04_OUT="$OUT/gv04" bash tests/gv04/gate.sh --subset > "$OUT/gv04.log" 2>&1; code=$?
others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/gv04.log" | grep -vE '^FAIL change_set: |^NOT RUN g0: subset')
held=1; for c in oracle_unchanged admission nodes gv02_nodes; do grep -q "^PASS $c " "$OUT/gv04.log" || held=0; done
if { [ $code = 3 ] && grep -qx 'SUBSET PASS' "$OUT/gv04.log"; } || { [ $code = 1 ] && [ $held = 1 ] && [ -z "$others" ]; }; then
  echo "PASS gv04 ($(grep -E '^PASS' "$OUT/gv04.log" | cut -d' ' -f2 | tr '\n' ' '))"
else bad gv04 "exit $code; $(grep -E '^(FAIL|SETUP)' "$OUT/gv04.log" | head -n 4 | cut -c1-400 | tr '\n' ' ')"; fi
GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
else bad g0 "exit $code; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 6 | cut -c1-400)"; fi
facts
[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
