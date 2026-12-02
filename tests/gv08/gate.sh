#!/usr/bin/env bash
# GV.08 gate (vault spec/items/GV.08.md): one default build of model_node (and of gov_bootstrap)
# runs MOIRAI_GOVERNANCE=off, lite or signed, chosen at runtime (Cam 2026-11-30). Checks, each PASS,
# FAIL or NOT RUN:
#  0 oracle_unchanged: tests/gv00 to tests/gv08 and the Rust oracles this gate reads, as at the last
#    commit of this file (GV08_SPEC overrides).
#  1 change_set: since 7e61a07 only adapters/governed/** and adapters/interp/** outside their tests/,
#    moirai-interp/{Cargo.toml,examples/model_node.rs}, moirai-governance/{Cargo.toml,src/**.rs,
#    examples/gov_bootstrap.rs}, Cargo.lock and tests/gv08.
#  2 one_binary: the default builds (model_node: -p moirai-interp --features network --example
#    model_node; -p moirai-governance --example gov_bootstrap; no other feature) are the only
#    binaries every later check runs; the default tree has ed25519-dalek with "batch" (GV.06's
#    curve_crates and GV.01's lite_tree, re-ruled); gov_bootstrap mints lite with no --mode or
#    --mode lite (founder id "a"), signed with --mode signed (a 64-hex key id), and refuses --mode
#    bogus.
#  3 signed: GV.06's gv06_signed on the default build (--features network only), its 16 names ok
#    and its malformed-signature stderr line; GV.06's signed_nodes.py (both schedules) on the default
#    model_node with the default gov_bootstrap under --mode signed.
#  4 modes: tests/gv08/modes.py, twelve cases, in a network namespace with only loopback.
#  5 fail_closed: tests/gv08/fail_closed.py, five cases, in a network namespace with only loopback.
#  6 governance_lib: cargo test -p moirai-governance --no-default-features: every name of
#    tests/gv01/base-eab1c73-lite-names.txt ok as GV.01's lite_suite reads it, nothing FAILED, and
#    that tree has no ed25519-dalek, curve25519-dalek or getrandom (the lite library stays).
#  7 lite: GV04_SPEC=188e5b8 bash tests/gv04/gate.sh --subset on this target ends SUBSET PASS, or
#    exits 1 with PASS oracle_unchanged, admission, nodes, gv02_nodes and its only FAIL change_set;
#    gv02_nodes also counts when GV.02's gv02.log has 10 PASS verdicts and its one FAIL is config
#    signed_without_gov_crypto (retired, orchestrator ruling of GV.08 round 2: no build lacks gov-crypto;
#    modes' lite_genesis_on_signed_no_seed covers that configuration);
#    its model_node and gov_bootstrap are this gate's (sha256).
#  8 gv07 (full run only): GV07_SPEC=44e963c bash tests/gv07/gate.sh --subset on this target, the
#    same reading (PASS oracle_unchanged, second_genesis, nodes, readout, editor_lite; only FAIL
#    change_set), same binaries.
#  9 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh on this target, exit 0 with GATE
#    PASS, its model_node this gate's.
# 10 facts (full run only): clean builds of model_node (debug and release, -j 2) at 7e61a07 and at
#    HEAD from git archive, wall time and size; moirai-interp's gv05_cost (release, --ignored,
#    GV.05's method) under cargo.lock and nodes.lock with no cargo, rustc, model_node or
#    moirai-bootnode running (else NOT RUN, which fails). Facts, no bound; $OUT/facts.json.
# --subset runs 0 to 7 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The
# full run exits 0 only when 0 to 10 pass. Exit 1 when a check fails (or, in the full run, is not
# run), 2 on a set-up error. Takes cargo.lock and nodes.lock itself, and runs GV.04's and GV.07's
# gates and G0 outside both: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/gv08
BASE=7e61a07
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV08_OUT:-$LOCKS/GV.08/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/GV.08/target}
T=$CARGO_TARGET_DIR/debug
OPS=tests/gv00/model-ops.json
OPS_SHA=05b2656365c69ce12f5d7071920709a3585fe42dedc0fe014a48bc1e6050b516
ORACLE="tests/gv00 tests/gv01 tests/gv02 tests/gv04 tests/gv05 tests/gv06 tests/gv07 $HERE adapters/interp/tests/gv00_port_bytes.rs adapters/interp/tests/gv00 moirai-interp/tests/gv04_admission.rs moirai-interp/tests/gv05_cost.rs moirai-interp/tests/gv06_signed.rs moirai-governance/tests/gv07_second_genesis.rs"
NAMES=(gv06_signed_a_held_op_is_delivered_by_the_governance_arrival_alone gv06_signed_a_held_op_is_never_served_to_a_third_peer
  gv06_signed_six_delivery_orders_give_one_verdict_per_op gv06_signed_an_offline_admitted_member_pins_and_its_revoke_masks_it
  gv06_signed_model_logs_take_one_member_order_from_the_fold gv06_signed_a_non_member_local_write_is_refused_with_its_cause
  gv06_signed_an_adopt_over_a_pending_inbox_delivers_the_resent_op gv06_signed_a_fenced_hold_the_adopted_snapshot_covers_is_dropped
  gv06_g_ops_and_model_ops_are_signed_and_verified gv06_a_forged_revoke_is_not_applied_and_is_refused_with_its_cause
  gv06_a_forged_or_unsigned_model_op_is_refused_with_its_cause gv06_a_forged_op_in_a_batch_of_eight_is_refused_wherever_it_sits
  gv06_an_equivocation_voids_both_arms_and_is_shown gv06_a_malformed_signature_in_a_batch_refuses_that_event_alone
  gv06_an_unauthorized_g_op_is_refused_once_and_the_frame_goes_on gv06_a_non_admin_local_g_submit_is_refused_at_intake)
MALFORMED=gv06_a_malformed_signature_in_a_batch_refuses_that_event_alone
MODES=(off_starts off_genesis unknown_mode lite_starts lite_with_seed signed_starts signed_genesis_on_lite lite_genesis_on_signed
  signed_no_seed signed_empty_seed signed_wrong_id lite_genesis_on_signed_no_seed)
CASES=(signed_emits_signed signed_refuses_unsigned_model signed_refuses_unsigned_g lite_emits_unsigned lite_refuses_signed_g)
SCHEDULES=(online_then_paused revoke_silent)
COST=gv05_lite_receive_cost_within_the_registered_bound
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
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
SPEC=${GV08_SPEC:-$(git log -1 --format=%H -- "$HERE/gate.sh")}
# shellcheck disable=SC2086
changed=$( { git diff --name-only "$SPEC" -- $ORACLE; git ls-files --others --exclude-standard -- $ORACLE; } | sort -u)
if [ -n "$SPEC" ] && [ -z "$changed" ]; then echo "PASS oracle_unchanged ($SPEC)"
else bad oracle_unchanged "since ${SPEC:-no commit}: $(echo $changed | head -c 400)"; fi

# 1
files=$( { git diff --name-only "$BASE" --; git ls-files --others --exclude-standard; } | sort -u)
outside=$( { grep -vE '^(adapters/(governed|interp)/.*|moirai-interp/(Cargo\.toml|examples/model_node\.rs)|moirai-governance/(Cargo\.toml|src/.+\.rs|examples/gov_bootstrap\.rs)|Cargo\.lock|tests/gv08/.*)$' <<<"$files"; grep -E '^adapters/[^/]+/tests/' <<<"$files"; } | sort -u)
if [ -z "$outside" ]; then echo "PASS change_set ($(grep -c . <<<"$files") files since $BASE)"
else bad change_set "outside the registered paths: $(echo $outside | head -c 600)"; fi

# builds: the one default build; nothing below builds model_node or gov_bootstrap otherwise
{ cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
  && cargo_ build -j 2 --locked -p moirai-bootnode --bin moirai-bootnode \
  && cargo_ build -j 2 --locked -p moirai-governance --example gov_bootstrap; } > "$OUT/build.log" 2>&1 \
  || { echo "SETUP: a default binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
NODE=$T/examples/model_node BOOT=$T/examples/gov_bootstrap
sha256sum "$NODE" "$T/moirai-bootnode" "$BOOT" > "$OUT/binaries.sha256"
mkdir -p "$OUT/metamodels" && cp moirai-interp/tests/fixtures/json.metamodel.json "$OUT/metamodels/json.json" || exit 2
# GV.06's signed_nodes.py calls its --bootstrap with no mode flag: this wrapper adds --mode signed.
printf '#!/bin/sh\nexec %q --mode signed "$@"\n' "$BOOT" > "$OUT/gov_bootstrap-signed" && chmod +x "$OUT/gov_bootstrap-signed" || exit 2
same() { # $1 another gate's binaries.sha256: its model_node (and gov_bootstrap when listed) are ours
  local f=$1 x ok=1
  for x in examples/model_node examples/gov_bootstrap; do
    grep -q "/$x\$" "$f" 2>/dev/null || { [ $x = examples/model_node ] && ok=0; continue; }
    [ "$(grep "/$x\$" "$f" | cut -c1-64)" = "$(grep "/$x\$" "$OUT/binaries.sha256" | cut -c1-64)" ] || ok=0
  done; [ $ok = 1 ]; }

# 2
why=""
cargo_ tree --locked -p moirai-interp --features network -e features -i ed25519-dalek > "$OUT/tree-default.txt" 2>&1
grep -q 'ed25519-dalek feature "batch"' "$OUT/tree-default.txt" || why="$why [default tree: no ed25519-dalek with batch: $(head -n 2 "$OUT/tree-default.txt" | cut -c1-200)]"
mintid() { "$BOOT" "$@" --label gv08 --founder a 2> "$OUT/mint.err" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["founder"])' 2>/dev/null; }
for m in "" "--mode lite"; do
  # shellcheck disable=SC2086
  id=$(mintid $m); [ "$id" = a ] || why="$why [gov_bootstrap ${m:-(no mode)}: founder '$id', not a; $(head -c 200 "$OUT/mint.err")]"
done
id=$(mintid --mode signed); [[ "$id" =~ ^[0-9a-f]{64}$ ]] || why="$why [gov_bootstrap --mode signed: founder '$id', not a 64-hex key id; $(head -c 200 "$OUT/mint.err")]"
"$BOOT" --mode bogus --label gv08 --founder a > /dev/null 2>&1 && why="$why [gov_bootstrap --mode bogus exited 0]"
if [ -z "$why" ]; then echo "PASS one_binary (model_node $(cut -c1-12 < "$OUT/binaries.sha256" | head -n 1); default tree has ed25519-dalek with batch; gov_bootstrap lite, signed, bogus refused)"
else bad one_binary "$why"; fi

# 3
why=""
cargo_ test -j 2 --locked -p moirai-interp --features network --test gv06_signed -- --test-threads=1 > "$OUT/signed.log" 2>&1; code=$?
notok=""; for n in "${NAMES[@]}"; do grep -qx "test $n ... ok" "$OUT/signed.log" || notok="$notok $n"; done
grep -q "test result: ok. ${#NAMES[@]} passed; 0 failed" "$OUT/signed.log" && [ $code = 0 ] && [ -z "$notok" ] \
  || why="$why [gv06_signed exit $code, $(grep -m1 '^test result' "$OUT/signed.log"); not ok: $(echo $notok | wc -w) of ${#NAMES[@]}; $(grep -E '^error|panicked at' -A2 "$OUT/signed.log" | grep -vE '^--$|note: run with' | head -n 6 | cut -c1-300 | tr '\n' ' ')]"
cargo_ test -j 2 --locked -p moirai-interp --features network --test gv06_signed -- --exact "$MALFORMED" --nocapture > "$OUT/signed-stderr.log" 2>&1
grep -qiE 'refused an op from [0-9a-f]{64}: .*signature' "$OUT/signed-stderr.log" || why="$why [no refused line naming the signature]"
ns 1200 python3 -I -B tests/gv06/signed_nodes.py --out "$OUT/nodes" --node "$NODE" --boot "$T/moirai-bootnode" \
  --bootstrap "$OUT/gov_bootstrap-signed" --mm "$OUT/metamodels" --ops "$OPS" > "$OUT/nodes.log" 2>&1; code=$?
missing=""; for s in "${SCHEDULES[@]}"; do grep -qx "GV06 nodes $s PASS" "$OUT/nodes.log" || missing="$missing $s"; done
{ [ $code = 0 ] && [ -z "$missing" ] && grep -qx 'GV06 NODES OK' "$OUT/nodes.log"; } \
  || why="$why [signed_nodes exit $code, not passed:$missing; $(grep -E '^GV06 (nodes .* FAIL|setup)' "$OUT/nodes.log" | cut -c1-300 | head -n 2 | tr '\n' ' ')]"
if [ -z "$why" ]; then echo "PASS signed (${#NAMES[@]} tests, stderr line, ${#SCHEDULES[@]} schedules)"; else bad signed "$why"; fi

# 4
ns 900 python3 -I -B "$HERE/modes.py" --out "$OUT/modes" --node "$NODE" --bootstrap "$BOOT" > "$OUT/modes.log" 2>&1; code=$?
[ $code = 2 ] && { echo "SETUP: modes.py: $(grep -E 'SETUP|Error' "$OUT/modes.log" | head -n 3 | cut -c1-600)"; exit 2; }
missing=""; for m in "${MODES[@]}"; do grep -qx "GV08 modes $m PASS" "$OUT/modes.log" || missing="$missing $m"; done
if [ $code = 0 ] && [ -z "$missing" ] && grep -qx 'GV08 MODES OK' "$OUT/modes.log"; then echo "PASS modes (${#MODES[@]} cases)"
else bad modes "exit $code; not passed:$missing; $(grep -E '^GV08 modes .* FAIL' "$OUT/modes.log" | cut -c1-300 | head -n 4 | tr '\n' ' ')"; fi

# 5
ns 900 python3 -I -B "$HERE/fail_closed.py" --out "$OUT/fail_closed" --node "$NODE" --bootstrap "$BOOT" \
  --mm "$OUT/metamodels" --ops "$OPS" > "$OUT/fail_closed.log" 2>&1; code=$?
[ $code = 2 ] && { echo "SETUP: fail_closed.py: $(grep -E 'SETUP|Error' "$OUT/fail_closed.log" | head -n 3 | cut -c1-600)"; exit 2; }
missing=""; for c in "${CASES[@]}"; do grep -qx "GV08 fail_closed $c PASS" "$OUT/fail_closed.log" || missing="$missing $c"; done
if [ $code = 0 ] && [ -z "$missing" ] && grep -qx 'GV08 FAIL_CLOSED OK' "$OUT/fail_closed.log"; then echo "PASS fail_closed (${#CASES[@]} cases)"
else bad fail_closed "exit $code; not passed:$missing; $(grep -E '^GV08 fail_closed .* FAIL' "$OUT/fail_closed.log" | cut -c1-300 | head -n 4 | tr '\n' ' ')"; fi

# 6
why=""
cargo_ test -j 2 --locked -p moirai-governance --no-default-features > "$OUT/lib.log" 2>&1; code=$?
grep -E '^test .* \.\.\. ' "$OUT/lib.log" | sed -E 's/^test (.*) \.\.\. (ok|ignored|FAILED).*/\1 \2/' | sort -u > "$OUT/lib-names.txt"
lost=""
while read -r name st; do
  got=$(awk -v n="$name" '$1 == n {print $2}' "$OUT/lib-names.txt")
  [ "$got" = ok ] || { [ "$st" = ignored ] && [ "$got" = ignored ]; } || lost="$lost $name(${got:-absent})"
done < tests/gv01/base-eab1c73-lite-names.txt
failed=$(grep -c ' FAILED$' "$OUT/lib-names.txt")
{ [ $code = 0 ] && [ -z "$lost" ] && [ "$failed" = 0 ]; } || why="$why [exit $code; $failed FAILED; $(echo $lost | wc -w) GV.01 names not ok: $(echo $lost | head -c 400)]"
cargo_ tree --locked -p moirai-governance --no-default-features -e normal,build --prefix none > "$OUT/lib-tree.txt" 2>&1 || why="$why [cargo tree: $(tail -n 2 "$OUT/lib-tree.txt" | cut -c1-200)]"
hit=$(grep -oE '^(ed25519-dalek|curve25519-dalek|getrandom) v[^ ]+' "$OUT/lib-tree.txt" | sort -u)
[ -z "$hit" ] || why="$why [--no-default-features pulls: $(echo $hit)]"
if [ -z "$why" ]; then echo "PASS governance_lib ($(wc -l < tests/gv01/base-eab1c73-lite-names.txt) GV.01 names; $(grep -c ' ok$' "$OUT/lib-names.txt") ok; no curve crate)"
else bad governance_lib "$why"; fi

# 7, 8: another gate on this target, change_set its only allowed FAIL, our binaries
retired() { # GV.02's signed_without_gov_crypto its gv02.log's only FAIL, the other 10 verdicts PASS
  [ "$(grep -cE '^GV02 .* PASS$' "$1/gv02.log")" = 10 ] && [ "$(grep -cE '^GV02 [a-z]+ [a-z_]+ FAIL' "$1/gv02.log")" = 1 ] \
    && grep -q '^GV02 config signed_without_gov_crypto FAIL: ' "$1/gv02.log"; }
other() { # $1 name, $2 log, $3 its out folder, $4 its exit, $5.. checks that must PASS
  local name=$1 log=$2 o=$3 code=$4; shift 4
  local others held=1 c ret=""
  [ "$name" = lite ] && retired "$o" && ret=1
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | grep -vE '^FAIL change_set: |^NOT RUN (g0|gv04, g0): subset')
  [ -n "$ret" ] && others=$(grep -v '^FAIL gv02_nodes: ' <<<"$others")
  for c in "$@"; do grep -q "^PASS $c " "$log" || { [ -n "$ret" ] && [ "$c" = gv02_nodes ]; } || held=0; done
  if { { [ "$code" = 3 ] && grep -qx 'SUBSET PASS' "$log"; } || { [ "$code" = 1 ] && [ $held = 1 ] && [ -z "$others" ]; }; } && same "$o/binaries.sha256"; then
    echo "PASS $name ($(grep -E '^PASS' "$log" | cut -d' ' -f2 | tr '\n' ' ')${ret:+gv02_nodes with signed_without_gov_crypto retired; }same model_node)"
  else bad "$name" "exit $code; same binaries: $(same "$o/binaries.sha256" && echo yes || echo no); $(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | grep -v '^FAIL change_set' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi; }
GV04_SPEC=188e5b8 GV04_OUT="$OUT/gv04" bash tests/gv04/gate.sh --subset > "$OUT/gv04.log" 2>&1; code=$?
other lite "$OUT/gv04.log" "$OUT/gv04" $code oracle_unchanged admission nodes gv02_nodes

facts() {
  python3 -I - "$OUT" <<'PY'
import json, sys
from pathlib import Path
out = Path(sys.argv[1])
read = lambda name: json.loads((out / name).read_text()) if (out / name).is_file() else None
(out / "facts.json").write_text(json.dumps({
    "item": "GV.08", "registered_at": "2026-11-30T21:18:28+01:00", "commit": (out / "head.txt").read_text().strip(),
    "base": "7e61a07", "binaries": (out / "binaries.sha256").read_text().splitlines(), "builds": read("builds.json"),
    "lite_cost": read("cost.json"), "lite_cost_gv05": 1.075, "bound": None,
    "method": {"builds": "git archive of each commit, a fresh CARGO_TARGET_DIR, nice -n 10 cargo build -j 2 --locked -p moirai-interp --features network --example model_node [--release], wall seconds and the binary's bytes",
               "lite_cost": "GV.05's gv05_cost on this tree's default features, release, --ignored, under cargo.lock and nodes.lock on a quiet machine"},
    "commands": {"subset": "bash tests/gv08/gate.sh --subset", "full": "bash tests/gv08/gate.sh"},
}, indent=2))
PY
}

if [ $SUBSET = 1 ]; then
  echo "NOT RUN gv07, g0, facts: subset (the full run's)"
  facts
  [ "$fail" = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi
GV07_SPEC=44e963c GV07_OUT="$OUT/gv07" bash tests/gv07/gate.sh --subset > "$OUT/gv07.log" 2>&1; code=$?
other gv07 "$OUT/gv07.log" "$OUT/gv07" $code oracle_unchanged second_genesis nodes readout editor_lite

# 9
GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log" && same "$OUT/g0/binaries.sha256"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' ')same model_node)"
else bad g0 "exit $code; same model_node: $(same "$OUT/g0/binaries.sha256" && echo yes || echo no); $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 6 | cut -c1-400)"; fi

# 10
why=""; F=$OUT/facts-build; rm -rf "$F"; mkdir -p "$F"; echo '{}' > "$OUT/builds.json"
for c in $BASE HEAD; do
  mkdir -p "$F/$c" && git archive "$c" | tar -x -C "$F/$c" || { why="$why [git archive $c]"; continue; }
  for prof in debug release; do
    flag=""; [ $prof = release ] && flag=--release
    t0=$(date +%s.%N)
    # shellcheck disable=SC2086
    (cd "$F/$c" && CARGO_TARGET_DIR="$F/target-$c" cargo_ build -j 2 --locked $flag -p moirai-interp --features network --example model_node) > "$F/$c-$prof.log" 2>&1 \
      || { why="$why [$c $prof build: $(grep -m1 '^error' "$F/$c-$prof.log")]"; continue; }
    t1=$(date +%s.%N)
    python3 -I - "$OUT/builds.json" "$c" "$prof" "$(git rev-parse "$c")" "$t0" "$t1" "$F/target-$c/$prof/examples/model_node" "$(uptime)" <<'PY'
import json, os, sys
f, c, prof, sha, t0, t1, binary, up = sys.argv[1:]
d = json.load(open(f))
d.setdefault(c, {"commit": sha})[prof] = {"seconds": round(float(t1) - float(t0), 1), "bytes": os.path.getsize(binary), "uptime_after": up.strip()}
json.dump(d, open(f, "w"), indent=2)
PY
  done
  rm -rf "$F/target-$c" "$F/$c"
done
cargo_ test -j 2 --locked --release -p moirai-interp --features network --test gv05_cost --no-run --message-format=json > "$OUT/cost-build.json" 2> "$OUT/cost-build.log"
CBIN=$(grep -o '"executable":"[^"]*gv05_cost[^"]*"' "$OUT/cost-build.json" | tail -n 1 | cut -d'"' -f4)
if [ -x "$CBIN" ]; then
  sha256sum "$CBIN" >> "$OUT/binaries.sha256"
  flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" bash -c '
    busy=$(for p in cargo rustc model_node moirai-bootnode; do pgrep -x "$p" > /dev/null && printf "%s " "$p"; done)
    [ -z "$busy" ] || { echo "BUSY: $busy"; exit 9; }
    echo "uptime: $(uptime)"
    GV05_COST_OUT="$1" exec "$2" --ignored --exact "$3" --nocapture --test-threads=1' _ "$OUT/cost.json" "$CBIN" "$COST" > "$OUT/cost.log" 2>&1; code=$?
  if [ $code = 9 ]; then why="$why [cost NOT RUN: not quiet, $(grep '^BUSY' "$OUT/cost.log")]"
  elif ! { [ $code = 0 ] && grep -q '^test result: ok. 1 passed; 0 failed' "$OUT/cost.log"; }; then why="$why [cost exit $code: $(grep -E 'median_ratio|panicked|is over' "$OUT/cost.log" | head -n 2 | cut -c1-200 | tr '\n' ' ')]"; fi
else why="$why [no gv05_cost test binary: $(grep -m1 '^error' "$OUT/cost-build.log")]"; fi
facts
if [ -z "$why" ]; then echo "PASS facts ($(python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print("; ".join(c[:7] + " " + p + " " + str(d[c][p]["seconds"]) + " s " + str(d[c][p]["bytes"]) + " B" for c in d for p in ("debug", "release") if p in d[c]))' "$OUT/builds.json"); lite/off $(grep -E '^GV05 COST [a-z"]+ median_ratio' "$OUT/cost.log" | cut -d' ' -f3- | tr '\n' ';'))"
else echo "FAIL facts: $why"; fail=1; fi
rm -rf "$F"

[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
