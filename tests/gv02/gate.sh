#!/usr/bin/env bash
# GV.02 gate (vault spec/items/GV.02.md): model_node hosts the governance log G under
# MOIRAI_GOVERNANCE=lite. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: tests/gv02 as at the last commit of this file (GV02_SPEC overrides).
#  1 change_set: since 1808c4f only adapters/governed/**, moirai-interp/examples/model_node.rs,
#    moirai-interp/Cargo.toml, Cargo.toml, Cargo.lock and tests/gv02/** change.
#  2 config, 3 cluster, 4 offnode: tests/gv02/gov_nodes.py in a network namespace with only loopback.
#  5 g0: GV.00's gate, GV00_SPEC=4146aec bash tests/gv00/gate.sh, exit 0 with GATE PASS.
# Exit 0 only when 0 to 5 all pass; 1 when one fails or is not run; 2 on a set-up error.
# GV02_PARTS (comma list of change,nodes,g0) runs those only and never passes (red proofs, arms).
# Takes cargo.lock and nodes.lock itself, and runs G0 outside both: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/gv02
BASE=1808c4f
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV02_OUT:-$LOCKS/GV.02/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/GV.02/target}
T=$CARGO_TARGET_DIR/debug
PARTS=${GV02_PARTS:-change,nodes,g0}
on() { [[ ",$PARTS," == *",$1,"* ]]; }
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
notrun() { echo "NOT RUN $1: $2"; fail=1; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"

# 0
SPEC=${GV02_SPEC:-$(git log -1 --format=%H -- "$HERE/gate.sh")}
changed=$( { git diff --name-only "$SPEC" -- "$HERE"; git ls-files --others --exclude-standard -- "$HERE"; } | sort -u)
if [ -n "$SPEC" ] && [ -z "$changed" ]; then echo "PASS oracle_unchanged ($SPEC)"
else bad oracle_unchanged "since ${SPEC:-no commit}: $(echo $changed | head -c 400)"; fi

# 1
if on change; then
  files=$( { git diff --name-only "$BASE" --; git ls-files --others --exclude-standard; } | sort -u)
  outside=$(grep -vE '^(adapters/governed/.*|moirai-interp/examples/model_node\.rs|moirai-interp/Cargo\.toml|Cargo\.toml|Cargo\.lock|tests/gv02/.*)$' <<<"$files")
  if [ -z "$outside" ]; then echo "PASS change_set ($(grep -c . <<<"$files") files since $BASE)"
  else bad change_set "outside the registered paths: $(echo $outside | head -c 600)"; fi
else notrun change_set "GV02_PARTS=$PARTS"; fi

# 2, 3, 4
if on nodes; then
  { cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
    && cargo_ build -j 2 --locked -p moirai-bootnode --bin moirai-bootnode \
    && cargo_ build -j 2 --locked -p moirai-governance --example gov_bootstrap; } > "$OUT/build.log" 2>&1 \
    || { echo "SETUP: a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
  sha256sum "$T/examples/model_node" "$T/moirai-bootnode" "$T/examples/gov_bootstrap" > "$OUT/binaries.sha256"
  flock "$LOCKS/nodes.lock" timeout 900 unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' python3 -I -B "$HERE/gov_nodes.py" \
    --out "$OUT/nodes" --node "$T/examples/model_node" --boot "$T/moirai-bootnode" --bootstrap "$T/examples/gov_bootstrap" \
    > "$OUT/nodes.log" 2>&1; code=$?
  [ $code = 2 ] && { echo "SETUP: gov_nodes.py: $(grep -E 'SETUP|Error' "$OUT/nodes.log" | head -n 3 | cut -c1-600)"; exit 2; }
  done_=$(grep -cE '^GV02 NODES (OK|FAIL)$' "$OUT/nodes.log")
  for part in config cluster offnode; do
    n=$(grep -cE "^GV02 $part .* (PASS|FAIL)" "$OUT/nodes.log"); f=$(grep -E "^GV02 $part .* FAIL" "$OUT/nodes.log" | cut -c1-500)
    if [ "$done_" = 1 ] && [ "$n" -gt 0 ] && [ -z "$f" ]; then echo "PASS $part ($n verdicts)"
    else bad $part "exit $code; $(echo "${f:-no verdict; $(tail -n 2 "$OUT/nodes.log" | cut -c1-300)}" | head -n 8)"; fi
  done
else notrun config "GV02_PARTS=$PARTS"; notrun cluster "GV02_PARTS=$PARTS"; notrun offnode "GV02_PARTS=$PARTS"; fi

# 5
if on g0; then
  GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
  if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad g0 "exit $code; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 6 | cut -c1-400)"; fi
else notrun g0 "GV02_PARTS=$PARTS"; fi

[ "$PARTS" = change,nodes,g0 ] || fail=1
[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
