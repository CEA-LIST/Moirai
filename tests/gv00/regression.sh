#!/usr/bin/env bash
# GV.00 part 1 runner (vault spec/items/GV.00.md): builds the workspace and runs every test of
# it, then moirai-netstack-start's nw31i_start alone (its default features), as tests/nw32/gate.sh
# does, with MOIRAI_GOVERNANCE=off in the environment; writes $OUT/workspace.log, $OUT/start.log
# and $OUT/names.txt (tests/nw31o/names.sh). The same command made base-112289a-names.txt on
# 112289a and runs on the candidate. Takes cargo.lock and nodes.lock itself.
# Exit 0 when the runs happened (failures are the gate's to judge), 2 on a set-up error.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${OUT:?set OUT}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/GV.00/target}
export TMPDIR=$LOCKS/NW.27/work/gv00
export ED16A_DESCRIPTOR=$ROOT/moirai-interp/tests/fixtures/ed16a/notation.metamodel.json
export NW27_LOOPBACK_SHIM=$CARGO_TARGET_DIR/gv00-loopback.so
T=$CARGO_TARGET_DIR/debug
UNSET=(-u MOIRAI_TRANSPORT -u ZENOH_SCOUTING -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG -u BOOTNODE_URL -u PEERS -u RUST_LOG -u DASHBOARD_URL -u SESSION_ID -u ADVERTISE_ADDR -u RECONCILE_SECS -u MOIRAI_GOVERNANCE_GENESIS -u MOIRAI_GOV_SEED)
mkdir -p "$OUT" "$TMPDIR" "$CARGO_TARGET_DIR" || exit 2
[ -e target ] || ln -s "$CARGO_TARGET_DIR" target || exit 2
git rev-parse HEAD > "$OUT/head-before.txt"
X_REF_BIN=$LOCKS/bin/model_node-b35602e; REF32_BIN=$LOCKS/bin/model_node-853b46f
for b in "$X_REF_BIN:4258d22d7d687019dff301cafea2549c02c74eae7c9ca2b594bcaa3bf8734bf6" "$REF32_BIN:5f1e630402a7527f3fc5c7ef1a21d38fea0639f2c0cc0841693255df895264f6"; do
  [ "$(sha256sum < "${b%%:*}" 2>/dev/null | cut -c1-64)" = "${b##*:}" ] || { echo "SETUP: ${b%%:*} is not the pinned reference"; exit 2; }
done
cc -shared -fPIC -O2 -o "$NW27_LOOPBACK_SHIM" tests/nw31y/loopback.c -ldl || { echo "SETUP: the loopback adapter does not build"; exit 2; }
flock "$LOCKS/cargo.lock" nice -n 10 cargo build -j 2 --locked --workspace --bins --examples > "$OUT/build.log" 2>&1 \
  || { echo "SETUP: build failed, see $OUT/build.log"; tail -n 20 "$OUT/build.log"; exit 2; }
export MOIRAI_GOVERNANCE=off MOIRAI_E2E_INTERP_NODE_BIN=$T/examples/model_node MOIRAI_E2E_ROUTER_BIN=$T/moirai-router \
  NW31I_ROUTER_BIN=$T/moirai-netstack-router MOIRAI_E2E_RELAY_BIN=$T/moirai-relay MOIRAI_E2E_BOOTNODE_BIN=$T/moirai-bootnode \
  NW31X_REF_BIN=$X_REF_BIN NW32_REF_BIN=$REF32_BIN
env "${UNSET[@]}" flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo test -j 2 --locked --no-fail-fast --workspace -- --test-threads=1 > "$OUT/workspace.log" 2>&1
echo "RUN-EXIT $?" >> "$OUT/workspace.log"
env "${UNSET[@]}" flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo test -j 2 --locked --no-fail-fast -p moirai-netstack-start --test nw31i_start -- --test-threads=1 > "$OUT/start.log" 2>&1
echo "RUN-EXIT $?" >> "$OUT/start.log"
cat "$OUT/workspace.log" "$OUT/start.log" | bash tests/nw31o/names.sh > "$OUT/names.txt"
echo "ok $(wc -l < "$OUT/names.txt"), FAILED $(cat "$OUT/workspace.log" "$OUT/start.log" | grep -cE '^test .* \.\.\. FAILED$')"
