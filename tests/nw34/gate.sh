#!/usr/bin/env bash
# NW.34 gate (vault spec/items/NW.34.md): is a TCP node whose replica knows only
# the peers it has heard from (BOOTNODE_URL, no PEERS) safe under churn? Two
# parts, each printed PASS or FAIL:
#   in_process  adapters/crdt/tests/nw34_discovery_membership.rs, every test
#               by name, the ignored ones included (--include-ignored)
#   e2e         tests/nw34/e2e.rs, both columns (this lane's run() node and
#               model_node of model-store 112289a), in a network namespace with
#               only loopback (moirai-bootnode binds 0.0.0.0)
# Exit 0 only when both pass; 1 when one fails; 2 on a set-up error. It takes
# cargo.lock (and nodes.lock inside it) itself: never wrap it in either.
# Facts: $SCRATCH/run/facts.json and $SCRATCH/in-process.log.
set -uo pipefail
export LC_ALL=C
export CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 RUSTUP_TOOLCHAIN=stable
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE="$ROOT/tests/nw34"
MODEL_COMMIT=112289a
MODEL_REPO=${NW34_MODEL_REPO:-$HOME/Documents/Projects/cea-crdt/repos/moirai-model-plane}
LOCKS=${NW34_LOCKS:-$HOME/.cache/cea-crdt-scratch}
SCRATCH=${NW34_SCRATCH:-$HOME/.cache/cea-crdt-scratch/NW.34/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$HOME/.cache/cea-crdt-scratch/NW.34/target}
MODEL_TARGET=${NW34_MODEL_TARGET:-$HOME/.cache/cea-crdt-scratch/NW.34/target-ms}
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
cargo_nodes() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
fail=0
report() { if [ "$2" = 0 ]; then echo "PASS $1"; else echo "FAIL $1${3:+: $3}"; fail=1; fi; }
cd "$ROOT" || exit 2
git -C "$MODEL_REPO" cat-file -e "$MODEL_COMMIT^{commit}" || { echo "SETUP: $MODEL_COMMIT is not in $MODEL_REPO"; exit 2; }
free=$(df --output=avail -BG "$HOME/.cache" | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: disk: ${free} GB free"; exit 2; }
mkdir -p "$SCRATCH" "$CARGO_TARGET_DIR" "$MODEL_TARGET" || exit 2

# 1. In process: every test of the file passes, the ignored (red) ones included.
NAMES=(nw34_q2_discovery_only_retains_what_an_undiscovered_member_lacks nw34_q2_control_full_members_retain_what_c_lacks
  nw34_q3_discovery_only_late_joiner_with_history_converges nw34_q3_control_full_members_late_joiner_with_history_converges
  nw34_ref_all_online_converge nw34_ref_fresh_late_joiner_converges nw34_ref_paused_member_converges_on_return)
cargo_nodes test -j 2 --locked -p moirai-netstack-crdt --test nw34_discovery_membership -- --include-ignored --test-threads=1 --nocapture > "$SCRATCH/in-process.log" 2>&1; code=$?
grep -oE 'NW34 FACT.*' "$SCRATCH/in-process.log" | sed 's/^/  /'
# --nocapture splits a test's line, so a name counts as failed when its panic is printed.
notok=""; for n in "${NAMES[@]}"; do grep -q "^test $n " "$SCRATCH/in-process.log" || notok="$notok $n(not run)"; grep -q "^thread '$n' .* panicked" "$SCRATCH/in-process.log" && notok="$notok $n"; done
grep -q "test result: .* ${#NAMES[@]} passed; 0 failed" "$SCRATCH/in-process.log" || notok="$notok (not ${#NAMES[@]} passed)"
grep -q '^test result' "$SCRATCH/in-process.log" || { echo "SETUP: the in-process tests did not run: $(grep -E '^error' -A3 "$SCRATCH/in-process.log" | head -n 6)"; exit 2; }
report in_process "$([ $code = 0 ] && [ -z "$notok" ]; echo $?)" "exit $code, not ok:$notok"

# 2. model_node and the op helper from a git archive of model-store 112289a, in their own target.
ms="$SCRATCH/ms-$MODEL_COMMIT"; rm -rf "$ms"; mkdir -p "$ms" || exit 2
git -C "$MODEL_REPO" archive "$MODEL_COMMIT" | tar -x -C "$ms" || { echo "SETUP: git archive $MODEL_COMMIT"; exit 2; }
cp "$HERE/model_ops.rs" "$ms/moirai-interp/examples/nw34_model_ops.rs" || exit 2
out=$(cd "$ms" && CARGO_TARGET_DIR="$MODEL_TARGET" cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node --example nw34_model_ops 2>&1); code=$?
model_node="$MODEL_TARGET/debug/examples/model_node"
[ $code = 0 ] && [ -x "$model_node" ] || { echo "SETUP: model_node does not build (exit $code): $(grep -E '^error' -A3 <<<"$out" | head -n 6)"; exit 2; }
echo "  model_node $model_node sha256 $(sha256sum < "$model_node" | cut -d' ' -f1)"
mm="$SCRATCH/metamodels"; mkdir -p "$mm" && cp "$ms/moirai-interp/tests/fixtures/json.metamodel.json" "$mm/json.json" || exit 2
"$MODEL_TARGET/debug/examples/nw34_model_ops" a1 b1 c1 a2 b2 c2 a3 b3 c3 > "$SCRATCH/model-ops.json" || { echo "SETUP: nw34_model_ops"; exit 2; }

# 3. This lane's node (tests/nw31k/node.rs, the start crate's bootnode feature),
# the e2e and moirai-bootnode.
ws="$SCRATCH/node"; rm -rf "$ws"; mkdir -p "$ws/src" || exit 2
cp tests/nw31k/node.rs "$ws/src/node.rs" && cp "$HERE/e2e.rs" "$ws/src/e2e.rs" && cp Cargo.lock "$ws/Cargo.lock" || exit 2
cat > "$ws/Cargo.toml" <<EOF
[package]
name = "nw34-node"
version = "0.0.0"
edition = "2024"
publish = false

[[bin]]
name = "nw34-node"
path = "src/node.rs"

[[bin]]
name = "nw34-e2e"
path = "src/e2e.rs"

[dependencies]
moirai-netstack-start = { path = "$ROOT/moirai-netstack-start", features = ["bootnode"] }
moirai-netstack-crdt = { path = "$ROOT/adapters/crdt" }
serde_json = "1.0"

[workspace]

[patch.crates-io]
zenoh = { path = "$ROOT/vendor/zenoh-1.10.1" }
EOF
node="$CARGO_TARGET_DIR/debug/nw34-node"; e2e="$CARGO_TARGET_DIR/debug/nw34-e2e"; bootnode="$CARGO_TARGET_DIR/debug/moirai-bootnode"
rm -f "$node" "$e2e" "$bootnode"
out=$(cd "$ws" && cargo_ build -j 2 --bin nw34-node --bin nw34-e2e 2>&1); code=$?
[ $code = 0 ] && [ -x "$node" ] && [ -x "$e2e" ] || { echo "SETUP: the node or the e2e does not build (exit $code): $(grep -E '^error' -A3 <<<"$out" | head -n 8)"; exit 2; }
out=$(cargo_ build -j 2 --locked -p moirai-bootnode --bin moirai-bootnode 2>&1); code=$?
[ $code = 0 ] && [ -x "$bootnode" ] || { echo "SETUP: moirai-bootnode does not build: $(grep -E '^error' <<<"$out" | head -n 2)"; exit 2; }
echo "  nw34-node sha256 $(sha256sum < "$node" | cut -d' ' -f1); moirai-bootnode sha256 $(sha256sum < "$bootnode" | cut -d' ' -f1)"

# 4. End to end, under nodes.lock, 600 s at most.
rm -rf "$SCRATCH/run"; mkdir -p "$SCRATCH/run" || exit 2
out=$(env NW34_NODE_BIN="$node" NW34_MODEL_NODE_BIN="$model_node" NW34_BOOTNODE_BIN="$bootnode" NW34_DIR="$SCRATCH/run" \
  NW34_FACTS="$SCRATCH/run/facts.json" NW34_METAMODEL_DIR="$mm" NW34_MODEL_OPS="$SCRATCH/model-ops.json" ${NW34_ONLY:+NW34_ONLY="$NW34_ONLY"} \
  flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" timeout 600 unshare -rn sh -c 'ip link set lo up && exec "$0"' "$e2e" 2>&1); code=$?
echo "$out" | grep -E '^NW34 ' | cut -c1-700 | sed 's/^/  /'
[ $code = 2 ] && { echo "SETUP: the e2e reported a set-up failure"; exit 2; }
[ -n "${NW34_ONLY:-}" ] && echo "NOT RUN all_schedules: NW34_ONLY=$NW34_ONLY" && fail=1
report e2e "$([ $code = 0 ] && [ "$(grep -E '^NW34' <<<"$out" | tail -n 1)" = "NW34 E2E OK" ]; echo $?)" "exit $code"

echo "NW34_GATE fail=$fail"
[ $fail = 0 ]
