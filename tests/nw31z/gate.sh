#!/usr/bin/env bash
# NW.31z gate (vault spec/items/NW.31z.md): metamodel_digest and state_digest hash a key-sorted
# copy of their JSON, so serde_json's preserve_order cannot move them. Checks, each PASS or FAIL:
#  1 forced_order: with --features serde_json/preserve_order forced on moirai-semantics and on
#    moirai-network (own target dir), the four nw31z digest tests are ok: every fixture digests to
#    its 1251af7 value in file key order and with every key order reversed.
#  2 change_set: since 1251af7 only moirai-semantics/src/digest.rs and moirai-network/src/workload.rs
#    change outside the oracle files; the oracle files are as at this gate's commit. Round 2 adds
#    ecr1a_describe_fixtures.rs to them: its PINNED_ELSEWHERE skips tests/nw31z/fixtures.
#  3 named_in_workspace: the 6 named tests (the five nw31z tests, plain features, and
#    moirai-interp's keys_are_sorted canary) are ok in one cargo test --workspace run.
#  4 regression_by_name: every test ok at 1251af7 (NW.31y's assessment run, base-1251af7-workspace.txt)
#    is ok in that run.
# Exit 0 only when all pass, 1 when one fails, 2 on a set-up error. Takes cargo.lock (and
# nodes.lock for the workspace run) itself: never wrap it in either.
# NW31Z_FORCED_ONLY=1 runs check 1 alone and never passes the gate (exit 1 when check 1 fails, 3 when it passes).
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/nw31z
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${NW31Z_OUT:-$LOCKS/NW.31z/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/NW.31z/target}
FORCED_TARGET=${NW31Z_FORCED_TARGET:-$LOCKS/NW.31z/target-preserve-order}
export TMPDIR=$LOCKS/NW.27/work/nw31z
export ED16A_DESCRIPTOR=$ROOT/moirai-interp/tests/fixtures/ed16a/notation.metamodel.json
export NW27_LOOPBACK_SHIM=$LOCKS/NW.31z/loopback.so
T=$CARGO_TARGET_DIR/debug
BASE=1251af7
NAMED=$(cat <<'EOF'
nw31z_digest_order tests/nw31z_digest_order.rs nw31z_metamodel_digest_is_the_1251af7_value_in_file_key_order
nw31z_digest_order tests/nw31z_digest_order.rs nw31z_metamodel_digest_is_the_1251af7_value_with_every_key_order_reversed
nw31z_no_preserve_order tests/nw31z_no_preserve_order.rs nw31z_no_workspace_crate_enables_serde_json_preserve_order
nw31z_state_digest_order tests/nw31z_state_digest_order.rs nw31z_state_digest_is_the_1251af7_value_in_file_key_order
nw31z_state_digest_order tests/nw31z_state_digest_order.rs nw31z_state_digest_is_the_1251af7_value_with_every_key_order_reversed
moirai_interp src/lib.rs eval::tests::keys_are_sorted_because_the_map_behind_them_is_ordered
EOF
)
ORACLE_FILES='moirai-semantics/tests/nw31z_digest_order.rs moirai-semantics/tests/nw31z_no_preserve_order.rs moirai-network/tests/nw31z_state_digest_order.rs moirai-interp/tests/ecr1a_describe_fixtures.rs'
mkdir -p "$OUT" "$TMPDIR" "$CARGO_TARGET_DIR" "$FORCED_TARGET" || exit 2
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
names() { bash tests/nw31o/names.sh; }
git rev-parse HEAD > "$OUT/head.txt"

# 1
forced() { # package, test target, extra cargo arguments
  CARGO_TARGET_DIR=$FORCED_TARGET flock "$LOCKS/cargo.lock" nice -n 10 cargo test -j 2 --locked -p "$1" "${@:3}" \
    --features serde_json/preserve_order --test "$2" > "$OUT/forced-$1.log" 2>&1
  echo "RUN-EXIT $?" >> "$OUT/forced-$1.log"
}
forced moirai-semantics nw31z_digest_order
forced moirai-network nw31z_state_digest_order --no-default-features
fok=$(cat "$OUT"/forced-moirai-semantics.log "$OUT"/forced-moirai-network.log | grep -cE '^test nw31z_.* \.\.\. ok$')
ffail=$(cat "$OUT"/forced-moirai-semantics.log "$OUT"/forced-moirai-network.log | grep -E '^test nw31z_.* \.\.\. FAILED$' | awk '{print $2}' | tr '\n' ' ')
if [ "$fok" = 4 ]; then echo "PASS forced_order (4 of 4 ok with preserve_order forced)"
else bad forced_order "$fok of 4 ok with preserve_order forced; FAILED: ${ffail:-none, see $OUT/forced-*.log}"; fi
if [ "${NW31Z_FORCED_ONLY:-}" = 1 ]; then
  echo "NOT RUN change_set, named_in_workspace, regression_by_name (NW31Z_FORCED_ONLY)"
  [ "$fail" = 0 ] && exit 3; echo "GATE FAIL"; exit 1
fi

# 2
SPEC=${NW31Z_SPEC:-$(git log -1 --format=%H -- "$HERE/gate.sh")}
changed=$( { git diff --name-only "$BASE"; git ls-files --others --exclude-standard; } | sort -u | grep -v "^$HERE/" | grep -vxF -f <(tr ' ' '\n' <<<"$ORACLE_FILES"))
outside=$(grep -vxE 'moirai-semantics/src/digest\.rs|moirai-network/src/workload\.rs' <<<"$changed")
oracle=$( { git diff --name-only "$SPEC" -- "$HERE" $ORACLE_FILES; git ls-files --others --exclude-standard -- "$HERE" $ORACLE_FILES; } | sort -u)
if [ -n "$(echo -n "$outside" | tr -d '[:space:]')" ]; then bad change_set "outside the scope: $(echo $outside | head -c 600)"
elif [ -n "$oracle" ]; then bad change_set "oracle changed since $SPEC: $(echo $oracle | head -c 400)"
else echo "PASS change_set"; fi

# 3, 4: the workspace build, examples and binaries first, since the process tests start them.
[ -e target ] || ln -s "$CARGO_TARGET_DIR" target || exit 2
cc -shared -fPIC -O2 -o "$NW27_LOOPBACK_SHIM" tests/nw31y/loopback.c -ldl || { echo "SETUP: the loopback adapter does not build"; exit 2; }
flock "$LOCKS/cargo.lock" nice -n 10 cargo build -j 2 --locked --workspace --bins --examples > "$OUT/build.log" 2>&1 \
  || { echo "SETUP: build failed, see $OUT/build.log"; tail -n 20 "$OUT/build.log"; exit 2; }
sha256sum "$T/examples/model_node" > "$OUT/model_node.sha256"
export MOIRAI_E2E_INTERP_NODE_BIN=$T/examples/model_node MOIRAI_E2E_ROUTER_BIN=$T/moirai-router NW31I_ROUTER_BIN=$T/moirai-netstack-router \
  MOIRAI_E2E_RELAY_BIN=$T/moirai-relay MOIRAI_E2E_BOOTNODE_BIN=$T/moirai-bootnode
env -u MOIRAI_TRANSPORT -u ZENOH_SCOUTING -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG -u BOOTNODE_URL -u PEERS -u RUST_LOG \
  flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo test -j 2 --locked --no-fail-fast --workspace -- --test-threads=1 > "$OUT/workspace.log" 2>&1
echo "RUN-EXIT $?" >> "$OUT/workspace.log"
names < "$OUT/workspace.log" > "$OUT/workspace-names.txt"
echo "workspace run: ok $(wc -l < "$OUT/workspace-names.txt"), FAILED $(grep -cE '^test .* \.\.\. FAILED$' "$OUT/workspace.log")"
got=$(sort -u "$OUT/workspace-names.txt")
missing=$(comm -23 <(sort -u <<<"$NAMED") <(echo "$got"))
if [ -z "$missing" ]; then echo "PASS named_in_workspace (6 of 6)"
else bad named_in_workspace "$(echo "$missing" | grep -c .) of 6 not ok: $(echo "$missing" | awk '{print $NF}' | tr '\n' ' ')"; fi
lost=$(comm -23 <(sort -u "$HERE/base-1251af7-workspace.txt") <(echo "$got"))
if [ -z "$lost" ]; then echo "PASS regression_by_name ($(wc -l < "$HERE/base-1251af7-workspace.txt") names)"
else bad regression_by_name "$(echo "$lost" | grep -c .) lost: $(echo $lost | head -c 1200)"; fi
[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
