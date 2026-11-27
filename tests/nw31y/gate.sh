#!/usr/bin/env bash
# NW.31y gate (vault spec/items/NW.31y.md, round 3, option B): no workspace
# crate enables serde_json's preserve_order; key order inside payload objects
# is not part of wire v1. Checks, each PASS or FAIL:
#  1 no_preserve_order: cargo tree of the workspace (every target) shows no
#    serde_json feature "preserve_order".
#  2 change_set: since b35602e only moirai-netstack/Cargo.toml,
#    moirai-netstack/src/frame.rs and Cargo.lock change outside the oracle
#    files; the oracle files are as at this gate's commit.
#  3 named_in_workspace: the 16 named tests (NW.31x's seven and DT.166a-D2's
#    four, with their siblings) are ok, by name, in the workspace test build.
#  4 wire_tests: every test of the frame binaries ok at b35602e is ok (frames
#    value-equal where they carry a payload object, byte-equal elsewhere).
#  5 regression_by_name: every test ok at b35602e (the workspace run here and
#    NW.31x's per-package run) is ok in the workspace run.
# Exit 0 only when all pass, 1 when one fails, 2 on a set-up error. Takes
# cargo.lock (and nodes.lock for test runs) itself: never wrap it in either.
# NW31Y_BASE=1 runs the workspace run only and writes base-b35602e-workspace.txt
# (run at b35602e). NW31Y_QUICK=1 runs checks 1 to 3 with a filtered run, marks
# 4 and 5 NOT RUN and never passes.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/nw31y
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${NW31Y_OUT:-$LOCKS/NW.31y/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/NW.31y/target}
export TMPDIR=$LOCKS/NW.27/work/nw31y
export ED16A_DESCRIPTOR=$ROOT/moirai-interp/tests/fixtures/ed16a/notation.metamodel.json
export NW27_LOOPBACK_SHIM=$LOCKS/NW.31y/loopback.so
T=$CARGO_TARGET_DIR/debug
BASE=b35602e
NAMED=$(cat <<'EOF'
moirai_interp src/lib.rs eval::tests::keys_are_sorted_because_the_map_behind_them_is_ordered
ar02_declarations_served_l3 tests/ar02_declarations_served_l3.rs ar02_m3_a_node_serves_the_declarations_wherever_it_serves_the_descriptor
ec11_store_bytes tests/ec11_store_bytes.rs ec11_b1_every_scenario_stores_sends_and_serves_what_it_did_at_356242b
ecr1a_describe_fixtures tests/ecr1a_describe_fixtures.rs regenerated_fixtures_read_to_their_684f817_tables
md03_processes tests/md03_processes.rs md03_g6_l3_local_snapshot_then_late_stream
md03_processes tests/md03_processes.rs md03_g6_l3_local_source_removal_both_orders
md03_semantics tests/md03_semantics.rs md03_g6_local_late_delivery_and_no_foreign_bytes
md03_semantics tests/md03_semantics.rs md03_g6_malformed_foreign_shapes_do_not_gain_visibility
si01_store_identity_l3 tests/si01_store_identity_l3.rs si01_default_read_in_process_is_byte_for_byte_what_it_was
si01_store_identity_l3 tests/si01_store_identity_l3.rs si01_default_read_over_http_is_byte_for_byte_what_it_was
st14_m5_build tests/st14_m5_build.rs st14_m1_the_m5_build_stays_flat_at_the_writer_and_serves_what_m5_served
moirai_semantics src/lib.rs digest::tests::the_digest_ignores_whitespace_and_key_order
moirai_semantics src/lib.rs digest::tests::the_digest_is_over_the_compact_key_sorted_form_and_moves_when_it_changes
ar02_declarations_accepted tests/ar02_declarations_accepted.rs ar02_m1_the_described_declarations_are_read_and_the_table_is_the_one_without_them
ar02_declarations_accepted tests/ar02_declarations_accepted.rs ar02_m1_declarations_on_every_entry_of_every_descriptor_change_no_table
moirai_network src/lib.rs workload::tests::digests_agree_across_key_ordering
EOF
)
WIRE='^(nw31a_wire_v1|nw31v_snapshot_refusals|nw31p_frames|nw31n_dedup) '
# Round 2 and 3 oracle files, outside $HERE; the change set excludes them, check 2 pins them.
ORACLE_FILES='moirai-netstack/tests/nw31a_wire_v1.rs adapters/interp/tests/nw31p_frames.rs adapters/interp/tests/nw31p/world.rs adapters/interp/tests/nw31p_intake.rs'
# The round 2 rename: a b35602e name the oracle renamed counts under its new name.
renamed() { sed 's/ every_601c887_frame_decodes_to_its_variant_and_re_encodes_byte_identical$/ every_601c887_frame_decodes_to_its_variant_and_re_encodes_value_equal/'; }
mkdir -p "$OUT" "$TMPDIR" "$CARGO_TARGET_DIR" || exit 2
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
# The process tests find model_node under <workspace>/target too.
[ -e target ] || ln -s "$CARGO_TARGET_DIR" target || exit 2
cc -shared -fPIC -O2 -o "$NW27_LOOPBACK_SHIM" "$HERE/loopback.c" -ldl || { echo "SETUP: the loopback adapter does not build"; exit 2; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
names() { bash tests/nw31o/names.sh; }

# The workspace build, examples and binaries first: the process tests start them.
flock "$LOCKS/cargo.lock" nice -n 10 cargo build -j 2 --locked --workspace --bins --examples > "$OUT/build.log" 2>&1 \
  || { echo "SETUP: build failed, see $OUT/build.log"; tail -n 20 "$OUT/build.log"; exit 2; }
sha256sum "$T/examples/model_node" > "$OUT/model_node.sha256"
export MOIRAI_E2E_INTERP_NODE_BIN=$T/examples/model_node MOIRAI_E2E_ROUTER_BIN=$T/moirai-router NW31I_ROUTER_BIN=$T/moirai-netstack-router \
  MOIRAI_E2E_RELAY_BIN=$T/moirai-relay MOIRAI_E2E_BOOTNODE_BIN=$T/moirai-bootnode
workspace_run() { # extra test-harness arguments
  env -u MOIRAI_TRANSPORT -u ZENOH_SCOUTING -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG -u BOOTNODE_URL -u PEERS -u RUST_LOG \
    flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo test -j 2 --locked --no-fail-fast --workspace -- --test-threads=1 "$@" > "$OUT/workspace.log" 2>&1
  echo "RUN-EXIT $?" >> "$OUT/workspace.log"
  names < "$OUT/workspace.log" > "$OUT/workspace-names.txt"
  echo "workspace run: ok $(wc -l < "$OUT/workspace-names.txt"), FAILED $(grep -cE '^test .* \.\.\. FAILED$' "$OUT/workspace.log")"
}
if [ "${NW31Y_BASE:-}" = 1 ]; then
  git rev-parse HEAD > "$OUT/head-before.txt"
  workspace_run
  cp "$OUT/workspace-names.txt" "$HERE/base-b35602e-workspace.txt"
  echo "BASE written"; exit 0
fi

# 1
tree=$(flock "$LOCKS/cargo.lock" cargo tree --locked --workspace --target all -e features -i serde_json 2>&1) || { echo "SETUP: cargo tree failed: $(echo "$tree" | head -n 3)"; exit 2; }
echo "$tree" > "$OUT/serde_json-features.txt"
if grep -q 'serde_json feature "preserve_order"' <<<"$tree"; then
  bad no_preserve_order "enabled by: $(grep -A1 'feature "preserve_order"$' <<<"$tree" | grep -oE 'moirai-[a-z-]+ v[0-9][0-9.]*' | sort -u | tr '\n' ' ')"
else echo "PASS no_preserve_order"; fi

# 2
SPEC=${NW31Y_SPEC:-$(git log -1 --format=%H -- "$HERE/gate.sh")}
changed=$( { git diff --name-only "$BASE"; git ls-files --others --exclude-standard; } | sort -u | grep -v "^$HERE/" | grep -vxF -f <(tr ' ' '\n' <<<"$ORACLE_FILES"))
outside=$(grep -vxE 'moirai-netstack/Cargo\.toml|moirai-netstack/src/frame\.rs|Cargo\.lock' <<<"$changed")
oracle=$( { git diff --name-only "$SPEC" -- "$HERE" $ORACLE_FILES; git ls-files --others --exclude-standard -- "$HERE" $ORACLE_FILES; } | sort -u)
if [ -n "$(echo -n "$outside" | tr -d '[:space:]')" ]; then bad change_set "outside the scope: $(echo $outside | head -c 600)"
elif [ -n "$oracle" ]; then bad change_set "oracle changed since $SPEC: $(echo $oracle | head -c 400)"
else echo "PASS change_set"; fi

# 3, 4, 5
if [ "${NW31Y_QUICK:-}" = 1 ]; then
  workspace_run --exact $(awk '{print $3}' <<<"$NAMED")
else
  workspace_run
fi
got=$(sort -u "$OUT/workspace-names.txt")
missing=$(comm -23 <(sort -u <<<"$NAMED") <(echo "$got"))
if [ -z "$missing" ]; then echo "PASS named_in_workspace (16 of 16)"
else bad named_in_workspace "$(echo "$missing" | grep -c .) of 16 not ok: $(echo "$missing" | awk '{print $NF}' | tr '\n' ' ' | head -c 900)"; fi
if [ "${NW31Y_QUICK:-}" = 1 ]; then
  echo "NOT RUN wire_tests (NW31Y_QUICK)"; echo "NOT RUN regression_by_name (NW31Y_QUICK)"; fail=1
else
  lost=$(comm -23 <(grep -E "$WIRE" "$HERE/base-b35602e-workspace.txt" | renamed | sort -u) <(echo "$got"))
  if [ -z "$lost" ]; then echo "PASS wire_tests ($(grep -cE "$WIRE" "$HERE/base-b35602e-workspace.txt") names)"
  else bad wire_tests "$(echo "$lost" | grep -c .) lost: $(echo $lost | head -c 600)"; fi
  ref=$(cat "$HERE/base-b35602e-workspace.txt" "$HERE/base-b35602e-nw31x.txt" | renamed | sort -u)
  lost=$(comm -23 <(echo "$ref") <(echo "$got"))
  if [ -z "$lost" ]; then echo "PASS regression_by_name ($(echo "$ref" | wc -l) names)"
  else bad regression_by_name "$(echo "$lost" | grep -c .) lost: $(echo $lost | head -c 1200)"; fi
fi
[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
