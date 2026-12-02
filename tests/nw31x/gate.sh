#!/usr/bin/env bash
# NW.31x gate (vault spec/items/NW.31x.md). Six checks, each PASS or FAIL:
#  1 change_set: since 1251af7 (round 2; NW.31y merged) only model_node.rs, moirai-interp's manifest, the
#    interp adapter, the netstack crates' src and manifests (moirai-netstack's
#    wire v1 files excepted), Cargo.lock and README.md change; the oracle is as
#    at its commit.
#  2 lock_keeps_every_base_entry: no package of 1251af7's lock is lost or
#    moved to another version.
#  3 structure: the model_node binary holds no symbol of moirai-network's node,
#    HTTP API or transports, and holds the netstack node, the netstack
#    transports and the interp adapter's port (nm, debug build). One symbol is
#    allowed (round 2, Cam's D4): moirai_network::workload::state_digest, which
#    the dashboard module (dashboard.rs:391) calls; nothing else of workload.
#  4 oracle_tests: every NW.31x oracle test passes, by name.
#  5 regression_by_name: every test that passed at 1251af7
#    (base-1251af7-names.txt) passes, in the same runs.
#  6 fmt: rustfmt --check on every changed .rs file.
# Exit 0 only when all pass, 1 when one fails, 2 on a set-up error. Takes
# cargo.lock and then nodes.lock itself: never wrap it in either.
# NW31X_BASE=1 runs the builds and check 5's runs only and writes the base
# list (run on a checkout of 1251af7); the HTTP reference stays model_node-b35602e.
# NW31X_QUICK=1 runs checks 1 to 4 and 6
# with only the oracle's test targets, marks 5 NOT RUN and never passes.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${NW31X_OUT:-$LOCKS/NW.31x/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/NW.31x/target}
# nw27_model_replication.rs wants its scratch under NW.27/work and MD.08's
# loopback bind adapter (copied here from arachne-codegen's md08 fixtures);
# ed16a reads Arachne's notation descriptor (the lane has no Arachne sibling;
# fixtures/ed16a holds the same bytes).
export TMPDIR=$LOCKS/NW.27/work/nw31x
export ED16A_DESCRIPTOR=$ROOT/moirai-interp/tests/fixtures/ed16a/notation.metamodel.json
export NW27_LOOPBACK_SHIM=$LOCKS/NW.31x/loopback.so
T=$CARGO_TARGET_DIR/debug
BASE=1251af7
NAMES=tests/nw31x/base-1251af7-names.txt
REF_BIN=${NW31X_REF_BIN:-$LOCKS/bin/model_node-b35602e}
REF_SHA=4258d22d7d687019dff301cafea2549c02c74eae7c9ca2b594bcaa3bf8734bf6
mkdir -p "$OUT" "$TMPDIR" "$CARGO_TARGET_DIR" || exit 2
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
# The process tests find binaries under <workspace>/target too.
[ -e target ] || ln -s "$CARGO_TARGET_DIR" target || exit 2
cc -shared -fPIC -O2 -o "$NW27_LOOPBACK_SHIM" tests/nw31x/loopback.c -ldl || { echo "SETUP: the loopback adapter does not build"; exit 2; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
cargo_nodes() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
names() { bash tests/nw31o/names.sh; }

flock "$LOCKS/cargo.lock" nice -n 10 cargo build -j 2 --locked -p moirai-interp --features network --example model_node > "$OUT/build.log" 2>&1 \
  && flock "$LOCKS/cargo.lock" nice -n 10 cargo build -j 2 --locked -p moirai-router -p moirai-relay -p moirai-bootnode -p moirai-netstack-router >> "$OUT/build.log" 2>&1 \
  || { echo "SETUP: build failed, see $OUT/build.log"; tail -n 20 "$OUT/build.log"; exit 2; }
export MOIRAI_E2E_INTERP_NODE_BIN=$T/examples/model_node MOIRAI_E2E_ROUTER_BIN=$T/moirai-router NW31I_ROUTER_BIN=$T/moirai-netstack-router
runs=(
  "-p moirai-interp --features network"
  "-p moirai-netstack -p moirai-netstack-transport -p moirai-netstack-node -p moirai-netstack-testkit -p moirai-netstack-http -p moirai-netstack-start -p moirai-netstack-router -p moirai-netstack-crdt -p moirai-netstack-interp"
)
if [ "${NW31X_QUICK:-}" = 1 ]; then
  runs=(
    "-p moirai-netstack-interp --test nw31x_shared_members"
    "-p moirai-interp --features network --test nw31x_http_api"
  )
fi
regression() {
  : > "$OUT/regression.log"
  for r in "${runs[@]}"; do
    echo "RUN $r" >> "$OUT/regression.log"
    # shellcheck disable=SC2086
    cargo_nodes test -j 2 --locked --no-fail-fast $r -- --test-threads=1 >> "$OUT/regression.log" 2>&1
    echo "RUN-EXIT $?" >> "$OUT/regression.log"
  done
  names < "$OUT/regression.log" > "$OUT/regression-names.txt"
  echo "ok $(wc -l < "$OUT/regression-names.txt"), FAILED $(grep -cE '^test .* \.\.\. FAILED$' "$OUT/regression.log")"
}
if [ "${NW31X_BASE:-}" = 1 ]; then
  git rev-parse HEAD > "$OUT/head-before.txt" 2>/dev/null || echo "export of $BASE" > "$OUT/head-before.txt"
  regression
  cp "$OUT/regression-names.txt" "$NAMES"
  echo "BASE written"; exit 0
fi
[ -f "$REF_BIN" ] && [ "$(sha256sum < "$REF_BIN" | cut -c1-64)" = "$REF_SHA" ] || { echo "SETUP: $REF_BIN is not the pinned reference model_node"; exit 2; }
export NW31X_REF_BIN=$REF_BIN
SPEC=${NW31X_SPEC:-$(git log -1 --format=%H -- tests/nw31x/gate.sh)}

# 1
changed=$( { git diff --name-only "$BASE"; git ls-files --others --exclude-standard; } | sort -u)
allowed='^(moirai-interp/examples/model_node\.rs$|moirai-interp/Cargo\.toml$|adapters/interp/src/|adapters/interp/Cargo\.toml$|moirai-netstack(-node|-http|-start|-transport)?/(src/|Cargo\.toml$)|Cargo\.lock$|README\.md$|tests/nw31x/|adapters/interp/tests/nw31x_|moirai-interp/tests/nw31x_)'
wire='^moirai-netstack/src/(frame|log_payload|json|log_id)\.rs$'
outside=$(grep -vE "$allowed" <<<"$changed"; grep -E "$wire" <<<"$changed")
oracle=$( { git diff --name-only "$SPEC" -- tests/nw31x adapters/interp/tests moirai-interp/tests; git ls-files --others --exclude-standard -- tests/nw31x adapters/interp/tests moirai-interp/tests; } | sort -u)
if [ -n "$(echo -n "$outside" | tr -d '[:space:]')" ]; then bad change_set "outside the scope: $(echo $outside | head -c 600)"
elif [ -n "$oracle" ]; then bad change_set "oracle changed since $SPEC: $(echo $oracle | head -c 400)"
else echo "PASS change_set"; fi

# 2
entries() { awk '/^name = /{n=$3} /^version = /{print n, $3}' | sort -u; }
lost=$(comm -23 <(git show "$BASE:Cargo.lock" | entries) <(entries < Cargo.lock))
if [ -z "$lost" ]; then echo "PASS lock_keeps_every_base_entry"; else bad lock_keeps_every_base_entry "$(echo $lost | head -c 400)"; fi

# 3
nm -C --defined-only "$T/examples/model_node" > "$OUT/symbols.txt" 2>/dev/null || { echo "SETUP: nm failed"; exit 2; }
old=$(grep -E 'moirai_network::(generic|http_api|state_transfer|any_transport|composite|direct_transport|relay_transport|tcp_transport|zenoh_transport|transport|transport_config|log_replica|message|workload)::' "$OUT/symbols.txt" | grep -cvE ' moirai_network::workload::state_digest$')
need=""
for p in 'moirai_netstack_node::Node<moirai_netstack_interp::.*>::handle_transport_message' 'moirai_netstack_transport::' \
         'moirai_netstack_interp::InterpReplica as moirai_netstack::[a-z_:]*ReplicaPort>::adopt_transfer' \
         'moirai_netstack_interp::InterpReplica as moirai_netstack::[a-z_:]*ReplicaPort>::apply_remote'; do
  grep -qE "$p" "$OUT/symbols.txt" || need="$need [$p]"
done
if [ "$old" = 0 ] && [ -z "$need" ]; then echo "PASS structure"
else bad structure "$old symbols of moirai-network's node, HTTP API or transports; missing:$need"; fi

# 4, 5
regression
want=$(sort -u <<'EOF'
nw31x_shared_members nw31x_sibling_logs_share_one_member_table_as_model_node
nw31x_http_api nw31x_http_api_zenoh_equals_b35602e
nw31x_http_api nw31x_http_api_tcp_equals_b35602e
EOF
)
got=$(awk '{print $1, $NF}' "$OUT/regression-names.txt" | sort -u)
missing=$(comm -23 <(echo "$want") <(echo "$got"))
if [ -z "$missing" ]; then echo "PASS oracle_tests ($(echo "$want" | wc -l) of $(echo "$want" | wc -l))"
else bad oracle_tests "$(echo "$missing" | grep -c .) of $(echo "$want" | wc -l) not ok: $(echo $missing | head -c 600)"; fi
lost=$(comm -23 "$NAMES" "$OUT/regression-names.txt")
if [ "${NW31X_QUICK:-}" = 1 ]; then echo "NOT RUN regression_by_name (NW31X_QUICK)"; fail=1
elif [ -z "$lost" ]; then echo "PASS regression_by_name ($(wc -l < "$NAMES") names)"
else bad regression_by_name "$(echo "$lost" | grep -c .) lost: $(echo $lost | head -c 1200)"; fi
# 6
rs=$(grep -E '\.rs$' <<<"$changed")
fmt=$([ -z "$rs" ] || rustfmt --edition 2024 --check $rs 2>&1)
if [ -z "$fmt" ]; then echo "PASS fmt"; else bad fmt "$(echo $fmt | head -c 400)"; fi

[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
