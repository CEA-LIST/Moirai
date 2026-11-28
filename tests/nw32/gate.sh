#!/usr/bin/env bash
# NW.32 gate (vault spec/items/NW.32.md): model_node, moirai-interp (feature network) and
# moirai-netstack-interp link no moirai-network; discovery, the dashboard sink and QueryableLog
# come from a moirai-netstack crate; model_node's bootnode registration and dashboard records
# equal model_node at 853b46f's. Checks, each PASS or FAIL:
#  1 change_set: since 853b46f only the paths in ALLOWED change outside the oracle files, never
#    moirai-netstack's wire v1 files; the oracle files are as at this gate's commit.
#  2 lock: no package of 853b46f's lock is lost or moved, and no registry package is added
#    (a new entry is a workspace path crate).
#  3 no_network_dep: the normal and build dependency trees of moirai-interp --features network
#    and of moirai-netstack-interp hold no moirai-network.
#  4 structure: the model_node binary (debug, nm -C) holds no moirai_network:: symbol, and holds
#    a moirai_netstack* crate's <..Discovery>::spawn, <..DashboardSink<..>>::spawn and
#    <.. as ..QueryableLog>::query_state_json.
#  5 oracle_tests: the three nw32 tests are ok, by name.
#  6 regression_by_name: every test ok at 853b46f (base-853b46f-names.txt) is ok in the same run.
#  7 fmt: rustfmt --check on every changed .rs file.
# Exit 0 only when all pass, 1 when one fails, 2 on a set-up error. Takes cargo.lock and then
# nodes.lock itself: never wrap it in either.
# NW32_QUICK=1 runs checks 1 to 5 and 7 with the nw32 test target only, marks 6 NOT RUN and
# never passes. NW32_PREFIX (default moirai_netstack[a-z_]*) is check 4's crate pattern; the spec
# calibrates check 4 on 853b46f with NW32_PREFIX=moirai_network NW32_STRUCTURE_ONLY=1.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/nw32
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${NW32_OUT:-$LOCKS/NW.32/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/NW.32/target}
export TMPDIR=$LOCKS/NW.27/work/nw32
export ED16A_DESCRIPTOR=$ROOT/moirai-interp/tests/fixtures/ed16a/notation.metamodel.json
export NW27_LOOPBACK_SHIM=$LOCKS/NW.32/loopback.so
T=$CARGO_TARGET_DIR/debug
BASE=853b46f
NAMES=$HERE/base-853b46f-names.txt
REF_BIN=${NW32_REF_BIN:-$LOCKS/bin/model_node-853b46f}
REF_SHA=5f1e630402a7527f3fc5c7ef1a21d38fea0639f2c0cc0841693255df895264f6
X_REF_BIN=$LOCKS/bin/model_node-b35602e
X_REF_SHA=4258d22d7d687019dff301cafea2549c02c74eae7c9ca2b594bcaa3bf8734bf6
PREFIX=${NW32_PREFIX:-'moirai_netstack[a-z_]*'}
ORACLE="$HERE moirai-interp/tests/nw32_bootnode_dashboard.rs"
ALLOWED='^(moirai-interp/examples/model_node\.rs|moirai-interp/src/(network|lib)\.rs|moirai-interp/Cargo\.toml|adapters/interp/src/.*|adapters/interp/Cargo\.toml|moirai-netstack[a-z-]*/(src/.*|Cargo\.toml)|moirai-network/src/query\.rs|moirai-network/Cargo\.toml|Cargo\.toml|Cargo\.lock|README\.md)$'
WIRE='^moirai-netstack/src/(frame|log_payload|json|log_id)\.rs$'
mkdir -p "$OUT" "$TMPDIR" "$CARGO_TARGET_DIR" || exit 2
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
git rev-parse HEAD > "$OUT/head.txt"
[ -e target ] || ln -s "$CARGO_TARGET_DIR" target || exit 2
flock "$LOCKS/cargo.lock" nice -n 10 cargo build -j 2 --locked --workspace --bins --examples > "$OUT/build.log" 2>&1 \
  || { echo "SETUP: build failed, see $OUT/build.log"; tail -n 20 "$OUT/build.log"; exit 2; }
sha256sum "$T/examples/model_node" > "$OUT/model_node.sha256"

structure() {
  nm -C --defined-only "$T/examples/model_node" > "$OUT/symbols.txt" 2>/dev/null || { echo "SETUP: nm failed"; exit 2; }
  local old need="" p
  old=$(grep -c 'moirai_network::' "$OUT/symbols.txt")
  [ "$PREFIX" = moirai_network ] && old=0
  for p in "<$PREFIX::([a-z_]+::)*Discovery>::spawn$" "<$PREFIX::([a-z_]+::)*DashboardSink<.*>>::spawn$" \
           " as $PREFIX::([a-z_]+::)*QueryableLog>::query_state_json$"; do
    grep -qE "$p" "$OUT/symbols.txt" || need="$need [$p]"
  done
  if [ "$old" = 0 ] && [ -z "$need" ]; then echo "PASS structure"
  else bad structure "$old moirai_network:: symbols; missing:$need"; fi
}
if [ "${NW32_STRUCTURE_ONLY:-}" = 1 ]; then structure; [ "$fail" = 0 ] && exit 3; exit 1; fi

# 1
changed=$( { git diff --name-only "$BASE"; git ls-files --others --exclude-standard; } | sort -u | grep -vE "^($HERE/|moirai-interp/tests/nw32_bootnode_dashboard\.rs$)")
outside=$(grep -vE "$ALLOWED" <<<"$changed"; grep -E "$WIRE" <<<"$changed")
SPEC=${NW32_SPEC:-$(git log -1 --format=%H -- "$HERE/gate.sh")}
# shellcheck disable=SC2086
oracle=$( { git diff --name-only "$SPEC" -- $ORACLE; git ls-files --others --exclude-standard -- $ORACLE; } | sort -u)
if [ -n "$(echo -n "$outside" | tr -d '[:space:]')" ]; then bad change_set "outside the scope: $(echo $outside | head -c 600)"
elif [ -n "$oracle" ]; then bad change_set "oracle changed since $SPEC: $(echo $oracle | head -c 400)"
else echo "PASS change_set"; fi

# 2
entries() { awk '/^name = /{n=$3} /^version = /{print n, $3}' | sort -u; }
registry() { awk '/^\[\[package\]\]/{if(n!="" && s!="") print n, v; n=""; v=""; s=""} /^name = /{n=$3} /^version = /{v=$3} /^source = /{s=$3} END{if(n!="" && s!="") print n, v}' | sort -u; }
lost=$(comm -23 <(git show "$BASE:Cargo.lock" | entries) <(entries < Cargo.lock))
added=$(comm -13 <(git show "$BASE:Cargo.lock" | registry) <(registry < Cargo.lock))
if [ -z "$lost$added" ]; then echo "PASS lock"; else bad lock "lost: $(echo $lost | head -c 300); registry added: $(echo $added | head -c 300)"; fi

# 3
deps=""
for p in "-p moirai-interp --features network" "-p moirai-netstack-interp"; do
  # shellcheck disable=SC2086
  cargo tree --locked -e normal,build $p --prefix none > "$OUT/tree.txt" 2>&1 || { echo "SETUP: cargo tree $p failed"; exit 2; }
  grep -q '^moirai-network ' "$OUT/tree.txt" && deps="$deps [$p]"
done
if [ -z "$deps" ]; then echo "PASS no_network_dep"; else bad no_network_dep "moirai-network in the normal tree of:$deps"; fi

# 4
structure

# 5, 6
for b in "$REF_BIN:$REF_SHA" "$X_REF_BIN:$X_REF_SHA"; do
  [ -f "${b%%:*}" ] && [ "$(sha256sum < "${b%%:*}" | cut -c1-64)" = "${b##*:}" ] || { echo "SETUP: ${b%%:*} is not the pinned reference model_node"; exit 2; }
done
cc -shared -fPIC -O2 -o "$NW27_LOOPBACK_SHIM" tests/nw31y/loopback.c -ldl || { echo "SETUP: the loopback adapter does not build"; exit 2; }
export MOIRAI_E2E_INTERP_NODE_BIN=$T/examples/model_node MOIRAI_E2E_ROUTER_BIN=$T/moirai-router NW31I_ROUTER_BIN=$T/moirai-netstack-router \
  MOIRAI_E2E_RELAY_BIN=$T/moirai-relay MOIRAI_E2E_BOOTNODE_BIN=$T/moirai-bootnode NW31X_REF_BIN=$X_REF_BIN NW32_REF_BIN=$REF_BIN
run=(--workspace)
[ "${NW32_QUICK:-}" = 1 ] && run=(-p moirai-interp --test nw32_bootnode_dashboard)
env -u MOIRAI_TRANSPORT -u ZENOH_SCOUTING -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG -u BOOTNODE_URL -u PEERS -u RUST_LOG -u DASHBOARD_URL \
  flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo test -j 2 --locked --no-fail-fast "${run[@]}" -- --test-threads=1 > "$OUT/workspace.log" 2>&1
echo "RUN-EXIT $?" >> "$OUT/workspace.log"
bash tests/nw31o/names.sh < "$OUT/workspace.log" > "$OUT/workspace-names.txt"
echo "run: ok $(wc -l < "$OUT/workspace-names.txt"), FAILED $(grep -cE '^test .* \.\.\. FAILED$' "$OUT/workspace.log")"
want=$(sort -u <<'EOF'
nw32_bootnode_dashboard nw32_bootnode_registration_reconcile_and_leave_equal_853b46f
nw32_bootnode_dashboard nw32_bootnode_defaults_and_advertise_addr_equal_853b46f
nw32_bootnode_dashboard nw32_dashboard_records_equal_853b46f
EOF
)
missing=$(comm -23 <(echo "$want") <(awk '{print $1, $NF}' "$OUT/workspace-names.txt" | sort -u))
if [ -z "$missing" ]; then echo "PASS oracle_tests (3 of 3)"
else bad oracle_tests "$(echo "$missing" | grep -c .) of 3 not ok: $(echo $missing | head -c 400)"; fi
if [ "${NW32_QUICK:-}" = 1 ]; then echo "NOT RUN regression_by_name (NW32_QUICK)"; fail=1
else
  lost=$(comm -23 "$NAMES" "$OUT/workspace-names.txt")
  if [ -z "$lost" ]; then echo "PASS regression_by_name ($(wc -l < "$NAMES") names)"
  else bad regression_by_name "$(echo "$lost" | grep -c .) lost: $(echo $lost | head -c 1200)"; fi
fi

# 7
rs=$(grep -E '\.rs$' <<<"$changed")
# shellcheck disable=SC2086
fmt=$([ -z "$rs" ] || rustfmt --edition 2024 --check $rs 2>&1)
if [ -z "$fmt" ]; then echo "PASS fmt"; else bad fmt "$(echo $fmt | head -c 400)"; fi

[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
