#!/usr/bin/env bash
# NW.35 gate (vault spec/items/NW.35.md): join before write for a node started by
# moirai_netstack_start::run with BOOTNODE_URL and no PEERS. Usage, from anywhere:
#   bash tests/nw35/gate.sh subset   the item's own checks; last line SUBSET PASS, exit 3
#   bash tests/nw35/gate.sh full     subset plus the whole-suite checks; exit 0 only when
#                                    every check passes
# Each check prints PASS or FAIL. Exit 1 when a check fails, 2 on a set-up error. It takes
# cargo.lock (and nodes.lock inside it) itself, as does tests/nw34/gate.sh, which it runs:
# never wrap it in either.
set -uo pipefail
export LC_ALL=C
export CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 RUSTUP_TOOLCHAIN=stable
MODE=${1:-}
[ "$MODE" = subset ] || [ "$MODE" = full ] || { echo "SETUP: usage: gate.sh subset|full"; exit 2; }
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE="$ROOT/tests/nw35"
BASE=7fd5a44   # akira/moirai-network 0b157b7 plus NW.34's oracle
ARACHNE_COMMIT=693dcb2
ARACHNE_REPO=${NW35_ARACHNE_REPO:-$HOME/Documents/Projects/cea-crdt/repos/arachne}
LOCKS=${NW35_LOCKS:-$HOME/.cache/cea-crdt-scratch}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$HOME/.cache/cea-crdt-scratch/NW.35/target}
SCRATCH=${NW35_SCRATCH:-$HOME/.cache/cea-crdt-scratch/NW.35/gate}
P13=(-p moirai-protocol -p moirai-crdt -p moirai-fuzz -p moirai-macros -p moirai-netstack -p moirai-netstack-testkit -p moirai-netstack-transport -p moirai-netstack-crdt -p moirai-netstack-node -p moirai-netstack-http -p moirai-netstack-router -p moirai-netstack-start -p moirai-bootnode)
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
cargo_nodes() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
fail=0
report() { if [ "$2" = 0 ]; then echo "PASS $1"; else echo "FAIL $1${3:+: $3}"; fail=1; fi; }
cd "$ROOT" || exit 2
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG "$HOME/.cache" | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: disk: ${free} GB free"; exit 2; }
mkdir -p "$SCRATCH" "$CARGO_TARGET_DIR" || exit 2
changes() { { git diff --name-only "$BASE" -- "$@"; git status --porcelain --untracked-files=all -- "$@" | cut -c4-; } | sort -u; }

# 1. oracle_unchanged: no file under a tests/ folder changed after the newest commit whose
# subject starts "NW.35 oracle", and no #[test] or #[cfg(test)] line added or removed in
# any other .rs file since then.
first=$(git log -1 --format=%H --grep='^NW\.35 oracle' -- tests/nw35)
if [ -z "$first" ]; then
  report oracle_unchanged 1 "no NW.35 oracle commit"
else
  t=$({ git diff --name-only "$first" -- tests '*/tests/*'; git status --porcelain --untracked-files=all -- tests '*/tests/*' | cut -c4-; } | sort -u)
  inline=$(git diff "$first" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
  report oracle_unchanged "$([ -z "$t" ] && [ -z "$inline" ]; echo $?)" "$(echo $t) $inline"
fi

# 2. change_set since BASE: moirai-netstack-node, moirai-netstack-start and moirai-netstack
# (src and manifest), Cargo.lock, and the oracle files of NW.35 and of NW.34's re-ruling.
stray=$(changes . | grep -Ev '^(moirai-netstack(-node|-start)?/(src/|Cargo\.toml$)|Cargo\.lock$|tests/nw35/|adapters/crdt/tests/nw34_discovery_membership\.rs$)')
report change_set "$([ -z "$stray" ]; echo $?)" "$(echo $stray)"

# 3. fmt: rustfmt on every changed .rs file of those crates.
files=$(changes moirai-netstack moirai-netstack-node moirai-netstack-start | grep -E '\.rs$' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
report fmt "$code" "$(head -n 3 <<<"$out")"

# 4. nw34: NW.34's gate, unchanged but for the re-ruling, exits 0: 7 of 7 in-process tests,
# 9 of 9 schedules (the members arm and the model_node column included).
out=$(NW34_SCRATCH="$SCRATCH/nw34" NW34_MODEL_TARGET="$SCRATCH/../target-ms" bash tests/nw34/gate.sh 2>&1); code=$?
echo "$out" | grep -E '^(PASS|FAIL|SETUP|  NW34 )' | cut -c1-600 | sed 's/^/  nw34: /'
[ $code = 2 ] && { echo "SETUP: tests/nw34/gate.sh: $(grep -E '^SETUP' <<<"$out" | head -n 2)"; exit 2; }
report nw34 "$([ $code = 0 ] && grep -qx 'NW34_GATE fail=0' <<<"$out" && grep -qx 'PASS in_process' <<<"$out" && grep -qx 'PASS e2e' <<<"$out"; echo $?)" "exit $code"

# 5. nw35_e2e: tests/nw35/e2e.rs against this lane's run() node (tests/nw31k/node.rs,
# bootnode feature) and moirai-bootnode, in a network namespace with only loopback,
# under nodes.lock, 600 s at most.
ws="$SCRATCH/node"; rm -rf "$ws"; mkdir -p "$ws/src" || exit 2
cp tests/nw31k/node.rs "$ws/src/node.rs" && cp "$HERE/e2e.rs" "$ws/src/e2e.rs" && cp Cargo.lock "$ws/Cargo.lock" || exit 2
cat > "$ws/Cargo.toml" <<EOF
[package]
name = "nw35-node"
version = "0.0.0"
edition = "2024"
publish = false

[[bin]]
name = "nw35-node"
path = "src/node.rs"

[[bin]]
name = "nw35-e2e"
path = "src/e2e.rs"

[dependencies]
moirai-netstack-start = { path = "$ROOT/moirai-netstack-start", features = ["bootnode"] }
moirai-netstack-crdt = { path = "$ROOT/adapters/crdt" }
serde_json = "1.0"

[workspace]

[patch.crates-io]
zenoh = { path = "$ROOT/vendor/zenoh-1.10.1" }
EOF
node="$CARGO_TARGET_DIR/debug/nw35-node"; e2e="$CARGO_TARGET_DIR/debug/nw35-e2e"; bootnode="$CARGO_TARGET_DIR/debug/moirai-bootnode"
rm -f "$node" "$e2e" "$bootnode"
out=$(cd "$ws" && cargo_ build -j 2 --bin nw35-node --bin nw35-e2e 2>&1); code=$?
[ $code = 0 ] && [ -x "$node" ] && [ -x "$e2e" ] || { echo "SETUP: the node or the e2e does not build (exit $code): $(grep -E '^error' -A3 <<<"$out" | head -n 8)"; exit 2; }
out=$(cargo_ build -j 2 --locked -p moirai-bootnode --bin moirai-bootnode 2>&1); code=$?
[ $code = 0 ] && [ -x "$bootnode" ] || { echo "SETUP: moirai-bootnode does not build: $(grep -E '^error' <<<"$out" | head -n 2)"; exit 2; }
echo "  nw35-node $node sha256 $(sha256sum < "$node" | cut -d' ' -f1)"
rm -rf "$SCRATCH/run"; mkdir -p "$SCRATCH/run" || exit 2
out=$(env NW35_NODE_BIN="$node" NW35_BOOTNODE_BIN="$bootnode" NW35_DIR="$SCRATCH/run" NW35_FACTS="$SCRATCH/run/facts.json" \
  flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" timeout 600 unshare -rn sh -c 'ip link set lo up && exec "$0"' "$e2e" 2>&1); code=$?
echo "$out" | grep -E '^NW35 ' | grep -v 'E2E OK' | cut -c1-700 | sed 's/^/  /'
[ $code = 2 ] && { echo "SETUP: the e2e reported a set-up failure"; exit 2; }
report nw35_e2e "$([ $code = 0 ] && [ "$(grep -E '^NW35' <<<"$out" | tail -n 1)" = "NW35 E2E OK" ]; echo $?)" "exit $code"

if [ "$MODE" = subset ]; then
  echo "NW35_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  exit 1
fi

# 6. tests_by_name (full): every test ok at BASE (names-7fd5a44.txt: thirteen packages,
# the router built, one test thread, under nodes.lock) is ok now.
router="$CARGO_TARGET_DIR/debug/moirai-netstack-router"; rm -f "$router"
cargo_ build -j 2 --locked -p moirai-netstack-router --bin moirai-netstack-router > "$SCRATCH/router.log" 2>&1
cargo_ test -j 2 --locked --no-run "${P13[@]}" > "$SCRATCH/tests-build.log" 2>&1
NW31I_ROUTER_BIN="$router" NW31I_DIR="$SCRATCH/start-run" cargo_nodes test -j 2 --locked --no-fail-fast "${P13[@]}" -- --test-threads=1 > "$SCRATCH/tests.log" 2>&1; code=$?
oks=$(bash "$ROOT/tests/nw32a/names.sh" < "$SCRATCH/tests.log")
want=$(sort -u "$HERE/names-7fd5a44.txt")
lost=$(comm -23 <(echo "$want") <(echo "$oks"))
report tests_by_name "$([ -z "$lost" ]; echo $?)" "exit $code; $(printf '%s' "$lost" | grep -c .) of $(echo "$want" | grep -c .) not ok: $(echo $lost | head -c 600) $(grep -E '^error' "$SCRATCH/tests-build.log" | head -n 2)"

# 7. nw32a_e2e (full): NW.32a's e2e phases bootnode, zenoh_refusal and dashboard_failure on
# the Arachne-generated node, built as tests/nw32a/gate.sh builds it (its diff_* phases need
# model_node 853b46f, which is not run here; the spec says why).
git -C "$ARACHNE_REPO" cat-file -e "$ARACHNE_COMMIT^{commit}" || { echo "SETUP: $ARACHNE_COMMIT is not in $ARACHNE_REPO"; exit 2; }
arch="$SCRATCH/arachne-$ARACHNE_COMMIT"; gen="$SCRATCH/gen"; ws="$SCRATCH/node32a"; atarget="$SCRATCH/../target-arachne"
rm -rf "$arch" "$gen" "$ws"; mkdir -p "$arch" "$ws/src" || exit 2
git -C "$ARACHNE_REPO" archive "$ARACHNE_COMMIT" | tar -x -C "$arch" || { echo "SETUP: git archive $ARACHNE_COMMIT"; exit 2; }
out=$(cd "$arch" && CARGO_TARGET_DIR="$atarget" cargo_ build -j 2 --locked -p arachne-cli 2>&1); code=$?
[ $code = 0 ] && [ -x "$atarget/debug/arachne" ] || { echo "SETUP: arachne-cli does not build (exit $code): $(grep -E '^error' <<<"$out" | head -n 2)"; exit 2; }
out=$("$atarget/debug/arachne" generate "$arch/examples/json.ecore" -o "$gen" -p nw31j-json --moirai-path "$ROOT" 2>&1) && [ -f "$gen/Cargo.toml" ] || { echo "SETUP: arachne generate: $(tail -n 3 <<<"$out")"; exit 2; }
cp tests/nw31j/node.rs "$ws/src/node.rs" && cp tests/nw32a/e2e.rs "$ws/src/e2e.rs" && cp Cargo.lock "$ws/Cargo.lock" || exit 2
cat > "$ws/Cargo.toml" <<EOF
[package]
name = "nw32a-node"
version = "0.0.0"
edition = "2024"
publish = false

[[bin]]
name = "nw32a-node"
path = "src/node.rs"

[[bin]]
name = "nw32a-e2e"
path = "src/e2e.rs"

[dependencies]
nw31j-json = { path = "$gen", default-features = false, features = ["serde"] }
moirai-netstack-start = { path = "$ROOT/moirai-netstack-start", features = ["bootnode", "dashboard"] }
moirai-netstack-crdt = { path = "$ROOT/adapters/crdt" }
serde_json = "1.0"
serde = { version = "1.0", features = ["derive"] }

[workspace]

[patch.crates-io]
zenoh = { path = "$ROOT/vendor/zenoh-1.10.1" }
EOF
n32="$CARGO_TARGET_DIR/debug/nw32a-node"; e32="$CARGO_TARGET_DIR/debug/nw32a-e2e"; rm -f "$n32" "$e32"
out=$(cd "$ws" && cargo_ build -j 2 --bin nw32a-node --bin nw32a-e2e 2>&1); code=$?
[ $code = 0 ] && [ -x "$n32" ] && [ -x "$e32" ] || { echo "SETUP: the NW.32a node does not build (exit $code): $(grep -E '^error' -A 3 <<<"$out" | head -n 8)"; exit 2; }
out=$(env NW32A_NODE_BIN="$n32" NW32A_REF_BIN=/nonexistent-not-run NW32A_BOOTNODE_BIN="$bootnode" NW32A_DIR="$SCRATCH/run32a" NW32A_ONLY=bootnode,zenoh_refusal,dashboard_failure \
  flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" timeout 420 unshare -rn sh -c 'ip link set lo up && exec "$0"' "$e32" 2>&1); code=$?
echo "$out" | grep -E '^NW32A ' | cut -c1-700 | sed 's/^/  /'
[ $code = 2 ] && { echo "SETUP: the NW.32a e2e reported a set-up failure"; exit 2; }
p=0; for ph in bootnode zenoh_refusal dashboard_failure; do grep -qx "NW32A $ph PASS" <<<"$out" || p=1; done
report nw32a_e2e "$([ $code = 0 ] && [ $p = 0 ]; echo $?)" "exit $code"

echo "NW35_GATE full fail=$fail"
[ $fail = 0 ]
