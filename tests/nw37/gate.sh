#!/usr/bin/env bash
# NW.37 gate (vault spec/items/NW.37.md): two discovery-only nodes never both join as
# the first node of their session and diverge. Usage, from anywhere:
#   bash tests/nw37/gate.sh subset   the item's own checks; last line SUBSET PASS, exit 3
#   bash tests/nw37/gate.sh full     subset plus the whole-suite checks; exit 0 only when
#                                    every check passes
# Each check prints PASS or FAIL. Exit 1 when a check fails, 2 on a set-up error. It takes
# cargo.lock (and nodes.lock inside it) itself, as does tests/nw35/gate.sh, which it runs:
# never wrap it in either.
set -uo pipefail
export LC_ALL=C
export CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 RUSTUP_TOOLCHAIN=stable
MODE=${1:-}
[ "$MODE" = subset ] || [ "$MODE" = full ] || { echo "SETUP: usage: gate.sh subset|full"; exit 2; }
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE="$ROOT/tests/nw37"
BASE=608ebbc   # akira/moirai-network after NW.35
LOCKS=${NW37_LOCKS:-$HOME/.cache/cea-crdt-scratch}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$HOME/.cache/cea-crdt-scratch/NW.37/target}
SCRATCH=${NW37_SCRATCH:-$HOME/.cache/cea-crdt-scratch/NW.37/gate}
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
fail=0
report() { if [ "$2" = 0 ]; then echo "PASS $1"; else echo "FAIL $1${3:+: $3}"; fail=1; fi; }
cd "$ROOT" || exit 2
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG "$HOME/.cache" | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: disk: ${free} GB free"; exit 2; }
mkdir -p "$SCRATCH" "$CARGO_TARGET_DIR" || exit 2
changes() { { git diff --name-only "$BASE" -- "$@"; git status --porcelain --untracked-files=all -- "$@" | cut -c4-; } | sort -u; }

# 1. oracle_unchanged: no file under a tests/ folder changed after the newest commit whose
# subject starts "NW.37 oracle", and no #[test] or #[cfg(test)] line added or removed in
# any other .rs file since then.
first=$(git log -1 --format=%H --grep='^NW\.37 oracle' -- tests/nw37)
if [ -z "$first" ]; then
  report oracle_unchanged 1 "no NW.37 oracle commit"
else
  t=$({ git diff --name-only "$first" -- tests '*/tests/*'; git status --porcelain --untracked-files=all -- tests '*/tests/*' | cut -c4-; } | sort -u)
  inline=$(git diff "$first" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
  report oracle_unchanged "$([ -z "$t" ] && [ -z "$inline" ]; echo $?)" "$(echo $t) $inline"
fi

# 2. change_set since BASE: moirai-netstack-start, moirai-netstack-node, Cargo.lock, tests/nw37/.
stray=$(changes . | grep -Ev '^(moirai-netstack-(node|start)/|Cargo\.lock$|tests/nw37/)')
report change_set "$([ -z "$stray" ]; echo $?)" "$(echo $stray)"

# 3. fmt: rustfmt on every changed .rs file of those crates.
files=$(changes moirai-netstack-node moirai-netstack-start | grep -E '\.rs$' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
report fmt "$code" "$(head -n 3 <<<"$out")"

# 4. race_first, bootnode_restart, lone_first: tests/nw37/e2e.rs (with NW.35's e2e as its
# helpers) against this lane's run() node (tests/nw31k/node.rs, bootnode feature) and
# moirai-bootnode, in a network namespace with only loopback, under nodes.lock, 900 s at most.
ws="$SCRATCH/node"; rm -rf "$ws"; mkdir -p "$ws/src" || exit 2
cp tests/nw31k/node.rs "$ws/src/node.rs" && cp "$HERE/e2e.rs" "$ws/src/e2e.rs" && cp Cargo.lock "$ws/Cargo.lock" || exit 2
sed -e '/^\/\/!/d' -e 's/^fn main() {$/fn nw35_main() {/' tests/nw35/e2e.rs > "$ws/src/nw35.rs" || exit 2
grep -q '^fn nw35_main() {$' "$ws/src/nw35.rs" || { echo "SETUP: tests/nw35/e2e.rs has no fn main to rename"; exit 2; }
cat > "$ws/Cargo.toml" <<EOF
[package]
name = "nw37-node"
version = "0.0.0"
edition = "2024"
publish = false

[[bin]]
name = "nw37-node"
path = "src/node.rs"

[[bin]]
name = "nw37-e2e"
path = "src/e2e.rs"

[dependencies]
moirai-netstack-start = { path = "$ROOT/moirai-netstack-start", features = ["bootnode"] }
moirai-netstack-crdt = { path = "$ROOT/adapters/crdt" }
serde_json = "1.0"

[workspace]

[patch.crates-io]
zenoh = { path = "$ROOT/vendor/zenoh-1.10.1" }
EOF
node="$CARGO_TARGET_DIR/debug/nw37-node"; e2e="$CARGO_TARGET_DIR/debug/nw37-e2e"; bootnode="$CARGO_TARGET_DIR/debug/moirai-bootnode"
rm -f "$node" "$e2e" "$bootnode"
out=$(cd "$ws" && cargo_ build -j 2 --bin nw37-node --bin nw37-e2e 2>&1); code=$?
[ $code = 0 ] && [ -x "$node" ] && [ -x "$e2e" ] || { echo "SETUP: the node or the e2e does not build (exit $code): $(grep -E '^error' -A3 <<<"$out" | head -n 8)"; exit 2; }
out=$(cargo_ build -j 2 --locked -p moirai-bootnode --bin moirai-bootnode 2>&1); code=$?
[ $code = 0 ] && [ -x "$bootnode" ] || { echo "SETUP: moirai-bootnode does not build: $(grep -E '^error' <<<"$out" | head -n 2)"; exit 2; }
echo "  nw37-node $node sha256 $(sha256sum < "$node" | cut -d' ' -f1)"
rm -rf "$SCRATCH/run"; mkdir -p "$SCRATCH/run" || exit 2
out=$(env NW37_NODE_BIN="$node" NW37_BOOTNODE_BIN="$bootnode" NW37_DIR="$SCRATCH/run" NW37_FACTS="$SCRATCH/run/facts.json" \
  flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" timeout 900 unshare -rn sh -c 'ip link set lo up && exec "$0"' "$e2e" 2>&1); code=$?
echo "$out" | grep -E '^NW37 ' | grep -v 'E2E OK' | cut -c1-700 | sed 's/^/  /'
[ $code = 2 ] && { echo "SETUP: the e2e reported a set-up failure"; exit 2; }
# The last schedule's summary line shows the e2e ran to its end (a timeout is no result).
{ [ $code = 0 ] || [ $code = 1 ]; } && grep -qE '^NW37 lone_first (PASS|FAIL) [0-9]+/1$' <<<"$out" || { echo "SETUP: the e2e did not finish (exit $code)"; exit 2; }
sched() { grep -q "^NW37 $1 PASS " <<<"$out"; echo $?; }
report race_first "$([ "$(sched race_first)" = 0 ] && [ "$(sched race_first_forced)" = 0 ]; echo $?)" "$(grep -E '^NW37 race_first(_forced)? FAIL' <<<"$out" | tr '\n' ' ')"
report bootnode_restart "$(sched bootnode_restart)" "$(grep -E '^NW37 bootnode_restart FAIL' <<<"$out")"
report lone_first "$(sched lone_first)" "$(grep -E '^NW37 lone_first FAIL' <<<"$out")"

# 5. nw35 and nw34: tests/nw35/gate.sh in the same mode (it runs tests/nw34/gate.sh, 7 of 7
# and 9 of 9, and in full mode the thirteen packages and NW.32a's e2e). Its oracle_unchanged
# and change_set checks see tests/nw37/ and are replaced by checks 1 and 2 above; every
# other check of it must PASS.
out=$(NW35_SCRATCH="$SCRATCH/nw35" NW35_LOCKS="$LOCKS" bash tests/nw35/gate.sh "$MODE" 2>&1); code=$?
echo "$out" | grep -E '^(PASS|FAIL|SETUP|NW35_GATE|  NW35 |  nw34: (PASS|FAIL)|  NW32A )' | cut -c1-600 | sed 's/^/  nw35: /'
[ $code = 2 ] && { echo "SETUP: tests/nw35/gate.sh: $(grep -E '^SETUP' <<<"$out" | head -n 2)"; exit 2; }
want35="fmt nw35_e2e"; [ "$MODE" = full ] && want35="$want35 tests_by_name nw32a_e2e"
miss=""; for c in $want35; do grep -qx "PASS $c" <<<"$out" || miss="$miss $c"; done
report nw35 "$([ -z "$miss" ]; echo $?)" "exit $code, not PASS:$miss"
report nw34 "$(grep -qx 'PASS nw34' <<<"$out"; echo $?)" "$(grep -E '^FAIL nw34' <<<"$out")"

if [ "$MODE" = subset ]; then
  echo "NW37_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  exit 1
fi

# 6. tests_by_name (full): every test ok at BASE (names-608ebbc.txt, from NW.35's full run at
# 608ebbc) is ok in the run tests/nw35/gate.sh full just made (its tests.log), not rerun.
log="$SCRATCH/nw35/tests.log"
[ -s "$log" ] || { echo "SETUP: no $log from tests/nw35/gate.sh full"; exit 2; }
oks=$(bash "$ROOT/tests/nw32a/names.sh" < "$log")
want=$(sort -u "$HERE/names-608ebbc.txt")
lost=$(comm -23 <(echo "$want") <(echo "$oks"))
report tests_by_name "$([ -z "$lost" ]; echo $?)" "$(printf '%s' "$lost" | grep -c .) of $(echo "$want" | grep -c .) not ok: $(echo $lost | head -c 600)"

echo "NW37_GATE full fail=$fail"
[ $fail = 0 ]
