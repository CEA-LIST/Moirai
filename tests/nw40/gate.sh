#!/usr/bin/env bash
# NW.40 gate (vault spec/items/NW.40.md): the netstack line ready for the pull request.
# Usage, from anywhere:
#   bash tests/nw40/gate.sh subset   the item's own checks; last line SUBSET PASS, exit 3
#   bash tests/nw40/gate.sh full     subset with tests/nw37/gate.sh full instead of subset,
#                                    plus tests_by_name; exit 0 only when every check passes
# Each check prints PASS or FAIL. Exit 1 when a check fails, 2 on a set-up error. It takes
# cargo.lock (and nodes.lock inside it) itself, as tests/nw37/gate.sh does, which it runs
# after its own checks: never wrap it in either.
set -uo pipefail
export LC_ALL=C
export CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 RUSTUP_TOOLCHAIN=stable
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
MODE=${1:-}
[ "$MODE" = subset ] || [ "$MODE" = full ] || { echo "SETUP: usage: gate.sh subset|full"; exit 2; }
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE="$ROOT/tests/nw40"
BASE=7bbdc9a   # akira/moirai-network after NW.37
LOCKS=${NW40_LOCKS:-$HOME/.cache/cea-crdt-scratch}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$HOME/.cache/cea-crdt-scratch/targets/pr-line}
SCRATCH=${NW40_SCRATCH:-$HOME/.cache/cea-crdt-scratch/NW.40/gate}
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
fail=0
report() { if [ "$2" = 0 ]; then echo "PASS $1"; else echo "FAIL $1${3:+: $3}"; fail=1; fi; }
cd "$ROOT" || exit 2
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
for t in jq curl unshare flock rustfmt; do command -v $t >/dev/null || { echo "SETUP: $t missing"; exit 2; }; done
free=$(df --output=avail -BG "$HOME/.cache" | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: disk: ${free} GB free"; exit 2; }
mkdir -p "$SCRATCH" "$CARGO_TARGET_DIR" || exit 2
changes() { { git diff --name-only "$BASE" -- "$@"; git status --porcelain --untracked-files=all -- "$@" | cut -c4-; } | sort -u; }
untracked() { git status --porcelain --untracked-files=all -- "$@" | sed -n 's/^?? //p'; }

# 1. oracle_unchanged: no file under a tests/ folder changed after the newest commit whose
# subject starts "NW.40 oracle", and no #[test] or #[cfg(test)] line added or removed in any
# other .rs file since then, new untracked files included.
first=$(git log -1 --format=%H --grep='^NW\.40 oracle' -- tests/nw40)
if [ -z "$first" ]; then
  report oracle_unchanged 1 "no NW.40 oracle commit"
else
  t=$({ git diff --name-only "$first" -- tests '*/tests/*'; git status --porcelain --untracked-files=all -- tests '*/tests/*' | cut -c4-; } | sort -u)
  inline=$( { git diff "$first" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' ':(exclude)vendor' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]';
             untracked '*.rs' | grep -Ev '(^|/)tests/|^vendor/' | while read -r f; do grep -lE '#\[(cfg\(test\)|test)\]' "$f"; done; } | head -n 3)
  report oracle_unchanged "$([ -z "$t" ] && [ -z "$inline" ]; echo $?)" "$(echo $t) $inline"
fi

# 2. change_set since BASE.
stray=$(changes . | grep -Ev '^(README\.md|Cargo\.toml|Cargo\.lock|moirai-netstack[a-z-]*/(src/.*|Cargo\.toml)|adapters/crdt/(src/.*|Cargo\.toml)|moirai-bootnode/(src/.*|Cargo\.toml)|moirai-dashboard/.*|tests/nw40/.*|moirai-netstack-start/tests/nw40_[a-z_]*\.rs)$')
report change_set "$([ -z "$stray" ]; echo $?)" "$(echo $stray)"

# 3. comments_only: in adapters/crdt and moirai-bootnode every changed line of a .rs file
# is a // comment or blank, and of a Cargo.toml a # comment or blank.
code=$( { git diff -U0 "$BASE" -- 'adapters/crdt/*.rs' 'moirai-bootnode/*.rs' | grep -E '^[+-]' | grep -Ev '^(\+\+\+|---) ' | cut -c2- | grep -Ev '^[[:space:]]*(//.*)?$';
          git diff -U0 "$BASE" -- adapters/crdt/Cargo.toml moirai-bootnode/Cargo.toml | grep -E '^[+-]' | grep -Ev '^(\+\+\+|---) ' | cut -c2- | grep -Ev '^[[:space:]]*(#.*)?$';
          untracked adapters/crdt moirai-bootnode; } | head -n 3)
report comments_only "$([ -z "$code" ]; echo $?)" "$code"

# 4. fmt: rustfmt --check, at the crate's edition, on every changed .rs file outside tests/.
bad=""
for f in $(changes . | grep -E '\.rs$' | grep -Ev '^(tests|vendor)/'); do
  [ -f "$f" ] || continue
  d=$(dirname "$f"); while [ "$d" != . ] && [ ! -f "$d/Cargo.toml" ]; do d=$(dirname "$d"); done
  ed=$(sed -n 's/^edition *= *"\([0-9]*\)".*/\1/p' "$d/Cargo.toml" | head -n 1)
  rustfmt --check --edition "${ed:-2024}" "$f" >/dev/null 2>&1 || bad="$bad $f"
done
report fmt "$([ -z "$bad" ]; echo $?)" "$bad"

# 5. docs_clean: no tracked or new file outside tests/, vendor/ and fixtures names
# moirai-network, moirai_network, crate::discovery or experiments/.
hits=$(git grep --untracked -nE 'moirai-network|moirai_network|crate::discovery|experiments/' -- . ':!vendor' ':!tests' ':!*/tests/*' ':!*/fixtures/*' ':!*/testdata/*' | head -n 5)
report docs_clean "$([ -z "$hits" ]; echo $?)" "$hits"

# 6. readme: the network stack section (from "## Network stack" to the next "## ") states
# the features off by default, the variables, the join rule and lists both binaries; the
# whole README names no item id, no commit hash (a 7 to 40 character hex word with a letter
# and a digit) and no model_node.
sec=$(awk '/^## Network stack/{on=1; print; next} on && /^## /{exit} on' README.md)
why=""
for v in BOOTNODE_URL SESSION_ID ADVERTISE_ADDR RECONCILE_SECS DASHBOARD_URL '`bootnode`' '`dashboard`'; do grep -qF -- "$v" <<<"$sec" || why="$why no $v;"; done
grep -qi 'off by default' <<<"$sec" || why="$why no 'off by default';"
for b in moirai-bootnode moirai-dashboard; do grep -qE "^- \`$b\`" <<<"$sec" || why="$why no list item $b;"; done
grep -E 'BOOTNODE_URL' <<<"$sec" | grep -wE 'PEERS' | grep -i 'three' | grep -i 'roster' | grep -qi 'refus' || why="$why no join rule line (BOOTNODE_URL, PEERS, three, roster, refus);"
ids=$(grep -noE '\b(NW|GV)\.[0-9][0-9a-z]*' README.md | head -n 3 | tr '\n' ' ')
[ -z "$ids" ] || why="$why item ids: $ids;"
hex=$(grep -noE '\b[0-9a-f]{7,40}\b' README.md | grep -E ':[0-9a-f]*[a-f][0-9a-f]*$' | grep -E ':[0-9a-f]*[0-9][0-9a-f]*$' | head -n 3 | tr '\n' ' ')
[ -z "$hex" ] || why="$why hashes: $hex;"
grep -q 'model_node' README.md && why="$why model_node;"
report readme "$([ -z "$why" ]; echo $?)" "$why"

# 7. sink: moirai-netstack-start/tests/nw40_sink.rs, two tests, dashboard feature.
out=$(cargo_ test -j 2 --locked -p moirai-netstack-start --features dashboard --test nw40_sink 2>&1); code=$?
grep -E '^test |^test result' <<<"$out" | sed 's/^/  sink: /'
report sink "$([ $code = 0 ] && grep -q '^test result: ok. 2 passed' <<<"$out"; echo $?)" "exit $code $(grep -E '^error' -A3 <<<"$out" | head -n 4)"

# 8. dashboard: moirai-dashboard is a package of this workspace with no moirai-network and
# no path dependency outside this repository, and the end to end (dashboard_e2e.sh) passes
# inside unshare -rn under nodes.lock, 300 s at most.
why=""
tree=$(cargo_ tree -j 2 --locked -p moirai-dashboard -e all --prefix none 2>&1); tcode=$?
if [ $tcode != 0 ]; then why="cargo tree -p moirai-dashboard: $(grep -E '^error' <<<"$tree" | head -n 1);"
else
  grep -qE 'moirai[-_]network' <<<"$tree" && why="$why depends on moirai-network;"
  outside=$(grep -oE '\(/[^)]*\)' <<<"$tree" | tr -d '()' | sort -u | grep -v "^$ROOT/" | head -n 2)
  [ -z "$outside" ] || why="$why path dependency outside the repository: $outside;"
fi
ws="$SCRATCH/node"; rm -rf "$ws"; mkdir -p "$ws/src" || exit 2
cp tests/nw31k/node.rs "$ws/src/node.rs" && cp Cargo.lock "$ws/Cargo.lock" || exit 2
cat > "$ws/Cargo.toml" <<EOF
[package]
name = "nw40-node"
version = "0.0.0"
edition = "2024"
publish = false

[[bin]]
name = "nw40-node"
path = "src/node.rs"

[dependencies]
moirai-netstack-start = { path = "$ROOT/moirai-netstack-start", features = ["dashboard"] }
moirai-netstack-crdt = { path = "$ROOT/adapters/crdt" }

[workspace]

[patch.crates-io]
zenoh = { path = "$ROOT/vendor/zenoh-1.10.1" }
EOF
node="$CARGO_TARGET_DIR/debug/nw40-node"; dash="$CARGO_TARGET_DIR/debug/moirai-dashboard"
rm -f "$node" "$dash"
out=$(cd "$ws" && cargo_ build -j 2 --bin nw40-node 2>&1); code=$?
[ $code = 0 ] && [ -x "$node" ] || { echo "SETUP: the node does not build (exit $code): $(grep -E '^error' -A3 <<<"$out" | head -n 8)"; exit 2; }
echo "  nw40-node $node sha256 $(sha256sum < "$node" | cut -d' ' -f1)"
if [ $tcode = 0 ]; then
  out=$(cargo_ build -j 2 --locked -p moirai-dashboard --bin moirai-dashboard 2>&1); code=$?
  [ $code = 0 ] && [ -x "$dash" ] || { why="$why moirai-dashboard does not build: $(grep -E '^error' <<<"$out" | head -n 2);"; dash=""; }
  [ -n "$dash" ] && echo "  moirai-dashboard $dash sha256 $(sha256sum < "$dash" | cut -d' ' -f1)"
else dash=""; fi
rm -rf "$SCRATCH/run"; mkdir -p "$SCRATCH/run" || exit 2
out=$(env NW40_NODE_BIN="$node" NW40_DASHBOARD_BIN="$dash" NW40_DIR="$SCRATCH/run" \
  flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" timeout 300 unshare -rn bash "$HERE/dashboard_e2e.sh" 2>&1); code=$?
grep -E '^NW40 ' <<<"$out" | cut -c1-600 | sed 's/^/  /'
{ [ $code = 2 ] || grep -q '^NW40 SETUP' <<<"$out"; } && { echo "SETUP: the dashboard e2e reported a set-up failure"; exit 2; }
{ [ $code = 0 ] || [ $code = 1 ]; } && grep -qE '^NW40 page (PASS|FAIL)' <<<"$out" || { echo "SETUP: the dashboard e2e did not finish (exit $code)"; exit 2; }
[ $code = 0 ] && grep -qx 'NW40 E2E OK' <<<"$out" || why="$why e2e: $(grep -E '^NW40 [a-z_]+ FAIL' <<<"$out" | cut -d: -f1 | sed 's/^NW40 //' | tr '\n' ' ');"
report dashboard "$([ -z "$why" ]; echo $?)" "$why"

# 9. nw37: tests/nw37/gate.sh in the same mode (race_first, bootnode_restart, lone_first;
# through tests/nw35/gate.sh NW.35's e2e and NW.34's gate; in full mode the thirteen-package
# run, NW.32a's e2e phases bootnode, zenoh_refusal and dashboard_failure, and its own
# tests_by_name). Its oracle_unchanged and change_set see this item's files and are
# replaced by checks 1 and 2; every other check of it must PASS.
out=$(NW37_SCRATCH="$SCRATCH/nw37" NW37_LOCKS="$LOCKS" bash tests/nw37/gate.sh "$MODE" 2>&1); code=$?
echo "$out" | grep -E '^(PASS|FAIL|SETUP|NW37_GATE)' | cut -c1-600 | sed 's/^/  nw37: /'
[ $code = 2 ] && { echo "SETUP: tests/nw37/gate.sh: $(grep -E '^SETUP' <<<"$out" | head -n 2)"; exit 2; }
want37="fmt race_first bootnode_restart lone_first nw35 nw34"; [ "$MODE" = full ] && want37="$want37 tests_by_name"
miss=""; for c in $want37; do grep -qx "PASS $c" <<<"$out" || miss="$miss $c"; done
report nw37 "$([ -z "$miss" ]; echo $?)" "exit $code, not PASS:$miss"

if [ "$MODE" = subset ]; then
  echo "NW40_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  exit 1
fi

# 10. tests_by_name (full): every test ok at BASE (names-7bbdc9a.txt, from NW.37's full run
# at 7bbdc9a) is ok in the thirteen-package run tests/nw37/gate.sh full just made through
# tests/nw35/gate.sh (its tests.log), read, not rerun.
log="$SCRATCH/nw37/nw35/tests.log"
[ -s "$log" ] || { echo "SETUP: no $log from tests/nw37/gate.sh full"; exit 2; }
oks=$(bash "$ROOT/tests/nw32a/names.sh" < "$log")
want=$(sort -u "$HERE/names-7bbdc9a.txt")
lost=$(comm -23 <(echo "$want") <(echo "$oks"))
report tests_by_name "$([ -z "$lost" ]; echo $?)" "$(printf '%s' "$lost" | grep -c .) of $(echo "$want" | grep -c .) not ok: $(echo $lost | head -c 600)"

echo "NW40_GATE full fail=$fail"
[ $fail = 0 ]
