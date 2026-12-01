#!/usr/bin/env bash
# NW.42 gate (vault spec/items/NW.42.md): a node adopts a state answer only from the donor
# it asked, for the log it asked about, while that request is outstanding. Usage, from anywhere:
#   bash tests/nw42/gate.sh subset   the item's own checks and NW.37's gate subset (which runs
#                                    NW.35's and NW.34's); last line SUBSET PASS, exit 3
#   bash tests/nw42/gate.sh full     the item's own checks, NW.40's gate full (which runs
#                                    NW.37's full and the thirteen-package suite) and
#                                    tests_by_name; exit 0 only when every check passes
# Each check prints PASS or FAIL. Exit 1 when a check fails, 2 on a set-up error. It takes
# cargo.lock (and nodes.lock inside it) itself, as the gates it runs do: never wrap it in either.
set -uo pipefail
export LC_ALL=C
export CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 RUSTUP_TOOLCHAIN=stable
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
MODE=${1:-}
[ "$MODE" = subset ] || [ "$MODE" = full ] || { echo "SETUP: usage: gate.sh subset|full"; exit 2; }
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE="$ROOT/tests/nw42"
BASE=e083556   # akira/moirai-network after NW.40
LOCKS=${NW42_LOCKS:-$HOME/.cache/cea-crdt-scratch}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$HOME/.cache/cea-crdt-scratch/targets/pr-line}
SCRATCH=${NW42_SCRATCH:-$HOME/.cache/cea-crdt-scratch/NW.42/gate}
# Quarantined (spec, Baseline): flaky at e083556, failed 1 of 31 runs on the unchanged tree.
Z2=z2_three_nodes_converge_partition_heal_converge
fail=0
report() { if [ "$2" = 0 ]; then echo "PASS $1"; else echo "FAIL $1${3:+: $3}"; fail=1; fi; }
cd "$ROOT" || exit 2
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
for t in flock rustfmt unshare; do command -v $t >/dev/null || { echo "SETUP: $t missing"; exit 2; }; done
free=$(df --output=avail -BG "$HOME/.cache" | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: disk: ${free} GB free"; exit 2; }
mkdir -p "$SCRATCH" "$CARGO_TARGET_DIR" || exit 2
changes() { { git diff --name-only "$BASE" -- "$@"; git status --porcelain --untracked-files=all -- "$@" | cut -c4-; } | sort -u; }
untracked() { git status --porcelain --untracked-files=all -- "$@" | sed -n 's/^?? //p'; }

# 1. oracle_unchanged: no file under a tests/ folder changed after the newest commit whose
# subject starts "NW.42 oracle", and no #[test] or #[cfg(test)] line added or removed in any
# other .rs file since then, new untracked files included.
first=$(git log -1 --format=%H --grep='^NW\.42 oracle' -- tests/nw42)
if [ -z "$first" ]; then
  report oracle_unchanged 1 "no NW.42 oracle commit"
else
  t=$({ git diff --name-only "$first" -- tests '*/tests/*'; git status --porcelain --untracked-files=all -- tests '*/tests/*' | cut -c4-; } | sort -u)
  inline=$( { git diff "$first" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' ':(exclude)vendor' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]';
             untracked '*.rs' | grep -Ev '(^|/)tests/|^vendor/' | while read -r f; do grep -lE '#\[(cfg\(test\)|test)\]' "$f"; done; } | head -n 3)
  report oracle_unchanged "$([ -z "$t" ] && [ -z "$inline" ]; echo $?)" "$(echo $t) $inline"
fi

# 2. change_set since BASE: moirai-netstack-node (src and Cargo.toml), Cargo.lock and the
# oracle files of this item.
stray=$(changes . | grep -Ev '^(moirai-netstack-node/(src/.*|Cargo\.toml)|Cargo\.lock|tests/nw42/.*|moirai-netstack-node/tests/(state_answers|nw31f_node)\.rs)$')
report change_set "$([ -z "$stray" ]; echo $?)" "$(echo $stray)"

# 3. fmt: rustfmt --check on every changed .rs file of moirai-netstack-node/src.
files=$(changes moirai-netstack-node/src | grep -E '\.rs$' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
report fmt "$code" "$(head -n 3 <<<"$out")"

# 4. state_answers and node_crates: cargo test of moirai-netstack-node and
# moirai-netstack-testkit, every test target, the quarantined z2 skipped. state_answers passes when its run is
# "10 passed; 0 failed"; node_crates when the whole run exits 0 with no FAILED test.
out=$(flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo test -j 2 --locked --no-fail-fast \
  -p moirai-netstack-node -p moirai-netstack-testkit -- --skip "$Z2" 2>&1); code=$?
echo "$out" > "$SCRATCH/node-crates.log"
grep -q '^test result' <<<"$out" || { echo "SETUP: the node crates do not build (exit $code): $(grep -E '^error' -A3 <<<"$out" | head -n 6)"; exit 2; }
sa=$(awk '/Running tests\/state_answers\.rs/{on=1; next} on && /^test result/{print; exit}' <<<"$out")
awk '/Running tests\/state_answers\.rs/{on=1; next} on && /^test result/{exit} on && /^test /' <<<"$out" | sed 's/^/  state_answers: /'
report state_answers "$(grep -q '10 passed; 0 failed' <<<"$sa"; echo $?)" "${sa:-no state_answers run}"
failed=$(grep -E '^test .* \.\.\. FAILED$' <<<"$out" | head -n 12 | tr '\n' ' ')
report node_crates "$([ $code = 0 ] && [ -z "$failed" ]; echo $?)" "exit $code; $failed"

if [ "$MODE" = subset ]; then
  # 5. nw37: tests/nw37/gate.sh subset (race_first, bootnode_restart, lone_first; through
  # tests/nw35/gate.sh NW.35's e2e and NW.34's gate). Its oracle_unchanged and change_set
  # see this item's files and are replaced by checks 1 and 2; every other check must PASS.
  out=$(NW37_SCRATCH="$SCRATCH/nw37" NW37_LOCKS="$LOCKS" bash tests/nw37/gate.sh subset 2>&1); code=$?
  echo "$out" | grep -E '^(PASS|FAIL|SETUP|NW37_GATE)' | cut -c1-600 | sed 's/^/  nw37: /'
  [ $code = 2 ] && { echo "SETUP: tests/nw37/gate.sh: $(grep -E '^SETUP' <<<"$out" | head -n 2)"; exit 2; }
  miss=""; for c in fmt race_first bootnode_restart lone_first nw35 nw34; do grep -qx "PASS $c" <<<"$out" || miss="$miss $c"; done
  report nw37 "$([ -z "$miss" ]; echo $?)" "exit $code, not PASS:$miss"
  echo "NW42_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  exit 1
fi

# 5. nw40 (full): tests/nw40/gate.sh full (README, docs, sink, dashboard end to end, and
# tests/nw37/gate.sh full, which runs NW.35's and NW.34's gates and the thirteen-package
# suite). Its oracle_unchanged and change_set see this item's files and are replaced by
# checks 1 and 2; every other check must PASS.
out=$(NW40_SCRATCH="$SCRATCH/nw40" NW40_LOCKS="$LOCKS" bash tests/nw40/gate.sh full 2>&1); code=$?
echo "$out" | grep -E '^(PASS|FAIL|SETUP|NW40_GATE|  nw37: )' | cut -c1-600 | sed 's/^/  nw40: /'
[ $code = 2 ] && { echo "SETUP: tests/nw40/gate.sh: $(grep -E '^SETUP' <<<"$out" | head -n 2)"; exit 2; }
log="$SCRATCH/nw40/nw37/nw35/tests.log"
[ -s "$log" ] || { echo "SETUP: no $log from tests/nw40/gate.sh full"; exit 2; }
oks=$(bash "$ROOT/tests/nw32a/names.sh" < "$log")
want=$(sort -u "$HERE/names-e083556.txt")
lost_all=$(comm -23 <(echo "$want") <(echo "$oks"))
lost=$(grep -v " $Z2$" <<<"$lost_all")
miss=""; for c in comments_only fmt docs_clean readme sink dashboard nw37 tests_by_name; do grep -qx "PASS $c" <<<"$out" || miss="$miss $c"; done
# The quarantined z2 alone not ok in the suite fails the inner gates' tests_by_name (NW.35's
# inside NW.37's, NW.37's, NW.40's): read as the flake only when no other inner check failed.
if [ -n "$lost_all" ] && [ -z "$lost" ]; then
  echo "INFO $Z2 not ok in this run (quarantined, reported, not counted)"
  other=$(grep -E '^  nw37: FAIL ' <<<"$out" | grep -vE '^  nw37: FAIL (oracle_unchanged|change_set|tests_by_name)(:|$)' | grep -vxE '  nw37: FAIL nw35: exit [0-9]+, not PASS: tests_by_name')
  [ -z "$other" ] && miss=$(echo $miss | tr ' ' '\n' | grep -vxE 'nw37|tests_by_name' | tr '\n' ' ' | sed 's/ $//')
fi
report nw40 "$([ -z "$miss" ]; echo $?)" "exit $code, not PASS: $miss"

# 6. tests_by_name (full): every test ok at BASE (names-e083556.txt, from NW.40's full run at
# e083556), the quarantined z2 aside, is ok in the thirteen-package run NW.40's gate just
# made (its tests.log), read, not rerun.
report tests_by_name "$([ -z "$lost" ]; echo $?)" "$(printf '%s' "$lost" | grep -c .) of $(echo "$want" | grep -c .) not ok: $(echo $lost | head -c 600)"

echo "NW42_GATE full fail=$fail"
[ $fail = 0 ]
