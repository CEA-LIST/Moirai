#!/usr/bin/env bash
# NW.36 gate (vault spec/items/NW.36.md): the merge of akira/moirai-network 608ebbc (NW.35's
# join-before-write fix) into model-store 35ff588. Checks, each PASS or FAIL:
#  0 oracle_unchanged: tests/nw36 as at the newest commit whose subject starts "NW.36 oracle"
#    (NW36_SPEC overrides).
#  1 merge_shape: HEAD is a merge of exactly two parents, the second 608ebbc, the first a
#    descendant of 35ff588 that changed only tests/nw36/ since; HEAD's tree is git merge-tree's
#    clean merge of the two; no tracked change in the worktree; NW.35's fix and NW.34/NW.35's
#    oracle files byte-equal 608ebbc's.
#  2 nw35: bash tests/nw35/gate.sh subset ends SUBSET PASS, or exits 1 with PASS fmt, nw34 and
#    nw35_e2e and no FAIL but oracle_unchanged and change_set (they diff against the PR line's
#    7fd5a44 and list model-store's own history here; check 1 rules the change set).
#  3 nw34_model_node: tests/nw34/gate.sh with model_node built from this HEAD instead of
#    112289a: exit 0, NW34_GATE fail=0, the three model_node/discovery schedules PASS.
#  4 gv04: GV04_SPEC=188e5b8 bash tests/gv04/gate.sh --subset ends SUBSET PASS, or exits 1 with
#    PASS oracle_unchanged, admission, nodes, gv02_nodes and its only FAIL change_set.
#  5 gv06: GV06_SPEC=f0511e4 bash tests/gv06/gate.sh --subset, the same reading, its PASS
#    checks oracle_unchanged, curve_crates, signed, modes, nodes, cost.
#  6 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh, exit 0 with GATE PASS.
#  7 gv07 (full run only): GV07_SPEC=44e963c bash tests/gv07/gate.sh --subset, the same reading,
#    its PASS checks oracle_unchanged, second_genesis, nodes, readout, editor_lite.
# --subset runs 0 to 5 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof).
# The full run exits 0 only when 0 to 7 pass. Exit 1 when a check fails, 2 on a set-up error.
# The gates it runs take cargo.lock and nodes.lock themselves: never wrap this one in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
SUBSET=0; [ "${1:-}" = --subset ] && SUBSET=1
MS=35ff588c6feaff19ec8bfea1c230810782083b83
PR=608ebbc6ba6fe117d004def76ee06e2768f13c87
OUT=${NW36_OUT:-$HOME/.cache/cea-crdt-scratch/NW.36/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$HOME/.cache/cea-crdt-scratch/NW.36/target}
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
git cat-file -e "$MS^{commit}" && git cat-file -e "$PR^{commit}" || { echo "SETUP: $MS or $PR is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
mkdir -p "$OUT" "$CARGO_TARGET_DIR" || exit 2
git rev-parse HEAD > "$OUT/head.txt"

# A sub-gate passes on exit 3 with SUBSET PASS, or exit 1 with every named check PASS and no
# FAIL, SETUP or NOT RUN line but the allowed FAIL names and "NOT RUN ...: subset ...".
sub() { # name log code allowed-fail-regex check...
  local name=$1 log=$2 code=$3 allow=$4 held=1 c others; shift 4
  for c in "$@"; do grep -qE "^PASS $c( |$)" "$log" || held=0; done
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | grep -vE "^FAIL ($allow):|^NOT RUN [^:]*: subset")
  if { [ "$code" = 3 ] && grep -qx 'SUBSET PASS' "$log"; } || { [ "$code" = 1 ] && [ $held = 1 ] && [ -z "$others" ]; }; then
    echo "PASS $name ($(grep -E '^PASS' "$log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad "$name" "exit $code; $(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
}

# 0
SPEC=${NW36_SPEC:-$(git log -1 --format=%H --grep='^NW\.36 oracle' -- tests/nw36)}
changed=$( { git diff --name-only "$SPEC" -- tests/nw36; git ls-files --others --exclude-standard -- tests/nw36; } | sort -u)
if [ -n "$SPEC" ] && [ -z "$changed" ]; then echo "PASS oracle_unchanged ($SPEC)"
else bad oracle_unchanged "since ${SPEC:-no commit}: $(echo $changed)"; fi

# 1
why=""
parents=$(git rev-list --parents -n 1 HEAD | cut -d' ' -f2-)
set -- $parents
if [ $# != 2 ]; then why="HEAD has $# parent(s)"
elif [ "$2" != "$PR" ]; then why="second parent $2, not $PR"
elif ! git merge-base --is-ancestor "$MS" "$1"; then why="first parent $1 does not descend from $MS"
else
  extra=$(git diff --name-only "$MS" "$1" | grep -v '^tests/nw36/')
  [ -n "$extra" ] && why="first parent changed $(echo $extra | head -c 300)"
  want=$(git merge-tree --write-tree "$1" "$2" | head -n 1)
  [ "$(git rev-parse 'HEAD^{tree}')" = "$want" ] || why="$why; tree $(git rev-parse 'HEAD^{tree}') is not the clean merge $want: $(git diff --name-only "$want" 'HEAD^{tree}' | head -c 300)"
fi
dirty=$(git status --porcelain --untracked-files=no)
[ -n "$dirty" ] && why="$why; tracked changes: $(echo $dirty | head -c 200)"
git diff --quiet "$PR" HEAD -- moirai-netstack-node moirai-netstack-start tests/nw34 tests/nw35 adapters/crdt/tests/nw34_discovery_membership.rs \
  || why="$why; differs from $PR: $(git diff --name-only "$PR" HEAD -- moirai-netstack-node moirai-netstack-start tests/nw34 tests/nw35 adapters/crdt/tests/nw34_discovery_membership.rs | tr '\n' ' ')"
if [ -z "$why" ]; then echo "PASS merge_shape ($(git rev-parse --short HEAD): $(git diff --name-only HEAD^1 HEAD | grep -c .) files from $PR)"
else bad merge_shape "${why#; }"; fi

# 2
if [ -f tests/nw35/gate.sh ]; then
  NW35_SCRATCH="$OUT/nw35" bash tests/nw35/gate.sh subset > "$OUT/nw35.log" 2>&1; code=$?
  sub nw35 "$OUT/nw35.log" $code 'oracle_unchanged|change_set' fmt nw34 nw35_e2e
else bad nw35 "tests/nw35/gate.sh is absent"; fi

# 3
if [ -f tests/nw34/gate.sh ]; then
  head=$(git rev-parse HEAD)
  script=$(sed "s/^MODEL_COMMIT=112289a$/MODEL_COMMIT=$head/" tests/nw34/gate.sh)
  if [ "$(grep -cx "MODEL_COMMIT=$head" <<<"$script")" != 1 ]; then bad nw34_model_node "tests/nw34/gate.sh has no MODEL_COMMIT=112289a line"
  else
    NW34_MODEL_REPO="$ROOT" NW34_SCRATCH="$OUT/nw34" NW34_MODEL_TARGET="$OUT/target-head" \
      bash -c "$script" "$ROOT/tests/nw34/gate.sh" > "$OUT/nw34.log" 2>&1; code=$?
    n=$(grep -cE '^  NW34 model_node/discovery [a-z_]+ PASS$' "$OUT/nw34.log")
    if [ $code = 0 ] && grep -qx 'NW34_GATE fail=0' "$OUT/nw34.log" && [ "$n" = 3 ]; then
      echo "PASS nw34_model_node (model_node $head: $(grep -oE 'model_node \S+ sha256 \S+' "$OUT/nw34.log" | awk '{print $4}'); 3 model_node schedules)"
    else bad nw34_model_node "exit $code, $n of 3 model_node schedules PASS; $(grep -E '^(FAIL|SETUP)|^  NW34 .*FAIL' "$OUT/nw34.log" | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
  fi
else bad nw34_model_node "tests/nw34/gate.sh is absent"; fi

# 4, 5
GV04_SPEC=188e5b8 GV04_OUT="$OUT/gv04" bash tests/gv04/gate.sh --subset > "$OUT/gv04.log" 2>&1; code=$?
sub gv04 "$OUT/gv04.log" $code change_set oracle_unchanged admission nodes gv02_nodes
GV06_SPEC=f0511e4 GV06_OUT="$OUT/gv06" bash tests/gv06/gate.sh --subset > "$OUT/gv06.log" 2>&1; code=$?
sub gv06 "$OUT/gv06.log" $code change_set oracle_unchanged curve_crates signed modes nodes cost

if [ $SUBSET = 1 ]; then
  echo "NOT RUN g0, gv07: subset (the full run's)"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 6, 7
GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
else bad g0 "exit $code; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 6 | cut -c1-300 | tr '\n' ' ')"; fi
GV07_SPEC=44e963c GV07_OUT="$OUT/gv07" bash tests/gv07/gate.sh --subset > "$OUT/gv07.log" 2>&1; code=$?
sub gv07 "$OUT/gv07.log" $code change_set oracle_unchanged second_genesis nodes readout editor_lite
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
