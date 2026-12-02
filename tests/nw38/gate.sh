#!/usr/bin/env bash
# NW.38 gate (vault spec/items/NW.38.md): the merge of akira/moirai-network 7bbdc9a (NW.37's
# three-roster J1 and the waiting node's at-once state request) into model-store 21bb517.
# Checks, each PASS or FAIL:
#  0 oracle_unchanged: tests/nw38 as at the newest commit whose subject starts "NW.38 oracle"
#    (NW38_SPEC overrides).
#  1 merge_shape: HEAD is a merge of exactly two parents, the second 7bbdc9a, the first a
#    descendant of 21bb517 that changed only tests/nw38/ since; HEAD's tree is git merge-tree's
#    clean merge of the two; the merge brings exactly the paths 7bbdc9a changed since the merge
#    base; no tracked change in the worktree; the netstack crates and NW.34, NW.35, NW.37's
#    oracle files byte-equal 7bbdc9a's.
#  2 nw37: bash tests/nw37/gate.sh subset ends SUBSET PASS, or exits 1 with PASS fmt,
#    race_first, bootnode_restart, lone_first, nw35, nw34 and no FAIL but oracle_unchanged and
#    change_set (they diff against the PR line's 0a18e50 and 608ebbc and list model-store's own
#    history here; check 1 rules the change set).
#  3 nw34_model_node: tests/nw34/gate.sh with model_node built from this HEAD instead of
#    112289a: exit 0, NW34_GATE fail=0, the three model_node/discovery schedules PASS.
#  4 gv08: GV08_SPEC=21bb517 bash tests/gv08/gate.sh --subset ends SUBSET PASS, or exits 1 with
#    PASS oracle_unchanged, one_binary, signed, modes, fail_closed, governance_lib, lite and its
#    only FAIL change_set (its allowlist predates this merge; check 1 rules the change set).
#  5 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh, exit 0 with GATE PASS.
#  6 gv07 (full run only): GV07_SPEC=44e963c bash tests/gv07/gate.sh --subset, read as check 4,
#    its PASS checks oracle_unchanged, second_genesis, nodes, readout, editor_lite.
# --subset runs 0 to 4 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof).
# The full run exits 0 only when 0 to 6 pass. Exit 1 when a check fails, 2 on a set-up error.
# The gates it runs take cargo.lock and nodes.lock themselves: never wrap this one in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
MS=21bb51708698f22ce25ec049bf974cf7af0b28e9
PR=7bbdc9aea540fcd207e12781e79c8506e6c853e3
OUT=${NW38_OUT:-$HOME/.cache/cea-crdt-scratch/NW.38/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$HOME/.cache/cea-crdt-scratch/NW.38/target}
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
SPEC=${NW38_SPEC:-$(git log -1 --format=%H --grep='^NW\.38 oracle' -- tests/nw38)}
changed=$( { git diff --name-only "$SPEC" -- tests/nw38; git ls-files --others --exclude-standard -- tests/nw38; } | sort -u)
if [ -n "$SPEC" ] && [ -z "$changed" ]; then echo "PASS oracle_unchanged ($SPEC)"
else bad oracle_unchanged "since ${SPEC:-no commit}: $(echo $changed)"; fi

# 1
why=""
OWN="moirai-netstack-node moirai-netstack-start tests/nw34 tests/nw35 tests/nw37 adapters/crdt/tests/nw34_discovery_membership.rs"
# shellcheck disable=SC2046
set -- $(git rev-list --parents -n 1 HEAD | cut -d' ' -f2-)
if [ $# != 2 ]; then why="HEAD has $# parent(s)"
elif [ "$2" != "$PR" ]; then why="second parent $2, not $PR"
elif ! git merge-base --is-ancestor "$MS" "$1"; then why="first parent $1 does not descend from $MS"
else
  extra=$(git diff --name-only "$MS" "$1" | grep -v '^tests/nw38/')
  [ -n "$extra" ] && why="first parent changed $(echo $extra | head -c 300)"
  want=$(git merge-tree --write-tree "$1" "$2" | head -n 1)
  [ "$(git rev-parse 'HEAD^{tree}')" = "$want" ] || why="$why; tree $(git rev-parse 'HEAD^{tree}') is not the clean merge $want: $(git diff --name-only "$want" 'HEAD^{tree}' | head -c 300)"
  brought=$(git diff --name-only "$1" HEAD); expect=$(git diff --name-only "$(git merge-base "$1" "$2")" "$2")
  [ "$brought" = "$expect" ] || why="$why; the merge brings [$(echo $brought)], not [$(echo $expect)]"
fi
dirty=$(git status --porcelain --untracked-files=no)
[ -n "$dirty" ] && why="$why; tracked changes: $(echo $dirty | head -c 200)"
# shellcheck disable=SC2086
git diff --quiet "$PR" HEAD -- $OWN || why="$why; differs from $PR: $(git diff --name-only "$PR" HEAD -- $OWN | tr '\n' ' ')"
if [ -z "$why" ]; then echo "PASS merge_shape ($(git rev-parse --short HEAD): $(git diff --name-only HEAD^1 HEAD | grep -c .) files from $PR)"
else bad merge_shape "${why#; }"; fi

# 2
if [ -f tests/nw37/gate.sh ]; then
  NW37_SCRATCH="$OUT/nw37" bash tests/nw37/gate.sh subset > "$OUT/nw37.log" 2>&1; code=$?
  grep -E '^  NW37 [a-z_]+ (PASS|FAIL) [0-9]+/[0-9]+$' "$OUT/nw37.log"
  sub nw37 "$OUT/nw37.log" $code 'oracle_unchanged|change_set' fmt race_first bootnode_restart lone_first nw35 nw34
else bad nw37 "tests/nw37/gate.sh is absent"; fi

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

# 4
GV08_SPEC=21bb517 GV08_OUT="$OUT/gv08" bash tests/gv08/gate.sh --subset > "$OUT/gv08.log" 2>&1; code=$?
sub gv08 "$OUT/gv08.log" $code change_set oracle_unchanged one_binary signed modes fail_closed governance_lib lite

if [ $SUBSET = 1 ]; then
  echo "NOT RUN g0, gv07: subset (the full run's)"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 5, 6
GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
else bad g0 "exit $code; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 6 | cut -c1-300 | tr '\n' ' ')"; fi
GV07_SPEC=44e963c GV07_OUT="$OUT/gv07" bash tests/gv07/gate.sh --subset > "$OUT/gv07.log" 2>&1; code=$?
sub gv07 "$OUT/gv07.log" $code change_set oracle_unchanged second_genesis nodes readout editor_lite
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
