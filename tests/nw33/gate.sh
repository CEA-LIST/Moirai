#!/usr/bin/env bash
# NW.33 gate (vault spec/items/NW.33.md): model-store's generic netstack changes since the
# PR line's a0165bd, as git diff 699712e 0cac279 shows them, are on the PR line file by
# file; the adapters/crdt hunks stay out (they need model-store's moirai-protocol fork).
# Checks, each printed PASS or FAIL (NOT RUN when an override skips it). Exit 0 only when
# every check passes with no override; 2 on a set-up error. It takes cargo.lock (and
# nodes.lock inside it) itself: never wrap it in either.
#   NW33_QUICK=1   skip tests_by_name (the 13-package run): red proof and arms only
#   NW33_NAMES_OUT=<file>  also write the ok names of the run there (baseline only)
set -uo pipefail
export LC_ALL=C
export CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 RUSTUP_TOOLCHAIN=stable
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE="$ROOT/tests/nw33"
BASE=699712e   # the PR line at launch
REF=0cac279    # model-store, 699712e merged in
LOCKS=${NW33_LOCKS:-$HOME/.cache/cea-crdt-scratch}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$HOME/.cache/cea-crdt-scratch/NW.33/target}
SCRATCH=${NW33_SCRATCH:-$HOME/.cache/cea-crdt-scratch/NW.33/gate}
NETSTACK=(moirai-netstack moirai-netstack-transport moirai-netstack-node moirai-netstack-http moirai-netstack-start moirai-netstack-router moirai-netstack-testkit adapters/crdt moirai-bootnode)
# Generic: these files must be REF's byte for byte (every hunk of BASE..REF in them).
PORTED=(moirai-netstack/Cargo.toml moirai-netstack/src/frame.rs moirai-netstack/src/port.rs moirai-netstack-http/src/lib.rs moirai-netstack-node/src/lib.rs moirai-netstack/tests/nw31a_wire_v1.rs)
# Glue (the spec's ruling): adapters/crdt/src/lib.rs, tests/nw31v_snapshot_refusals.rs and
# tests/nw31v/ stay BASE's (absent), which the change set check enforces.
P13=(-p moirai-protocol -p moirai-crdt -p moirai-fuzz -p moirai-macros -p moirai-netstack -p moirai-netstack-testkit -p moirai-netstack-transport -p moirai-netstack-crdt -p moirai-netstack-node -p moirai-netstack-http -p moirai-netstack-router -p moirai-netstack-start -p moirai-bootnode)
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
cargo_nodes() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
fail=0; override=0
report() { if [ "$2" = 0 ]; then echo "PASS $1"; else echo "FAIL $1${3:+: $3}"; fail=1; fi; }
notrun() { echo "NOT RUN $1: $2"; override=1; }
cd "$ROOT" || exit 2
for c in "$BASE" "$REF"; do git cat-file -e "$c^{commit}" || { echo "SETUP: $c is not in this repository"; exit 2; }; done
free=$(df --output=avail -BG "$HOME/.cache" | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: disk: ${free} GB free"; exit 2; }
mkdir -p "$SCRATCH" "$CARGO_TARGET_DIR" || exit 2
changes() { { git diff --name-only "$BASE" -- "$@"; git status --porcelain --untracked-files=all -- "$@" | cut -c4-; } | sort -u; }

# 1. ported_files: each generic file equals REF's (worktree bytes against REF's blob).
diffs=""; for f in "${PORTED[@]}"; do cmp -s "$f" <(git show "$REF:$f") || diffs="$diffs $f"; done
report ported_files "$([ -z "$diffs" ]; echo $?)" "not $REF's:$diffs"

# 2. change_set since BASE: the ported files, Cargo.lock and this item's oracle files only.
stray=$(changes . | grep -vxF -e Cargo.lock "${PORTED[@]/#/-e}" | grep -v '^tests/nw33/')
report change_set "$([ -z "$stray" ]; echo $?)" "$(echo $stray)"

# 3. leo_crates_only: no package of model-store's interpreter side in the lock or the
# workspace (the workspace manifest is BASE's by check 2).
extra=$(grep -E '^name = "(moirai-network|moirai-interp|moirai-semantics|moirai-state-json|moirai-netstack-interp)"' Cargo.lock)
report leo_crates_only "$([ -z "$extra" ]; echo $?)" "$(echo $extra)"

# 4. oracle_unchanged: no test path changed after the last "NW.33 oracle" commit.
first=$(git log -1 --format=%H --grep='^NW\.33 oracle' -- tests/nw33)
t=$({ git diff --name-only "${first:-HEAD}" -- tests '*/tests/*'; git status --porcelain --untracked-files=all -- tests '*/tests/*' | cut -c4-; } | sort -u)
report oracle_unchanged "$([ -n "$first" ] && [ -z "$t" ]; echo $?)" "${first:-no NW.33 oracle commit} $(echo $t)"

# 5. merge_adds_nothing: HEAD (worktree must be clean) merged into REF has no conflict and
# leaves the netstack crates and Cargo.lock as REF has them.
dirty=$(git status --porcelain --untracked-files=no)
tree=$(git merge-tree --write-tree "$REF" HEAD 2>&1); mc=$?
added=$( [ $mc = 0 ] && git diff --name-only "$REF" "$(head -n 1 <<<"$tree")" -- "${NETSTACK[@]}" Cargo.lock)
report merge_adds_nothing "$([ -z "$dirty" ] && [ $mc = 0 ] && [ -z "$added" ]; echo $?)" "dirty: $(echo $dirty); merge-tree exit $mc $( [ $mc = 0 ] || head -c 300 <<<"$tree"); changed in $REF: $(echo $added)"

# 6. tests_by_name: every name ok at the base (names-base.txt) is ok now (13 packages, the
# router built, one test thread, under nodes.lock, as NW.32a ran them).
if [ "${NW33_QUICK:-0}" = 1 ]; then
  notrun tests_by_name "NW33_QUICK=1"
else
  router="$CARGO_TARGET_DIR/debug/moirai-netstack-router"; rm -f "$router"
  cargo_ build -j 2 --locked -p moirai-netstack-router --bin moirai-netstack-router > "$SCRATCH/router.log" 2>&1
  cargo_ test -j 2 --locked --no-run "${P13[@]}" > "$SCRATCH/tests-build.log" 2>&1
  NW31I_ROUTER_BIN="$router" NW31I_DIR="$SCRATCH/start-run" cargo_nodes test -j 2 --locked --no-fail-fast "${P13[@]}" -- --test-threads=1 > "$SCRATCH/tests.log" 2>&1; code=$?
  oks=$(bash "$ROOT/tests/nw32a/names.sh" < "$SCRATCH/tests.log")
  [ -n "${NW33_NAMES_OUT:-}" ] && { echo "$oks" > "$NW33_NAMES_OUT"; notrun base_mode "names written to $NW33_NAMES_OUT"; }
  want=$(sort -u "$HERE/names-base.txt")
  lost=$(comm -23 <(echo "$want") <(echo "$oks"))
  report tests_by_name "$([ -z "$lost" ]; echo $?)" "exit $code; $(printf '%s' "$lost" | grep -c .) of $(echo "$want" | grep -c .) not ok: $(echo $lost | head -c 600) $(grep -E '^error' "$SCRATCH/tests-build.log" | head -n 2)"
fi

echo "NW33_GATE fail=$fail override=$override"
[ $fail = 0 ] && [ $override = 0 ]
