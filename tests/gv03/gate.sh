#!/usr/bin/env bash
# GV.03 gate (vault spec/items/GV.03.md): a denominator mask in model-store's moirai-protocol
# (Tcsb::set_masked), inert unless set. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: tests/gv03 and moirai-protocol/tests/gv03_* as at the last commit of this
#    file (GV03_SPEC overrides).
#  1 change_set: since 2a4632f only moirai-protocol/src/clock/**, moirai-protocol/src/broadcast/
#    {tcsb,mod}.rs, moirai-protocol/tests/gv03_* and tests/gv03/** change, and no line added under
#    moirai-protocol/src carries governance vocabulary.
#  2 mask: moirai-protocol --test gv03_mask, its 4 tests ok by name.
#  3 no_mask: moirai-protocol --test gv03_no_mask, its 3 tests ok by name.
#  4 protocol (full only): moirai-protocol with --features serde,test_utils, every name of
#    tests/gv03/protocol-2a4632f-names.txt ok and no FAILED line.
#  5 g0 (full only): GV.00's gate, GV00_SPEC=4146aec bash tests/gv00/gate.sh, exit 0 with GATE PASS.
# Full run (no argument): exit 0 only when 0 to 5 all pass. --subset runs 0 to 3 only and ends with
# SUBSET PASS and exit 3 when they pass (the executor's green proof, never a verdict). Exit 1 when a
# check fails (or, in the full run, is not run), 2 on a set-up error.
# Takes cargo.lock itself and runs G0 outside it: never wrap it in a lock.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/gv03
BASE=2a4632f
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV03_OUT:-$LOCKS/GV.03/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/GV.03/target}
ORACLE="$HERE moirai-protocol/tests/gv03_mask.rs moirai-protocol/tests/gv03_no_mask.rs moirai-protocol/tests/gv03_support"
case "${1:-}" in "") SUBSET=0 ;; --subset) SUBSET=1 ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
notrun() { echo "NOT RUN $1: $2"; fail=1; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"

# 0
SPEC=${GV03_SPEC:-$(git log -1 --format=%H -- "$HERE/gate.sh")}
# shellcheck disable=SC2086
changed=$( { git diff --name-only "$SPEC" -- $ORACLE; git ls-files --others --exclude-standard -- $ORACLE; } | sort -u)
if [ -n "$SPEC" ] && [ -z "$changed" ]; then echo "PASS oracle_unchanged ($SPEC)"
else bad oracle_unchanged "since ${SPEC:-no commit}: $(echo $changed | head -c 400)"; fi

# 1
files=$( { git diff --name-only "$BASE" --; git ls-files --others --exclude-standard; } | sort -u)
outside=$(grep -vE '^(moirai-protocol/src/clock/.*|moirai-protocol/src/broadcast/(tcsb|mod)\.rs|moirai-protocol/tests/gv03_.*|tests/gv03/.*)$' <<<"$files")
words=$(git diff "$BASE" -- moirai-protocol/src | grep -E '^\+' | grep -v '^+++' | grep -iE 'govern|revok|admi(t|ss)|principal|fence|quarantin' | head -n 3 | cut -c1-200)
if [ -z "$outside" ] && [ -z "$words" ]; then echo "PASS change_set ($(grep -c . <<<"$files") files since $BASE)"
else bad change_set "outside the registered paths: $(echo $outside | head -c 600); governance words added: $words"; fi

# 2, 3
for part in mask no_mask; do
  case $part in
    mask) names="gv03_a_masked_member_no_longer_pins_the_frontier gv03_unmask_and_remask_never_move_the_frontier_back gv03_the_mask_changes_stability_not_delivery gv03_a_masked_member_pulls_only_above_the_masked_frontier" ;;
    no_mask) names="gv03_without_a_mask_a_silent_member_pins_the_frontier gv03_without_a_mask_a_member_never_heard_pins_the_frontier gv03_two_members_reference_frontier" ;;
  esac
  cargo_ test -j 2 --locked --no-fail-fast -p moirai-protocol --test "gv03_$part" > "$OUT/$part.log" 2>&1; code=$?
  missing=""
  for t in $names; do grep -qx "test $t ... ok" "$OUT/$part.log" || missing="$missing $t"; done
  if [ $code = 0 ] && [ -z "$missing" ]; then echo "PASS $part ($(echo $names | wc -w) tests)"
  else bad $part "exit $code; not ok:$missing; $(grep -E '^error|panicked|left:|right:' -A1 "$OUT/$part.log" | head -n 8 | cut -c1-300)"; fi
done

if [ $SUBSET = 1 ]; then
  [ "$fail" = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 4
cargo_ test -j 2 --locked --no-fail-fast -p moirai-protocol --features serde,test_utils > "$OUT/protocol.log" 2>&1; code=$?
bash tests/nw31o/names.sh < "$OUT/protocol.log" > "$OUT/protocol-names.txt"
lost=$(comm -23 "$HERE/protocol-2a4632f-names.txt" "$OUT/protocol-names.txt")
failed=$(grep -E '^test .* \.\.\. FAILED$' "$OUT/protocol.log" | head -n 5)
if [ $code = 0 ] && [ -z "$lost" ] && [ -z "$failed" ]; then echo "PASS protocol ($(wc -l < "$HERE/protocol-2a4632f-names.txt") base names, $(wc -l < "$OUT/protocol-names.txt") ok)"
else bad protocol "exit $code; lost: $(echo $lost | head -c 600); $failed"; fi

# 5
GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
else bad g0 "exit $code; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 6 | cut -c1-400)"; fi

[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
