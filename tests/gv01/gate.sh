#!/usr/bin/env bash
# GV.01 gate (vault spec/items/GV.01.md): moirai-governance from governance-plane eab1c73 builds
# here in its lite form, seam types inside it, moirai-protocol untouched. Checks, each PASS, FAIL or
# NOT RUN:
#  0 oracle_unchanged: tests/gv01 as at the last commit of this file (GV01_SPEC overrides).
#  1 change_set: since 4146aec only moirai-governance/{Cargo.toml,src/**.rs,examples/gov_bootstrap.rs},
#    Cargo.toml (one added line, the member), Cargo.lock (tests/gv01/lock_check.py) and tests/gv01
#    change; moirai-protocol is byte-equal to 4146aec.
#  2 lite_suite: cargo test -p moirai-governance with default features: every name of
#    tests/gv01/base-eab1c73-lite-names.txt (eab1c73's lite run, seam names mapped governance:: ->
#    seam::) is ok (ignored only where it was ignored there), and nothing FAILED.
#  3 gu1: fold::tests::fold_is_a_function_of_the_head_set ok, with its eab1c73 text (100 orders).
#  4 moved_tests: tests/gv01/moved_tests.py against eab1c73.
#  5 lite_tree: cargo tree of the default build has no ed25519-dalek, curve25519-dalek or getrandom;
#    with --features gov-crypto it has ed25519-dalek and curve25519-dalek (the crypto stays behind it).
#  6 fmt: cargo fmt --check -p moirai-governance.
# Exit 0 only when 0 to 6 all pass; 1 when one fails or is not run; 2 on a set-up error.
# GV01_PARTS (comma list of change,suite,moved,tree,fmt) runs those only and never passes (arms).
# Takes cargo.lock itself: never wrap it in it. G0 (tests/gv00/gate.sh) is a separate command.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/gv01
BASE=4146aec REF=eab1c73
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV01_OUT:-$LOCKS/GV.01/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/GV.01/target}
PARTS=${GV01_PARTS:-change,suite,moved,tree,fmt}
on() { [[ ",$PARTS," == *",$1,"* ]]; }
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
notrun() { echo "NOT RUN $1: $2"; fail=1; }
for c in $BASE $REF; do git cat-file -e "$c^{commit}" || { echo "SETUP: $c is not in this repository"; exit 2; }; done
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"

# 0
SPEC=${GV01_SPEC:-$(git log -1 --format=%H -- "$HERE/gate.sh")}
changed=$( { git diff --name-only "$SPEC" -- $HERE; git ls-files --others --exclude-standard -- $HERE; } | sort -u)
if [ -n "$SPEC" ] && [ -z "$changed" ]; then echo "PASS oracle_unchanged ($SPEC)"
else bad oracle_unchanged "since ${SPEC:-no commit}: $(echo $changed | head -c 400)"; fi

# 1
if on change; then
  why=""
  files=$( { git diff --name-only $BASE; git ls-files --others --exclude-standard; } | sort -u)
  out=$(grep -vxE 'moirai-governance/(Cargo\.toml|src/.+\.rs|examples/gov_bootstrap\.rs)|Cargo\.toml|Cargo\.lock|tests/gv01/.+' <<<"$files")
  [ -z "$out" ] || why="$why [outside the crate: $(echo $out | head -c 400)]"
  git diff --quiet $BASE -- moirai-protocol || why="$why [moirai-protocol differs from $BASE]"
  [ -z "$(git ls-files --others --exclude-standard -- moirai-protocol)" ] || why="$why [new files in moirai-protocol]"
  plus=$(git diff -U0 $BASE -- Cargo.toml | grep -E '^\+[^+]'); minus=$(git diff -U0 $BASE -- Cargo.toml | grep -E '^-[^-]')
  { [ -z "$minus" ] && grep -qxE '\+ *"moirai-governance",' <<<"$plus" && [ "$(grep -c . <<<"$plus")" = 1 ]; } \
    || why="$why [Cargo.toml: want one added member line, got +$(grep -c . <<<"$plus") -$(grep -c . <<<"$minus")]"
  python3 -I $HERE/lock_check.py "$ROOT" $BASE > "$OUT/lock.log" 2>&1 || why="$why [Cargo.lock: $(grep -v '^lock_check:' "$OUT/lock.log" | head -n 4 | tr '\n' ' ' | cut -c1-400)]"
  if [ -z "$why" ]; then echo "PASS change_set ($(grep -c . <<<"$files") files; $(head -n 1 "$OUT/lock.log" | cut -c1-600))"
  else bad change_set "$why"; fi
else notrun change_set "GV01_PARTS=$PARTS"; fi

# 2, 3
if on suite; then
  cargo_ test -j 2 --locked -p moirai-governance > "$OUT/suite.log" 2>&1; code=$?
  grep -E '^test .* \.\.\. ' "$OUT/suite.log" | sed -E 's/^test (.*) \.\.\. (ok|ignored|FAILED).*/\1 \2/' | sort -u > "$OUT/names.txt"
  lost=""
  while read -r name st; do
    got=$(awk -v n="$name" '$1 == n {print $2}' "$OUT/names.txt")
    [ "$got" = ok ] || { [ "$st" = ignored ] && [ "$got" = ignored ]; } || lost="$lost $name(${got:-absent})"
  done < $HERE/base-eab1c73-lite-names.txt
  failed=$(grep -c ' FAILED$' "$OUT/names.txt")
  if [ $code = 0 ] && [ -z "$lost" ] && [ "$failed" = 0 ]; then
    echo "PASS lite_suite ($(wc -l < $HERE/base-eab1c73-lite-names.txt) base names; $(grep -c ' ok$' "$OUT/names.txt") ok, $(grep -c ' ignored$' "$OUT/names.txt") ignored)"
  else bad lite_suite "exit $code; $failed FAILED; $(echo "$lost" | wc -w) base names not ok:$(echo $lost | head -c 900); $(grep -E '^error' -A3 "$OUT/suite.log" | head -n 6 | cut -c1-300)"; fi
  if grep -qx 'fold::tests::fold_is_a_function_of_the_head_set ok' "$OUT/names.txt"; then gu1=ok; else gu1=absent; fi
else notrun lite_suite "GV01_PARTS=$PARTS"; gu1=notrun; fi

# 4
if on moved; then
  python3 -I $HERE/moved_tests.py "$ROOT" $REF > "$OUT/moved.log" 2>&1; mcode=$?
  if [ $mcode = 0 ]; then echo "PASS moved_tests ($(tail -n 1 "$OUT/moved.log"))"
  else bad moved_tests "exit $mcode; $(grep -c . "$OUT/moved.log") lines: $(head -n 8 "$OUT/moved.log" | tr '\n' ';' | cut -c1-900)"; fi
  grep -q 'fold::tests::fold_is_a_function_of_the_head_set ' "$OUT/moved.log" && gu1="$gu1, text changed"
else notrun moved_tests "GV01_PARTS=$PARTS"; fi
if on suite && on moved; then
  if [ "$gu1" = ok ]; then echo "PASS gu1 (ok, eab1c73 text, 100 orders)"; else bad gu1 "$gu1"; fi
else notrun gu1 "GV01_PARTS=$PARTS"; fi

# 5
if on tree; then
  why=""
  cargo_ tree --locked -p moirai-governance -e normal,build --prefix none > "$OUT/tree-default.txt" 2>&1 || why="$why [cargo tree: $(tail -n 2 "$OUT/tree-default.txt" | cut -c1-300)]"
  cargo_ tree --locked -p moirai-governance -e normal,build --prefix none --features gov-crypto > "$OUT/tree-crypto.txt" 2>&1 || why="$why [cargo tree gov-crypto: $(tail -n 2 "$OUT/tree-crypto.txt" | cut -c1-300)]"
  hit=$(grep -oE '^(ed25519-dalek|curve25519-dalek|getrandom) v[^ ]+' "$OUT/tree-default.txt" | sort -u)
  [ -z "$hit" ] || why="$why [default build pulls: $(echo $hit)]"
  for c in ed25519-dalek curve25519-dalek; do grep -qE "^$c v" "$OUT/tree-crypto.txt" || why="$why [gov-crypto lacks $c]"; done
  if [ -z "$why" ]; then echo "PASS lite_tree (default: $(sort -u "$OUT/tree-default.txt" | grep -c .) crates, none of the three; gov-crypto has both curve crates)"
  else bad lite_tree "$why"; fi
else notrun lite_tree "GV01_PARTS=$PARTS"; fi

# 6
if on fmt; then
  cargo fmt --check -p moirai-governance > "$OUT/fmt.log" 2>&1; code=$?
  if [ $code = 0 ]; then echo "PASS fmt"; else bad fmt "exit $code; $(grep -cE '^Diff in' "$OUT/fmt.log") hunks; $(head -n 3 "$OUT/fmt.log" | cut -c1-300)"; fi
else notrun fmt "GV01_PARTS=$PARTS"; fi

[ "$PARTS" = change,suite,moved,tree,fmt ] || fail=1
[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
