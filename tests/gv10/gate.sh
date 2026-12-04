#!/usr/bin/env bash
# GV.10 gate (vault spec/items/GV.10.md): hold caps on a governed model log. Checks, each PASS, FAIL
# or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject
#    starts "GV.10 oracle" (GV10_SPEC overrides), and no #[test] or #[cfg(test)] line added or
#    removed in any other .rs file since then.
#  1 change_set since 454f571: only adapters/governed/src/** and adapters/interp/src/** besides
#    this item's oracle files.
#  2 fmt: rustfmt --check on the changed .rs files of adapters/*/src.
#  3 caps: moirai-interp/tests/gv10_caps.rs (network feature), each of its 2 tests run alone with
#    --nocapture, ok.
#  4 drop_lines: in those two runs' output, a drop line is a line with "dropped" and "per-origin
#    cap" or "per-log cap". The one-origin run has exactly 1, naming fl (a whole word) and
#    "per-origin cap"; the many-origins run has exactly 4, one naming each of w16, w17, w18, w19
#    and "per-log cap", none naming w00 to w15. Needs check 3's logs (run it with caps).
#  5 gv04: GV04_SPEC=188e5b8 bash tests/gv04/gate.sh --subset: SUBSET PASS, or exit 1 with PASS
#    oracle_unchanged, admission, nodes, gv02_nodes and its only FAIL change_set (its allowlist
#    predates this item); gv02_nodes may FAIL too when GV.02's signed_without_gov_crypto is its
#    gv02.log's only FAIL and the other 10 verdicts PASS (retired, GV.08 round 2, read as
#    tests/gv08/gate.sh reads it). GV.04's hold-then-release lives here (admission and nodes).
#  6 gv07 (full run only): GV07_SPEC=44e963c bash tests/gv07/gate.sh --subset: SUBSET PASS, or exit
#    1 with PASS oracle_unchanged, second_genesis, nodes, readout, editor_lite, only FAIL change_set.
#  7 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh: exit 0 with GATE PASS, or exit 1
#    whose only FAIL is http, with PASS oracle_unchanged, port_bytes, names, cluster, editor, and
#    tests/nw39/g0_reread.py on its transcripts exiting 0 (NW.39's re-ruling, unchanged).
# --subset runs 0 to 5 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The
# full run exits 0 with GATE PASS only when 0 to 7 pass. Exit 1 when a check fails or is not run, 2
# on a set-up error. GV10_ONLY (comma list of check names) runs those only and never passes (red
# proofs and arms). Takes cargo.lock and nodes.lock itself, and the gates it runs take them too:
# never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=454f571
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV10_OUT:-$LOCKS/GV.10/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
ONLY=${GV10_ONLY:-}
TESTS=(gv10_one_origin_past_its_cap_is_dropped_counted_and_caught_up gv10_many_origins_reach_the_per_log_cap)
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: GV10_ONLY=$ONLY"; fail=1; return 1; }; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"
changes() { { git diff --name-only "$BASE" -- "$@"; git ls-files --others --exclude-standard -- "$@"; } | sort -u; }

# A sub-gate passes on exit 3 with SUBSET PASS, or exit 1 with every named check PASS and no
# FAIL, SETUP or NOT RUN line but the allowed FAIL names and "NOT RUN ...: subset ...".
sub() { # name log code allowed-fail-regex check...
  local name=$1 log=$2 code=$3 allow=$4 held=1 c others; shift 4
  for c in "$@"; do grep -qE "^PASS $c( |$)" "$log" || held=0; done
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | grep -vE "^FAIL ($allow)(:|$)|^NOT RUN [^:]*: subset")
  if { [ "$code" = 3 ] && grep -qx 'SUBSET PASS' "$log"; } || { [ "$code" = 1 ] && [ $held = 1 ] && [ -z "$others" ]; }; then
    echo "PASS $name ($(grep -E '^PASS' "$log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad "$name" "exit $code; $(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
}

# 0
if on oracle_unchanged; then
  SPEC=${GV10_SPEC:-$(git log -1 --format=%H --grep='^GV\.10 oracle')}
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no GV.10 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  stray=$(changes . | grep -vE '^(adapters/(governed|interp)/src/.+|moirai-interp/tests/gv10_caps\.rs|tests/gv10/.+)$')
  if [ -z "$stray" ]; then echo "PASS change_set ($(changes . | grep -c .) files since $BASE)"
  else bad change_set "outside the registered paths: $(echo $stray | head -c 600)"; fi
fi

# 2
if on fmt; then
  files=$(changes adapters | grep -E '^adapters/[^/]+/src/.+\.rs$' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
  # shellcheck disable=SC2086
  out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
  if [ $code = 0 ]; then echo "PASS fmt ($(echo $files | wc -w) files)"; else bad fmt "$(head -n 3 <<<"$out")"; fi
fi

# 3
if on caps; then
  notok=""
  for t in "${TESTS[@]}"; do
    cargo_ test -j 2 --locked -p moirai-interp --features network --test gv10_caps -- --exact "$t" --nocapture --test-threads=1 > "$OUT/$t.log" 2>&1; code=$?
    { [ $code = 0 ] && grep -q "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out" "$OUT/$t.log"; } || notok="$notok $t"
  done
  if [ -z "$notok" ]; then echo "PASS caps (${#TESTS[@]} tests)"
  else bad caps "not ok:$notok; $(for t in $notok; do grep -E '^error(\[|:)|panicked at' -A1 "$OUT/$t.log" | grep -vE '^--$' | head -n 4 | cut -c1-300; done | tr '\n' ' ')"; fi
fi

# 4
if on drop_lines; then
  one=$OUT/${TESTS[0]}.log many=$OUT/${TESTS[1]}.log
  if [ ! -f "$one" ] || [ ! -f "$many" ]; then bad drop_lines "check caps did not run"
  else
    lines() { grep -E 'dropped' "$1" | grep -E 'per-(origin|log) cap'; }
    why=""
    n=$(lines "$one" | grep -c .); [ "$n" = 1 ] || why="$why one-origin: $n drop lines, not 1;"
    [ "$(lines "$one" | grep -w fl | grep -c 'per-origin cap')" = 1 ] || why="$why one-origin: no drop line naming fl and per-origin cap;"
    n=$(lines "$many" | grep -c .); [ "$n" = 4 ] || why="$why many-origins: $n drop lines, not 4;"
    for w in w16 w17 w18 w19; do [ "$(lines "$many" | grep -w $w | grep -c 'per-log cap')" = 1 ] || why="$why many-origins: not exactly 1 drop line naming $w and per-log cap;"; done
    for i in $(seq -w 0 15); do [ "$(lines "$many" | grep -cw "w$i")" = 0 ] || why="$why many-origins: a drop line names w$i;"; done
    if [ -z "$why" ]; then echo "PASS drop_lines (1 and 4)"; else bad drop_lines "$why"; fi
  fi
fi

# 5
if on gv04; then
  GV04_SPEC=188e5b8 GV04_OUT="$OUT/gv04" bash tests/gv04/gate.sh --subset > "$OUT/gv04.log" 2>&1; code=$?
  g="$OUT/gv04/gv02.log"
  if [ "$(grep -cE '^GV02 .* PASS$' "$g" 2>/dev/null)" = 10 ] && [ "$(grep -cE '^GV02 [a-z]+ [a-z_]+ FAIL' "$g")" = 1 ] \
    && grep -q '^GV02 config signed_without_gov_crypto FAIL: ' "$g"; then
    sub gv04 "$OUT/gv04.log" $code 'change_set|gv02_nodes' oracle_unchanged admission nodes
  else sub gv04 "$OUT/gv04.log" $code change_set oracle_unchanged admission nodes gv02_nodes; fi
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN gv07, g0: subset (the full run's)"
  echo "GV10_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 6
if on gv07; then
  GV07_SPEC=44e963c GV07_OUT="$OUT/gv07" bash tests/gv07/gate.sh --subset > "$OUT/gv07.log" 2>&1; code=$?
  sub gv07 "$OUT/gv07.log" $code change_set oracle_unchanged second_genesis nodes readout editor_lite
fi

# 7
if on g0; then
  GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
  if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else
    held=1; for c in oracle_unchanged port_bytes names cluster editor; do grep -qE "^PASS $c( |$)" "$OUT/g0.log" || held=0; done
    others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/g0.log" | grep -vE '^FAIL http:|^NOT RUN cost:')
    python3 -I -B tests/nw39/g0_reread.py "$OUT/g0" > "$OUT/g0_reread.log" 2>&1; rc=$?
    sed 's/^/  /' "$OUT/g0_reread.log"
    if [ $code = 1 ] && [ $held = 1 ] && [ -z "$others" ] && [ $rc = 0 ]; then
      echo "PASS g0 (re-ruled by NW.39: http differs only by join refusals; $(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
    else bad g0 "exit $code; reread exit $rc; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
  fi
fi

echo "GV10_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
