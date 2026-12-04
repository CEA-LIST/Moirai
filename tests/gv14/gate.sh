#!/usr/bin/env bash
# GV.14 gate (vault spec/items/GV.14.md): the governance door, the export and lookup routes, gov-mint.
# Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject
#    starts "GV.14 oracle" (GV14_SPEC overrides), and no #[test] or #[cfg(test)] line added or
#    removed in any other .rs file since then.
#  1 change_set since 730e4d6: only Cargo.toml, Cargo.lock, tools/gov-mint/**, moirai-governance/src/**.rs,
#    adapters/governed/src/**.rs, moirai-interp/{Cargo.toml, examples/model_node.rs} and tests/gv14.
#  2 fmt: rustfmt --check on the changed .rs files outside tests/.
#  3 lock: tests/gv01/lock_check.py against 730e4d6 adds gov-mint alone and moves nothing.
#  4 mint: tools/gov-mint builds, "cargo tree" of it names no network crate, and tests/gv14/mint.py's
#    6 cases PASS.
#  5 door: tests/gv14/door.py's 14 cases PASS.
#  6 gv09: GV.09's vector (7 checks), its port tests (3 ok) and its genesis.py (GV09 GENESIS OK).
#  7 gv12: moirai-interp's gv12_seed_file, 12 passed.
#  8 gv07 (full run only): GV07_SPEC=44e963c bash tests/gv07/gate.sh --subset: SUBSET PASS, or exit 1 with
#    PASS oracle_unchanged, second_genesis, nodes, readout, editor_lite, only FAIL change_set.
#  9 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh: exit 0 with GATE PASS, or exit 1 whose
#    only FAIL is http, with PASS oracle_unchanged, port_bytes, names, cluster, editor, and
#    tests/nw39/g0_reread.py on its transcripts exiting 0 (NW.39's re-ruling, unchanged); and the
#    model_node it ran (and GV.07's) is byte for byte the one checks 4 to 6 ran.
# The target is shared with other lanes and cargo tells their artifacts from ours by file times alone, so
# every cargo call here touches the in-scope sources inside the lock, and binaries are hard linked into
# $OUT/bin there. 8 and 9 build by themselves: run the full gate while no other lane builds.
# --subset runs 0 to 7 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The full run
# exits 0 with GATE PASS only when 0 to 9 pass. Exit 1 when a check fails or is not run, 2 on a set-up
# error. GV14_ONLY (comma list of check names) runs those only and never passes (arms). Takes cargo.lock
# and nodes.lock itself, and the gates it runs take them too: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/gv14
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=730e4d6
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV14_OUT:-$LOCKS/GV.14/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
T=$CARGO_TARGET_DIR/debug
ONLY=${GV14_ONLY:-}
OPS=tests/gv00/model-ops.json
OPS_SHA=05b2656365c69ce12f5d7071920709a3585fe42dedc0fe014a48bc1e6050b516
MINT_CASES=(keygen starts detune_hash bootstrap_hash chain refusals)
DOOR_CASES=(refused body inserted broadcast known parked roles export lookup offline refold unjoined lite off)
touched() { find moirai-governance adapters moirai-interp tools -name '*.rs' -not -path '*/target/*' -exec touch {} + 2>/dev/null; }
export -f touched
cargo_() { flock "$LOCKS/cargo.lock" bash -c 'touched; exec nice -n 10 cargo "$@"' cargo "$@"; }
ns() { flock "$LOCKS/nodes.lock" timeout "$1" unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' "${@:2}"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: GV14_ONLY=$ONLY"; fail=1; return 1; }; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
[ "$(sha256sum < "$OPS" | cut -c1-64)" = "$OPS_SHA" ] || { echo "SETUP: $OPS is not GV.00's pinned op script"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT/bin" || exit 2
git rev-parse HEAD > "$OUT/head.txt"
changes() { { git diff --name-only "$BASE" -- "$@"; git ls-files --others --exclude-standard -- "$@"; } | sort -u; }

# 0
if on oracle_unchanged; then
  SPEC=${GV14_SPEC:-$(git log -1 --format=%H --grep='^GV\.14 oracle')}
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no GV.14 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  stray=$(changes . | grep -vE '^(Cargo\.(toml|lock)|tools/gov-mint/.+|moirai-governance/src/.+\.rs|adapters/governed/src/.+\.rs|moirai-interp/(Cargo\.toml|examples/model_node\.rs)|tests/gv14/.+)$')
  if [ -z "$stray" ]; then echo "PASS change_set ($(changes . | grep -c .) files since $BASE)"
  else bad change_set "outside the registered paths: $(echo $stray | head -c 600)"; fi
fi

# 2
if on fmt; then
  files=$(changes . | grep -E '\.rs$' | grep -vE '(^|/)tests/' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
  # shellcheck disable=SC2086
  out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
  if [ $code = 0 ]; then echo "PASS fmt ($(echo $files | wc -w) files)"; else bad fmt "$(head -n 3 <<<"$out")"; fi
fi

# 3
if on lock; then
  python3 -I -B tests/gv01/lock_check.py . "$BASE" > "$OUT/lock.log" 2>&1
  rest=$(grep -vE '^UNNEEDED gov-mint ' "$OUT/lock.log")
  if grep -qE '^lock_check: added (nothing|gov-mint [0-9.]+)$' "$OUT/lock.log" && [ "$(echo "$rest" | grep -c .)" = 1 ]; then echo "PASS lock ($rest)"
  else bad lock "$(head -n 5 "$OUT/lock.log" | tr '\n' ' ' | cut -c1-500)"; fi
fi

# binaries: built and hard linked inside one hold of the lock (a missing gov-mint is check 4's failure)
if [ -z "$ONLY" ] || [[ ",$ONLY," =~ ,(mint|door|gv09), ]]; then
  flock "$LOCKS/cargo.lock" bash -c 'touched; c() { nice -n 10 cargo build -j 2 --locked "$@"; }
    c -p moirai-interp --features network --example model_node && c -p moirai-bootnode --bin moirai-bootnode \
      && c -p moirai-governance --example gov_bootstrap \
      && ln -f "$1/examples/model_node" "$1/moirai-bootnode" "$1/examples/gov_bootstrap" "$2/" || exit 2
    c -p gov-mint && ln -f "$1/gov-mint" "$2/" || exit 4' build "$T" "$OUT/bin" > "$OUT/build.log" 2>&1
  case $? in 0|4) ;; *) echo "SETUP: a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2 ;; esac
  (cd "$OUT/bin" && sha256sum -- *) > "$OUT/binaries.sha256"
fi
mkdir -p "$OUT/metamodels" && cp moirai-interp/tests/fixtures/json.metamodel.json "$OUT/metamodels/json.json" || exit 2
held() { (cd "$OUT/bin" && sha256sum --quiet -c ../binaries.sha256) || { echo "SETUP: a binary changed under $1"; exit 2; }; }
judge() { # name log code ok-line prefix cases...
  local name=$1 log=$2 code=$3 last=$4 prefix=$5 c missing=""; shift 5
  [ "$code" = 2 ] && { echo "SETUP: $name: $(grep -E 'SETUP|Error' "$log" | head -n 3 | cut -c1-600)"; exit 2; }
  for c in "$@"; do grep -qx "$prefix $c PASS" "$log" || missing="$missing $c"; done
  if [ "$code" = 0 ] && [ -z "$missing" ] && grep -qx "$last" "$log"; then echo "PASS $name ($# cases)"
  else bad "$name" "exit $code; not passed:$missing; $(grep -E "^$prefix .* FAIL" "$log" | cut -c1-220 | tr '\n' ' ')"; fi
}

# 4
if on mint; then
  if [ ! -x "$OUT/bin/gov-mint" ]; then bad mint "gov-mint does not build: $(grep -E '^error' -A2 "$OUT/build.log" | head -n 3 | tr '\n' ' ' | cut -c1-300)"
  else
    net=$(cargo_ tree --locked -p gov-mint -e normal --prefix none 2>&1 | grep -E '^(reqwest|tokio|mio|socket2|hyper|tiny_http|zenoh|moirai-net)' | head -n 3)
    ns 300 python3 -I -B "$HERE/mint.py" --out "$OUT/mint" --node "$OUT/bin/model_node" --bootstrap "$OUT/bin/gov_bootstrap" --mint "$OUT/bin/gov-mint" > "$OUT/mint.log" 2>&1; code=$?
    held mint
    if [ -n "$net" ]; then bad mint "gov-mint's closure names $net"; else judge mint "$OUT/mint.log" $code 'GV14 MINT OK' 'GV14 mint' "${MINT_CASES[@]}"; fi
  fi
fi

# 5
if on door; then
  ns 1500 python3 -I -B "$HERE/door.py" --out "$OUT/door" --node "$OUT/bin/model_node" --boot "$OUT/bin/moirai-bootnode" \
    --bootstrap "$OUT/bin/gov_bootstrap" --mm "$OUT/metamodels" --ops "$OPS" > "$OUT/door.log" 2>&1; code=$?
  held door
  judge door "$OUT/door.log" $code 'GV14 DOOR OK' 'GV14 door' "${DOOR_CASES[@]}"
fi

# 6
if on gv09; then
  why=""
  cargo_ test -j 2 --locked -p moirai-governance --test gv09_vector -- --nocapture --test-threads=1 > "$OUT/gv09-vector.log" 2>&1 || why="vector exit $?;"
  cargo_ test -j 2 --locked -p moirai-interp --features network --test gv09_log_bound -- --test-threads=1 > "$OUT/gv09-port.log" 2>&1 || why="$why port exit $?;"
  grep -q 'test result: ok. 3 passed; 0 failed; 0 ignored' "$OUT/gv09-port.log" || why="$why port not 3 ok;"
  [ "$(grep -cE 'GV09 vector .* PASS' "$OUT/gv09-vector.log")" = 7 ] || why="$why vector not 7 PASS;"
  ns 900 python3 -I -B tests/gv09/genesis.py --out "$OUT/gv09-genesis" --node "$OUT/bin/model_node" --bootstrap "$OUT/bin/gov_bootstrap" > "$OUT/gv09-genesis.log" 2>&1 || why="$why genesis exit $?;"
  held gv09
  grep -qx 'GV09 GENESIS OK' "$OUT/gv09-genesis.log" || why="$why $(grep -E ' FAIL|SETUP' "$OUT/gv09-genesis.log" | head -n 3 | cut -c1-200 | tr '\n' ' ')"
  if [ -z "$why" ]; then echo "PASS gv09 (vector 7, port 3, genesis 9)"; else bad gv09 "$why"; fi
fi

# 7
if on gv12; then
  flock "$LOCKS/nodes.lock" flock "$LOCKS/cargo.lock" bash -c 'touched; nice -n 10 cargo build -j 2 --locked -p moirai-interp --features network --example model_node \
    && exec nice -n 10 cargo test -j 2 --locked -p moirai-interp --features network --test gv12_seed_file -- --test-threads=1' > "$OUT/gv12.log" 2>&1; code=$?
  if [ $code = 0 ] && grep -q 'test result: ok. 12 passed; 0 failed; 0 ignored' "$OUT/gv12.log"; then echo "PASS gv12 (12 tests)"
  else bad gv12 "exit $code; $(grep -E '^error|FAILED|panicked' "$OUT/gv12.log" | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN gv07, g0: subset (the full run's)"
  echo "GV14_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

same() { [ "$(grep -F "$(grep -E ' model_node$' "$OUT/binaries.sha256" 2>/dev/null | cut -c1-64)" "$1" | grep -cE '/examples/model_node$')" -gt 0 ]; }

# 8
if on gv07; then
  touched
  GV07_SPEC=44e963c GV07_OUT="$OUT/gv07" bash tests/gv07/gate.sh --subset > "$OUT/gv07.log" 2>&1; code=$?
  ok=1; for c in oracle_unchanged second_genesis nodes readout editor_lite; do grep -qE "^PASS $c( |$)" "$OUT/gv07.log" || ok=0; done
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/gv07.log" | grep -vE '^FAIL change_set(:|$)|^NOT RUN [^:]*: subset')
  if ! same "$OUT/gv07/binaries.sha256"; then bad gv07 "its model_node is not the one checks 4 to 6 ran: another lane built meanwhile"
  elif { [ $code = 3 ] && grep -qx 'SUBSET PASS' "$OUT/gv07.log"; } || { [ $code = 1 ] && [ $ok = 1 ] && [ -z "$others" ]; }; then
    echo "PASS gv07 ($(grep -E '^PASS' "$OUT/gv07.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad gv07 "exit $code; $(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/gv07.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 9
if on g0; then
  touched
  GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
  held=1; for c in oracle_unchanged port_bytes names cluster editor; do grep -qE "^PASS $c( |$)" "$OUT/g0.log" || held=0; done
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/g0.log" | grep -vE '^FAIL http:|^NOT RUN cost:')
  python3 -I -B tests/nw39/g0_reread.py "$OUT/g0" > "$OUT/g0_reread.log" 2>&1; rc=$?
  sed 's/^/  /' "$OUT/g0_reread.log"
  if ! same "$OUT/g0/binaries.sha256"; then bad g0 "its model_node is not the one checks 4 to 6 ran: another lane built meanwhile"
  elif [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  elif [ $code = 1 ] && [ $held = 1 ] && [ -z "$others" ] && [ $rc = 0 ]; then
    echo "PASS g0 (re-ruled by NW.39: http differs only by join refusals; $(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad g0 "exit $code; reread exit $rc; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
fi

echo "GV14_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
