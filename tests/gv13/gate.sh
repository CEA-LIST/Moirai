#!/usr/bin/env bash
# GV.13 gate (vault spec/items/GV.13.md): GET /api/model/{id}/version on model_node, the hosted log's
# delivered frontier as JCS bytes, in off, lite and signed. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject
#    starts "GV.13 oracle" (GV13_SPEC overrides), and no #[test] or #[cfg(test)] line added or
#    removed in any other .rs file since then.
#  1 change_set since 0539b0e: only moirai-interp/examples/model_node.rs besides tests/gv13.
#  2 version: tests/gv13/version.py in a network namespace with only loopback, its 15 checks PASS
#    and GV13 VERSION OK.
#  3 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh: exit 0 with GATE PASS, or exit 1
#    whose only FAIL is http, with PASS oracle_unchanged, port_bytes, names, cluster, editor, and
#    tests/nw39/g0_reread.py on its transcripts exiting 0 (NW.39's re-ruling, read as tests/gv10/gate.sh
#    reads it).
# --subset runs 0 to 2 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The
# full run exits 0 with GATE PASS only when 0 to 3 pass. Exit 1 when a check fails or is not run, 2
# on a set-up error. Takes cargo.lock and nodes.lock itself, and G0 takes them too: never wrap it
# in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=0539b0e
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV13_OUT:-$LOCKS/GV.13/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
OPS=tests/gv00/model-ops.json
OPS_SHA=05b2656365c69ce12f5d7071920709a3585fe42dedc0fe014a48bc1e6050b516
N_CHECKS=15
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
ns() { flock "$LOCKS/nodes.lock" timeout "$1" unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' "${@:2}"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
[ "$(sha256sum < "$OPS" | cut -c1-64)" = "$OPS_SHA" ] || { echo "SETUP: $OPS is not GV.00's pinned op script"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"
changes() { { git diff --name-only "$BASE" -- "$@"; git ls-files --others --exclude-standard -- "$@"; } | sort -u; }

# 0
SPEC=${GV13_SPEC:-$(git log -1 --format=%H --grep='^GV\.13 oracle')}
if [ -z "$SPEC" ]; then bad oracle_unchanged "no GV.13 oracle commit"
else
  t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
  inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
  if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
  else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
fi

# 1
stray=$(changes . | grep -vE '^(moirai-interp/examples/model_node\.rs|tests/gv13/.+)$')
if [ -z "$stray" ]; then echo "PASS change_set ($(changes . | grep -c .) files since $BASE)"
else bad change_set "outside the registered paths: $(echo $stray | head -c 600)"; fi

# builds: the executables cargo names, hashed in binaries.sha256 (shortcut: a shared target's
# examples/ link can be relinked by another lane's build between build and run; copy it if that bites)
exe() { grep -o '"executable":"[^"]*'"$1"'[^"]*"' "$OUT/build.json" | tail -n 1 | cut -d'"' -f4; }
{ cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node --message-format=json \
  && cargo_ build -j 2 --locked -p moirai-bootnode --bin moirai-bootnode --message-format=json \
  && cargo_ build -j 2 --locked -p moirai-governance --example gov_bootstrap --message-format=json; } > "$OUT/build.json" 2> "$OUT/build.log" \
  || { echo "SETUP: a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
NODE=$(exe model_node) BOOTNODE=$(exe moirai-bootnode) BOOT=$(exe gov_bootstrap)
[ -x "$NODE" ] && [ -x "$BOOTNODE" ] && [ -x "$BOOT" ] || { echo "SETUP: no executable named by cargo"; exit 2; }
sha256sum "$NODE" "$BOOTNODE" "$BOOT" > "$OUT/binaries.sha256"
mkdir -p "$OUT/metamodels" && cp moirai-interp/tests/fixtures/json.metamodel.json "$OUT/metamodels/json.json" || exit 2

# 2
ns 900 python3 -I -B tests/gv13/version.py --out "$OUT/version" --node "$NODE" --boot "$BOOTNODE" \
  --bootstrap "$BOOT" --mm "$OUT/metamodels" --ops "$OPS" > "$OUT/version.log" 2>&1; code=$?
[ $code = 2 ] && { echo "SETUP: version.py: $(grep -E 'SETUP|Error' "$OUT/version.log" | head -n 3 | cut -c1-600)"; exit 2; }
n=$(grep -cE '^GV13 CHECK [a-z]+ [a-z]+ PASS' "$OUT/version.log")
if [ $code = 0 ] && [ "$n" = $N_CHECKS ] && grep -qx 'GV13 VERSION OK' "$OUT/version.log"; then echo "PASS version ($n checks)"
else bad version "exit $code; $n of $N_CHECKS PASS; $(grep -E '^GV13 CHECK .* FAIL' "$OUT/version.log" | cut -c1-300 | head -n 6 | tr '\n' ' ')"; fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN g0: subset (the full run's)"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 3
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

[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
