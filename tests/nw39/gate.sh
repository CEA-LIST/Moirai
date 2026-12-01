#!/usr/bin/env bash
# NW.39 gate (vault spec/items/NW.39.md): model_node started with BOOTNODE_URL and no PEERS (nor
# PEERS_FILE) joins before it writes, on every hosted model log. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject
#    starts "NW.39 oracle" (NW39_SPEC overrides), and no #[test] or #[cfg(test)] line added or
#    removed in any other .rs file since then.
#  1 change_set since 13674f4: only moirai-interp/examples/model_node.rs, adapters/interp/** and
#    adapters/governed/** outside their tests/, Cargo.lock and tests/nw39/.
#  2 fmt: rustfmt --check on the changed .rs files.
#  3 model_join: tests/nw39/model_join.py on this HEAD's model_node, moirai-bootnode and
#    gov_bootstrap, in a network namespace with only loopback: every schedule PASS.
#  4 nw34_model_node: tests/nw34/gate.sh with model_node built from this HEAD instead of 112289a:
#    exit 0, NW34_GATE fail=0, the three model_node/discovery schedules PASS, and the one registered
#    difference: in late_joiner_with_history c's write while it finds nobody is refused naming the
#    session join (its facts.json c_offline_write).
#  5 nw37: bash tests/nw37/gate.sh subset ends SUBSET PASS, or exits 1 with PASS fmt, race_first,
#    bootnode_restart, lone_first, nw35, nw34 and no FAIL but oracle_unchanged and change_set.
#  6 gv08: GV08_SPEC=21bb517 bash tests/gv08/gate.sh --subset, read as check 5 (PASS
#    oracle_unchanged, one_binary, signed, modes, fail_closed, governance_lib, lite; only FAIL
#    change_set).
#  7 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh: exit 0 with GATE PASS, or exit 1
#    whose only FAIL is http, with PASS oracle_unchanged, port_bytes, names, cluster, editor, and
#    tests/nw39/g0_reread.py on its transcripts exiting 0 (the re-ruling: only a local write answered
#    with the join refusal may differ from 112289a).
#  8 gv07 (full run only): GV07_SPEC=44e963c bash tests/gv07/gate.sh --subset, read as check 5 (PASS
#    oracle_unchanged, second_genesis, nodes, readout, editor_lite; only FAIL change_set).
# --subset runs 0 to 6 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The
# full run exits 0 with GATE PASS only when 0 to 8 pass. Exit 1 when a check fails or is not run, 2
# on a set-up error. NW39_ONLY (comma list of check names) runs those only and never passes (red
# proofs and arms). The gates it runs take cargo.lock and nodes.lock themselves: never wrap this one
# in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/nw39
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=13674f48d63fe89acdabe5bbdc0659cad67a3dd3
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${NW39_OUT:-$LOCKS/NW.39/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
T=$CARGO_TARGET_DIR/debug
OPS=tests/gv00/model-ops.json
OPS_SHA=05b2656365c69ce12f5d7071920709a3585fe42dedc0fe014a48bc1e6050b516
ONLY=${NW39_ONLY:-}
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
ns() { flock "$LOCKS/nodes.lock" timeout "$1" unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' "${@:2}"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: NW39_ONLY=$ONLY"; fail=1; return 1; }; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
[ "$(sha256sum < "$OPS" | cut -c1-64)" = "$OPS_SHA" ] || { echo "SETUP: $OPS is not GV.00's pinned op script"; exit 2; }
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
  SPEC=${NW39_SPEC:-$(git log -1 --format=%H --grep='^NW\.39 oracle' -- "$HERE")}
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no NW.39 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  stray=$(changes . | grep -vE '^(moirai-interp/examples/model_node\.rs|adapters/(interp|governed)/.+|Cargo\.lock|tests/nw39/.+)$'; changes adapters | grep -E '^adapters/[^/]+/tests/')
  if [ -z "$stray" ]; then echo "PASS change_set ($(changes . | grep -c .) files since ${BASE:0:7})"
  else bad change_set "outside the registered paths: $(echo $stray | head -c 600)"; fi
fi

# 2
if on fmt; then
  files=$(changes moirai-interp/examples adapters | grep -E '\.rs$' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
  out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
  if [ $code = 0 ]; then echo "PASS fmt ($(echo $files | wc -w) files)"; else bad fmt "$(head -n 3 <<<"$out")"; fi
fi

# 3
if on model_join; then
  { cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
    && cargo_ build -j 2 --locked -p moirai-bootnode --bin moirai-bootnode \
    && cargo_ build -j 2 --locked -p moirai-governance --example gov_bootstrap; } > "$OUT/build.log" 2>&1 \
    || { echo "SETUP: a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
  sha256sum "$T/examples/model_node" "$T/moirai-bootnode" "$T/examples/gov_bootstrap" > "$OUT/binaries.sha256"
  mkdir -p "$OUT/metamodels" && cp moirai-interp/tests/fixtures/json.metamodel.json "$OUT/metamodels/json.json" || exit 2
  ns 1800 python3 -I -B "$HERE/model_join.py" --out "$OUT/model_join" --node "$T/examples/model_node" --boot "$T/moirai-bootnode" \
    --bootstrap "$T/examples/gov_bootstrap" --mm "$OUT/metamodels" --ops "$OPS" > "$OUT/model_join.log" 2>&1; code=$?
  grep -E '^NW39 ' "$OUT/model_join.log" | grep -v MODEL_JOIN | cut -c1-500 | sed 's/^/  /'
  [ $code = 2 ] && { echo "SETUP: model_join.py: $(grep -E 'SETUP|Error' "$OUT/model_join.log" | head -n 3 | cut -c1-600)"; exit 2; }
  n=$(grep -cE '^NW39 (lone_first|held_peer|race|bootnode_restart|with_peers|modes) PASS ' "$OUT/model_join.log")
  if [ $code = 0 ] && [ "$n" = 6 ] && grep -qx 'NW39 MODEL_JOIN OK' "$OUT/model_join.log"; then echo "PASS model_join (6 schedules; model_node $(cut -c1-12 < "$OUT/binaries.sha256" | head -n 1))"
  else bad model_join "exit $code, $n of 6 schedules PASS"; fi
fi

# 4
if on nw34_model_node; then
  head=$(git rev-parse HEAD)
  script=$(sed "s/^MODEL_COMMIT=112289a$/MODEL_COMMIT=$head/" tests/nw34/gate.sh)
  if [ "$(grep -cx "MODEL_COMMIT=$head" <<<"$script")" != 1 ]; then bad nw34_model_node "tests/nw34/gate.sh has no MODEL_COMMIT=112289a line"
  else
    NW34_MODEL_REPO="$ROOT" NW34_SCRATCH="$OUT/nw34" NW34_MODEL_TARGET="$OUT/target-head" \
      bash -c "$script" "$ROOT/tests/nw34/gate.sh" > "$OUT/nw34.log" 2>&1; code=$?
    n=$(grep -cE '^  NW34 model_node/discovery [a-z_]+ PASS$' "$OUT/nw34.log")
    refusal=$(python3 -I -c 'import json,sys
f=json.load(open(sys.argv[1]))["model_node/discovery late_joiner_with_history"]["c_offline_write"]
a=f["answer"]; t=str(a.get("message") or a.get("error") or "") if isinstance(a,dict) else str(a)
print("ok" if f["success"] is False and "join" in t.lower() and "session" in t.lower() else "not the join refusal: "+json.dumps(f)[:300])' "$OUT/nw34/run/facts.json" 2>&1)
    if [ $code = 0 ] && grep -qx 'NW34_GATE fail=0' "$OUT/nw34.log" && [ "$n" = 3 ] && [ "$refusal" = ok ]; then
      echo "PASS nw34_model_node (model_node $head; 3 model_node schedules; c's offline write refused naming the join)"
    else bad nw34_model_node "exit $code, $n of 3 model_node schedules PASS; c_offline_write $(echo "$refusal" | tail -n 1 | cut -c1-300); $(grep -E '^(FAIL|SETUP)|^  NW34 .*FAIL' "$OUT/nw34.log" | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
  fi
fi

# 5
if on nw37; then
  NW37_SCRATCH="$OUT/nw37" bash tests/nw37/gate.sh subset > "$OUT/nw37.log" 2>&1; code=$?
  grep -E '^  NW37 [a-z_]+ (PASS|FAIL) [0-9]+/[0-9]+$' "$OUT/nw37.log"
  sub nw37 "$OUT/nw37.log" $code 'oracle_unchanged|change_set' fmt race_first bootnode_restart lone_first nw35 nw34
fi

# 6
if on gv08; then
  GV08_SPEC=21bb517 GV08_OUT="$OUT/gv08" bash tests/gv08/gate.sh --subset > "$OUT/gv08.log" 2>&1; code=$?
  sub gv08 "$OUT/gv08.log" $code change_set oracle_unchanged one_binary signed modes fail_closed governance_lib lite
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN g0, gv07: subset (the full run's)"
  echo "NW39_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 7
if on g0; then
  GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
  if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else
    held=1; for c in oracle_unchanged port_bytes names cluster editor; do grep -qE "^PASS $c( |$)" "$OUT/g0.log" || held=0; done
    others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/g0.log" | grep -vE '^FAIL http:|^NOT RUN cost:')
    python3 -I -B "$HERE/g0_reread.py" "$OUT/g0" > "$OUT/g0_reread.log" 2>&1; rc=$?
    sed 's/^/  /' "$OUT/g0_reread.log"
    if [ $code = 1 ] && [ $held = 1 ] && [ -z "$others" ] && [ $rc = 0 ]; then
      echo "PASS g0 (re-ruled: http differs only by join refusals; $(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
    else bad g0 "exit $code; reread exit $rc; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
  fi
fi

# 8
if on gv07; then
  GV07_SPEC=44e963c GV07_OUT="$OUT/gv07" bash tests/gv07/gate.sh --subset > "$OUT/gv07.log" 2>&1; code=$?
  sub gv07 "$OUT/gv07.log" $code change_set oracle_unchanged second_genesis nodes readout editor_lite
fi

echo "NW39_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
