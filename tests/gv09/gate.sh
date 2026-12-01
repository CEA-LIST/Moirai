#!/usr/bin/env bash
# GV.09 gate (vault spec/items/GV.09.md): the signed wire, once. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject
#    starts "GV.09 oracle" (GV09_SPEC overrides), and no #[test] or #[cfg(test)] line added or
#    removed in any other .rs file since then.
#  1 change_set since e96da1e: only moirai-governance/{Cargo.toml,src/**.rs,examples/gov_bootstrap.rs},
#    adapters/governed/** and adapters/interp/** outside their tests/, moirai-interp/{Cargo.toml,
#    examples/model_node.rs}, Cargo.lock, and this item's oracle files.
#  2 fmt: rustfmt --check on the changed .rs files outside tests/.
#  3 lock: tests/gv01/lock_check.py against e96da1e exits 0 (a new crate must come in through
#    moirai-governance and move no locked package).
#  4 vector: moirai-governance/tests/gv09_vector.rs, its 7 checks PASS (DT.18's v2 bytes).
#  5 port: moirai-interp/tests/gv09_log_bound.rs, its 3 tests ok.
#  6 genesis: tests/gv09/genesis.py, its 9 cases PASS, in a network namespace with only loopback.
#  7 gv08: GV08_SPEC=21bb517 bash tests/gv08/gate.sh --subset: SUBSET PASS, or exit 1 with PASS
#    oracle_unchanged, one_binary, signed, modes, fail_closed, governance_lib, lite and its only FAIL
#    change_set (its allowlist predates this item).
#  8 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh: exit 0 with GATE PASS, or exit 1
#    whose only FAIL is http, with PASS oracle_unchanged, port_bytes, names, cluster, editor, and
#    tests/nw39/g0_reread.py on its transcripts exiting 0 (NW.39's re-ruling, unchanged).
#  9 gv07 (full run only): GV07_SPEC=44e963c bash tests/gv07/gate.sh --subset: SUBSET PASS, or exit 1
#    with PASS oracle_unchanged, second_genesis, nodes, readout, editor_lite, only FAIL change_set.
# --subset runs 0 to 7 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The
# full run exits 0 with GATE PASS only when 0 to 9 pass. Exit 1 when a check fails or is not run, 2
# on a set-up error. GV09_ONLY (comma list of check names) runs those only and never passes (red
# proofs and arms). Takes cargo.lock and nodes.lock itself, and the gates it runs take them too:
# never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/gv09
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=e96da1eb33cfcd28dc4841d9bb5a085a5bf2fa18
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV09_OUT:-$LOCKS/GV.09/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
T=$CARGO_TARGET_DIR/debug
ONLY=${GV09_ONLY:-}
PORT_NAMES=(gv09_signed_an_op_moved_to_another_model_log_is_refused_with_its_cause gv09_lite_names_bind_the_model_log gv09_signed_names_bind_the_model_log)
VECTOR=(sign digest lite_digest attest "other_log 11111111111111111111111111111111_f2" "other_log 11111111111111111111111111111111" v1_refused)
CASES=(detune_hex_starts b64_genesis b64_principal_ops1 bad_signature_ops0 bad_signature_genesis lite_decode_ops0 lite_fold_ops1 bootstrap_signed bootstrap_lite)
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
ns() { flock "$LOCKS/nodes.lock" timeout "$1" unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' "${@:2}"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: GV09_ONLY=$ONLY"; fail=1; return 1; }; }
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
  SPEC=${GV09_SPEC:-$(git log -1 --format=%H --grep='^GV\.09 oracle' -- "$HERE")}
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no GV.09 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  stray=$(changes . | grep -vE '^(moirai-governance/(Cargo\.toml|src/.+\.rs|examples/gov_bootstrap\.rs|tests/gv09_vector\.rs)|adapters/(governed|interp)/.+|moirai-interp/(Cargo\.toml|examples/model_node\.rs|tests/gv09_log_bound\.rs)|Cargo\.lock|tests/gv09/.+)$'; changes adapters | grep -E '^adapters/[^/]+/tests/')
  if [ -z "$stray" ]; then echo "PASS change_set ($(changes . | grep -c .) files since ${BASE:0:7})"
  else bad change_set "outside the registered paths: $(echo $stray | head -c 600)"; fi
fi

# 2
if on fmt; then
  files=$(changes moirai-governance moirai-interp/examples adapters | grep -E '\.rs$' | grep -vE '(^|/)tests/' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
  # shellcheck disable=SC2086
  out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
  if [ $code = 0 ]; then echo "PASS fmt ($(echo $files | wc -w) files)"; else bad fmt "$(head -n 3 <<<"$out")"; fi
fi

# 3
if on lock; then
  python3 -I tests/gv01/lock_check.py "$ROOT" "$BASE" > "$OUT/lock.log" 2>&1; code=$?
  if [ $code = 0 ]; then echo "PASS lock ($(head -n 1 "$OUT/lock.log"))"
  else bad lock "exit $code: $(grep -v '^lock_check:' "$OUT/lock.log" | head -n 4 | tr '\n' ' ' | cut -c1-400)"; fi
fi

# 4
if on vector; then
  cargo_ test -j 2 --locked -p moirai-governance --test gv09_vector -- --nocapture > "$OUT/vector.log" 2>&1; code=$?
  missing=""; for c in "${VECTOR[@]}"; do grep -q "^GV09 vector $c PASS " "$OUT/vector.log" || missing="$missing [$c]"; done
  if [ $code = 0 ] && [ -z "$missing" ] && grep -q '^test result: ok. 1 passed; 0 failed' "$OUT/vector.log"; then echo "PASS vector (${#VECTOR[@]} checks, DT.18's v2 bytes)"
  else bad vector "exit $code; not passed:$missing; $(grep -E '^error(\[|:)|^GV09 vector .* FAIL|HARNESS' "$OUT/vector.log" | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 5
if on port; then
  cargo_ test -j 2 --locked -p moirai-interp --features network --test gv09_log_bound -- --test-threads=1 > "$OUT/port.log" 2>&1; code=$?
  notok=""; for n in "${PORT_NAMES[@]}"; do grep -qx "test $n ... ok" "$OUT/port.log" || notok="$notok $n"; done
  if [ $code = 0 ] && [ -z "$notok" ]; then echo "PASS port (${#PORT_NAMES[@]} tests)"
  else bad port "exit $code; not ok:$notok; $(grep -E '^error(\[|:)|panicked at' -A1 "$OUT/port.log" | grep -vE '^--$' | head -n 6 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 6
if on genesis; then
  { cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
    && cargo_ build -j 2 --locked -p moirai-governance --example gov_bootstrap; } > "$OUT/build.log" 2>&1 \
    || { echo "SETUP: a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
  sha256sum "$T/examples/model_node" "$T/examples/gov_bootstrap" > "$OUT/binaries.sha256"
  ns 900 python3 -I -B "$HERE/genesis.py" --out "$OUT/genesis" --node "$T/examples/model_node" --bootstrap "$T/examples/gov_bootstrap" > "$OUT/genesis.log" 2>&1; code=$?
  [ $code = 2 ] && { echo "SETUP: genesis.py: $(grep -E 'SETUP|Error' "$OUT/genesis.log" | head -n 3 | cut -c1-600)"; exit 2; }
  missing=""; for c in "${CASES[@]}"; do grep -qx "GV09 genesis $c PASS" "$OUT/genesis.log" || missing="$missing $c"; done
  if [ $code = 0 ] && [ -z "$missing" ] && grep -qx 'GV09 GENESIS OK' "$OUT/genesis.log"; then echo "PASS genesis (${#CASES[@]} cases)"
  else bad genesis "exit $code; not passed:$missing; $(grep -E '^GV09 genesis .* FAIL' "$OUT/genesis.log" | cut -c1-300 | head -n 9 | tr '\n' ' ')"; fi
fi

# 7
if on gv08; then
  GV08_SPEC=21bb517 GV08_OUT="$OUT/gv08" bash tests/gv08/gate.sh --subset > "$OUT/gv08.log" 2>&1; code=$?
  sub gv08 "$OUT/gv08.log" $code change_set oracle_unchanged one_binary signed modes fail_closed governance_lib lite
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN g0, gv07: subset (the full run's)"
  echo "GV09_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 8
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

# 9
if on gv07; then
  GV07_SPEC=44e963c GV07_OUT="$OUT/gv07" bash tests/gv07/gate.sh --subset > "$OUT/gv07.log" 2>&1; code=$?
  sub gv07 "$OUT/gv07.log" $code change_set oracle_unchanged second_genesis nodes readout editor_lite
fi

echo "GV09_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
