#!/usr/bin/env bash
# ST.27 gate (vault spec/items/ST.27.md): with MOIRAI_DATA_DIR set model_node saves what it delivered, in the
# background. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject
#    starts "ST.27 oracle" (ST27_SPEC overrides), and no #[test] or #[cfg(test)] line added or
#    removed in any other .rs file since then.
#  1 change_set since 24af066: only adapters/store/{Cargo.toml,src}, adapters/{interp,governed}/src/**.rs,
#    moirai-interp/{examples/model_node.rs,Cargo.toml}, Cargo.toml, Cargo.lock and this item's oracle files.
#  2 lock: Cargo.lock holds the packages of 24af066 and the eight registered ones, nothing else.
#  3 fmt: rustfmt --check on the changed .rs files outside tests/.
#  4 rows: adapters/interp/tests/st27_rows.rs, its 15 names ok.
#  5 store: adapters/store's tests st27_store (11) and st27_replay (2), ok. Prints the cost of a commit.
#  6 nodes: tests/st27/nodes.py on this tree's model_node, 11 checks: off, held and hour as root of a network
#    namespace (strace needs it), the others as a plain user in one. ST27_NODES (comma list) picks some and never passes.
#  7 interp: every test of adapters/interp, 111 ok (the 96 of the base and these); gv00_port_bytes again under
#    MOIRAI_GOVERNANCE=off.
#  8 ports: gv04_admission 10, gv06_signed 16, gv09_log_bound 3, gv10_caps 2, gv11_transfer 18, gv11_rules 2, gv19_gate 44, all ok.
#  9 gv14 and gv11, 10 gv08, 11 gv07, 12 g0 (full run only): as tests/st26/gate.sh reads them, their code copied
#    from there. G0's http has one re-ruling, NW.39's. G0's names part is the workspace suite
#    (log: $OUT/g0/names/workspace.log).
# The target is shared with other lanes: every cargo call touches the in-scope sources inside the lock, and a
# test binary of another lane in the target is a set-up error. Run the full gate while no other lane builds.
# --subset runs 0 to 8 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The full run
# exits 0 with GATE PASS only when 0 to 12 pass. Exit 1 when a check fails or is not run, 2 on a set-up error.
# ST27_ONLY (comma list of check names) runs those only and never passes (arms). Takes cargo.lock and nodes.lock
# itself, and the gates it runs take them too: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=24af066
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${ST27_OUT:-$LOCKS/ST.27/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
ONLY=${ST27_ONLY:-}
NODES=${ST27_NODES:-}
NAMES=(st27_own_ops_are_recorded_in_the_call_that_makes_them
  st27_ops_delivered_by_one_call_are_recorded_then_and_in_order
  st27_an_answer_in_any_order_is_recorded_in_a_causal_one
  st27_off_the_row_is_the_copy_that_was_applied
  st27_off_an_op_folded_in_the_call_that_delivers_it_is_recorded
  st27_off_a_dropped_op_is_not_recorded
  st27_governed_a_refused_op_and_an_own_op_are_not_recorded
  st27_governed_a_held_op_is_recorded_when_it_is_released
  st27_governed_a_fenced_op_is_recorded_when_a_survivor_lifts_the_fence
  st27_governed_governance_ops_are_recorded_once_when_placed
  st27_off_a_new_members_row_comes_before_the_ops_of_its_frame
  st27_an_adopted_state_is_no_row
  st27_off_schedules
  st27_lite_schedules
  st27_signed_schedules)
STORE=(st27_the_saved_rows_replay_to_the_same_state
  st27_reader
  st27_rows_come_back_in_order_under_one_numbering
  st27_one_transaction_holds_what_accumulated
  st27_a_held_writer_delays_no_record
  st27_nothing_is_saved_before_the_interval_and_dropping_saves
  st27_another_op_under_a_held_key_is_refused_and_a_repeat_is_no_row
  st27_another_nodes_directory_is_refused_by_name
  st27_a_directory_in_use_is_refused
  st27_what_is_not_a_store_is_refused_and_left_as_it_is
  st27_only_the_owner_can_read_it
  st27_a_directory_that_cannot_be_written_is_refused
  st27_cost)
touched() { find moirai-protocol moirai-governance adapters moirai-interp tools -name '*.rs' -not -path '*/target/*' -exec touch {} + 2>/dev/null; }
export -f touched
cargo_() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" bash -c 'touched; exec timeout 2400 nice -n 10 cargo "$@"' cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: ST27_ONLY=$ONLY"; fail=1; return 1; }; }
case "$ONLY$NODES" in "") ;; *) [ $SUBSET = 1 ] || { echo "SETUP: ST27_ONLY and ST27_NODES go with --subset"; exit 2; } ;; esac
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
other=$(grep -lE 'moirai-lanes/' "$CARGO_TARGET_DIR"/debug/deps/*.d 2>/dev/null | xargs -r grep -hoE '/[^ :]*moirai-lanes/[^ /]+/moirai-model-plane' | grep -vxF "$ROOT" | sort -u | head -n 3)
[ -z "$other" ] || { echo "SETUP: $CARGO_TARGET_DIR holds builds of $other: cargo clean -p those crates first"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"
SPEC=${ST27_SPEC:-$(git log -1 --format=%H --grep='^ST\.27 oracle')}
changes() { { git diff --name-only "$BASE" -- "$@"; git ls-files --others --exclude-standard -- "$@"; } | sort -u; }

# A sub-gate passes on exit 3 with SUBSET PASS, or exit 1 with every named check PASS and no
# FAIL, SETUP or NOT RUN line but the allowed FAIL names and "NOT RUN ...: subset ..." or
# "NOT RUN ...: GV.._ONLY=...".
sub() { # name log code allowed-fail-regex check...
  local name=$1 log=$2 code=$3 allow=$4 held=1 c others; shift 4
  for c in "$@"; do grep -qE "^PASS $c( |$)" "$log" || held=0; done
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | grep -vE "^FAIL ($allow)(:|$)|^NOT RUN [^:]*: (subset|GV[0-9]+_ONLY=)")
  if { [ "$code" = 3 ] && grep -qx 'SUBSET PASS' "$log"; } || { [ "$code" = 1 ] && [ $held = 1 ] && [ -z "$others" ]; }; then
    echo "PASS $name ($(grep -E '^PASS' "$log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad "$name" "exit $code; $(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
}

# A Rust test run (cargo arguments): every name ok. names check arguments name...
names() {
  local name=$1 target=$2 notok="" n code; shift 2
  # shellcheck disable=SC2086
  cargo_ test -j 2 --locked --no-fail-fast $target -- --test-threads=1 --show-output > "$OUT/$name.log" 2>&1; code=$?
  for n in "$@"; do grep -qx "test $n ... ok" "$OUT/$name.log" || notok="$notok $n"; done
  if [ $code = 0 ] && [ -z "$notok" ]; then echo "PASS $name ($# tests)"
  else bad "$name" "exit $code; not ok:$notok; $(grep -E '^error(\[|:)|panicked at' -A1 "$OUT/$name.log" | grep -vE '^--$' | head -n 8 | cut -c1-400 | tr '\n' ' ')"; fi
}

# 0
if on oracle_unchanged; then
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no ST.27 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  stray=$(changes . | grep -vE '^(adapters/store/(Cargo\.toml|src/.+\.rs)|adapters/(interp|governed)/src/.+\.rs|moirai-interp/(examples/model_node\.rs|Cargo\.toml)|Cargo\.(toml|lock)|adapters/interp/tests/(st27_rows|st27/replay)\.rs|adapters/store/tests/st27_(store|replay)\.rs|tests/st27/(gate\.sh|nodes\.py))$')
  if [ -z "$stray" ]; then echo "PASS change_set ($(changes . | grep -c .) files since $BASE)"
  else bad change_set "outside the registered paths: $(echo $stray | head -c 600)"; fi
fi

# 2
if on lock; then
  out=$(git show "$BASE:Cargo.lock" | python3 -I -c '
import pathlib, sys, tomllib
key = lambda text: {(p["name"], p["version"], p.get("source"), p.get("checksum")) for p in tomllib.loads(text)["package"]}
old, new = key(sys.stdin.read()), key(pathlib.Path("Cargo.lock").read_text())
want = {"fallible-iterator 0.3.0", "fallible-streaming-iterator 0.1.9", "hashlink 0.12.2", "libsqlite3-sys 0.39.1", "moirai-netstack-store 0.8.3", "pkg-config 0.3.34", "rusqlite 0.41.1", "vcpkg 0.2.15"}
more, less = {f"{n} {v}" for n, v, *_ in new - old}, sorted(old - new)
print("" if more == want and not less else f"gained {sorted(more)}, lost {less}")' 2>&1)
  if [ -z "$out" ]; then echo "PASS lock (8 packages more)"; else bad lock "$(tail -n 1 <<<"$out" | cut -c1-600)"; fi
fi

# 3
if on fmt; then
  files=$(changes . | grep -E '\.rs$' | grep -vE '(^|/)tests/' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
  # shellcheck disable=SC2086
  out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
  if [ $code = 0 ]; then echo "PASS fmt ($(echo $files | wc -w) files)"; else bad fmt "$(head -n 3 <<<"$out")"; fi
fi

# 4, 5
on rows && names rows "-p moirai-netstack-interp --test st27_rows" "${NAMES[@]}"
if on store; then
  names store "-p moirai-netstack-store --test st27_store --test st27_replay" "${STORE[@]}"
  grep '^ST27 COST' "$OUT/store.log"
fi

# 6
if on nodes; then
  why="" reader=""
  { cargo_ build -j 2 --locked -p moirai-interp --features moirai-interp/network --example model_node \
    && cargo_ build -j 2 --locked -p moirai-governance --example gov_bootstrap; } > "$OUT/build.log" 2>&1 \
    || why="model_node or gov_bootstrap does not build: $(grep -E '^error' "$OUT/build.log" | head -n 2 | tr '\n' ' ')"
  cargo_ test -j 2 --locked --no-run -p moirai-netstack-store --test st27_replay > "$OUT/reader.log" 2>&1 \
    && reader=$(grep -oE '\([^()]*/deps/st27_replay-[0-9a-f]+\)' "$OUT/reader.log" | tr -d '()' | tail -n 1)
  case "$reader" in ""|/*) ;; *) reader=$ROOT/$reader ;; esac
  T=$CARGO_TARGET_DIR/debug/examples
  ns() { # out, checks, command prefix in the namespace
    local out=$1 checks=$2; shift 2
    flock "$LOCKS/nodes.lock" timeout 1200 unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' "$@" python3 -I -B tests/st27/nodes.py --node "$T/model_node" \
      --out "$out" --ops tests/gv00/model-ops.json --descriptor moirai-interp/tests/fixtures/json.metamodel.json --bootstrap "$T/gov_bootstrap" --reader "$reader" --only "$checks"
  }
  some() { local c out=""; for c in "$@"; do [ -z "$NODES" ] || [[ ",$NODES," == *",$c,"* ]] && out="$out,$c"; done; echo "${out#,}"; }
  if [ -n "$why" ]; then bad nodes "$why"
  else
    sha256sum "$T/model_node" > "$OUT/binaries.sha256"
    : > "$OUT/nodes.log"; all=0
    root=$(some off held hour); plain=$(some kill interval off_pair lite_pair signed_pair refused modes failing)
    for part in root plain; do
      case $part in root) checks=$root; as=env ;; plain) checks=$plain; as="unshare --user --map-user=$(id -u) --map-group=$(id -g)" ;; esac
      [ -n "$checks" ] || continue
      # shellcheck disable=SC2086
      ns "$OUT/nodes-$part" "$checks" $as >> "$OUT/nodes.log" 2>&1; code=$?
      [ $code -le 1 ] && [ "$(tail -n 1 "$OUT/nodes.log" | cut -d' ' -f1,2)" = "ST27 NODES" ] || { [ $code = 124 ] && { echo "ST27 nodes $part FAIL: not over in 1200 s" >> "$OUT/nodes.log"; code=1; }; } \
        || { echo "SETUP: nodes: exit $code; $(grep SETUP "$OUT/nodes.log" | head -n 3 | cut -c1-600 | tr '\n' ' ')"; exit 2; }
      [ $code = 0 ] || all=1
    done
    grep -E '^ST27 nodes [a-z_]+ (PASS|FAIL)' "$OUT/nodes.log" | cut -c1-300 | sed 's/^/  /'
    n=$(grep -cE '^ST27 nodes [a-z_]+ PASS$' "$OUT/nodes.log")
    echo "  REPORT model_node $(stat -c %s "$T/model_node") bytes"
    if [ $all = 0 ] && [ "$n" = 11 ]; then echo "PASS nodes (11 checks, model_node $(cut -c1-12 < "$OUT/binaries.sha256"))"
    else bad nodes "$n of 11 pass"; fi
  fi
fi

# 7
if on interp; then
  (unset MOIRAI_GOVERNANCE; cargo_ test -j 2 --locked --no-fail-fast -p moirai-netstack-interp) > "$OUT/interp.log" 2>&1; code=$?
  MOIRAI_GOVERNANCE=off cargo_ test -j 2 --locked -p moirai-netstack-interp --test gv00_port_bytes > "$OUT/port-bytes-off.log" 2>&1; off=$?
  n=$(grep -cE '^test .* \.\.\. ok$' "$OUT/interp.log")
  if [ $code = 0 ] && [ $off = 0 ] && [ "$n" = 111 ] && grep -q 'test result: ok. 1 passed' "$OUT/port-bytes-off.log"; then echo "PASS interp ($n tests, port bytes under off too)"
  else bad interp "exits $code $off; $n ok; $(grep -hE '^error|FAILED|panicked' "$OUT/interp.log" "$OUT/port-bytes-off.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 8
if on ports; then
  cargo_ test -j 2 --locked --no-fail-fast -p moirai-interp --features network --test gv04_admission --test gv06_signed --test gv09_log_bound --test gv10_caps --test gv11_transfer --test gv11_rules --test gv19_gate -- --test-threads=1 > "$OUT/ports.log" 2>&1; code=$?
  got=$(grep -E '^test result: ' "$OUT/ports.log" | grep -oE 'ok\. [0-9]+ passed; 0 failed; 0 ignored' | cut -d' ' -f2 | sort -n | tr '\n' ' ')
  if [ $code = 0 ] && [ "$got" = "2 2 3 10 16 18 44 " ]; then echo "PASS ports (gv04 10, gv06 16, gv09 3, gv10 2, gv11 18 and 2, gv19 44)"
  else bad ports "exit $code; passed $got; $(grep -E '^error|FAILED|panicked' "$OUT/ports.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN gv14, gv11, gv08, gv07, g0: subset (the full run's)"
  echo "ST27_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 9
if on gv14; then
  touched
  GV15_ONLY=gv14 GV15_OUT="$OUT/gv15" bash tests/gv15/gate.sh --subset > "$OUT/gv14.log" 2>&1; code=$?
  sub gv14 "$OUT/gv14.log" $code none gv14_mint gv14_door
fi
if on gv11; then
  touched
  GV11_ONLY=nodes GV11_OUT="$OUT/gv11" bash tests/gv11/gate.sh --subset > "$OUT/gv11.log" 2>&1; code=$?
  sub gv11 "$OUT/gv11.log" $code none nodes
fi

# 10
lite() { # why GV.08's lite, failed on GV.04's pinned oracle alone, does not count as passed
  local d=$OUT/gv08/gv04 l=$OUT/gv08/gv04.log c x
  for c in admission nodes; do grep -q "^PASS $c " "$l" || echo "no PASS $c"; done
  grep -E '^(FAIL|SETUP|NOT RUN)' "$l" | grep -vE '^FAIL (oracle_unchanged|change_set|gv02_nodes): |^NOT RUN g0: subset'
  if grep -q '^FAIL gv02_nodes: ' "$l"; then
    [ "$(grep -cE '^GV02 .* PASS$' "$d/gv02.log")" = 10 ] && [ "$(grep -cE '^GV02 [a-z]+ [a-z_]+ FAIL' "$d/gv02.log")" = 1 ] \
      && grep -q '^GV02 config signed_without_gov_crypto FAIL: ' "$d/gv02.log" || echo "gv02_nodes fails otherwise than retired"
  else grep -q '^PASS gv02_nodes ' "$l" || echo "no PASS gv02_nodes"; fi
  for x in examples/model_node examples/gov_bootstrap; do
    [ -n "$(grep "/$x\$" "$d/binaries.sha256")" ] && [ "$(grep "/$x\$" "$d/binaries.sha256" | cut -c1-64)" = "$(grep "/$x\$" "$OUT/gv08/binaries.sha256" | cut -c1-64)" ] || echo "another $x"
  done
  [ "$(git diff --name-only 188e5b8 -- tests/gv04 moirai-interp/tests/gv04_admission.rs)" = moirai-interp/tests/gv04_admission.rs ] || echo "GV.04's oracle moved beyond the re-ruled file"
}
if on gv08; then
  touched
  GV08_SPEC=$SPEC GV08_OUT="$OUT/gv08" bash tests/gv08/gate.sh --subset > "$OUT/gv08.log" 2>&1; code=$?
  why=$(lite)
  if [ -n "$why" ]; then bad gv08 "lite: $(head -c 400 <<<"$why" | tr '\n' ';')"
  else sub gv08 "$OUT/gv08.log" $code 'change_set|lite' oracle_unchanged one_binary signed modes fail_closed governance_lib; fi
fi

# 11
if on gv07; then
  touched
  GV07_SPEC=44e963c GV07_OUT="$OUT/gv07" bash tests/gv07/gate.sh --subset > "$OUT/gv07.log" 2>&1; code=$?
  sub gv07 "$OUT/gv07.log" $code change_set oracle_unchanged second_genesis nodes readout editor_lite
fi

# 12
if on g0; then
  touched
  GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
  held=1; for c in oracle_unchanged port_bytes names cluster editor; do grep -qE "^PASS $c( |$)" "$OUT/g0.log" || held=0; done
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/g0.log" | grep -vE '^FAIL http:|^NOT RUN cost:')
  python3 -I -B tests/nw39/g0_reread.py "$OUT/g0" > "$OUT/g0_reread.log" 2>&1; rc=$?
  sed 's/^/  /' "$OUT/g0_reread.log"
  node() { grep -E '/examples/model_node$| model_node$' "$1" 2>/dev/null | cut -c1-64; }
  a=$(node "$OUT/g0/binaries.sha256" | tail -n 1); b=$(node "$OUT/gv07/binaries.sha256" | tr '\n' ' ')
  if [ -z "$a" ] || [[ "$b" != *"$a"* ]]; then bad g0 "its model_node is not the one gv07 ran: another lane built meanwhile"
  elif [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  elif [ $code = 1 ] && [ $held = 1 ] && [ -z "$others" ] && [ $rc = 0 ]; then
    echo "PASS g0 (re-ruled by NW.39: http differs only by join refusals; $(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad g0 "exit $code; reread exit $rc; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
fi

echo "ST27_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
