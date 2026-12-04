#!/usr/bin/env bash
# ST.26 gate (vault spec/items/ST.26.md): an interpreted-model replica that lost its data
# but kept its name notices, logs and shows it. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject
#    starts "ST.26 oracle" (ST26_SPEC overrides), and no #[test] or #[cfg(test)] line added or
#    removed in any other .rs file since then.
#  1 change_set since d6d7520: only adapters/interp/src/**.rs, adapters/governed/src/**.rs,
#    moirai-interp/examples/model_node.rs and this item's oracle files.
#  2 fmt: rustfmt --check on the changed .rs files outside tests/.
#  3 history: adapters/interp/tests/st26_own_history.rs, its 22 names ok.
#  4 nodes: tests/st26/nodes.py on this tree's model_node.
#  5 interp: every test of adapters/interp, 96 ok (the 74 of the base, GV.20's and ST.25's among them, and these);
#    gv00_port_bytes again under MOIRAI_GOVERNANCE=off.
#  6 ports: gv04_admission 10, gv06_signed 16, gv09_log_bound 3, gv10_caps 2, gv11_transfer 18, gv11_rules 2, gv19_gate 44, all ok.
#  7 gv14 and gv11, 8 gv08, 9 gv07, 10 g0 (full run only): as tests/gv19/gate.sh's checks 7 to 10 read them,
#    their code copied from there. G0's http has one re-ruling, NW.39's: a data_lost key in any of its
#    answers is a difference and fails. G0's names part is the workspace suite (log: $OUT/g0/names/workspace.log).
# The target is shared with other lanes: every cargo call touches the in-scope sources inside the lock, and a
# test binary of another lane in the target is a set-up error. Run the full gate while no other lane builds.
# --subset runs 0 to 6 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The full run
# exits 0 with GATE PASS only when 0 to 10 pass. Exit 1 when a check fails or is not run, 2 on a set-up error.
# ST26_ONLY (comma list of check names) runs those only and never passes (arms). Takes cargo.lock and nodes.lock
# itself, and the gates it runs take them too: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=d6d7520
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${ST26_OUT:-$LOCKS/ST.26/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
ONLY=${ST26_ONLY:-}
NAMES=(st26_off_a_delta_answer_is_noticed
  st26_off_an_event_is_noticed
  st26_off_a_delta_request_is_noticed
  st26_off_an_own_op_not_held_is_noticed
  st26_off_an_own_op_under_a_number_used_again_is_noticed
  st26_off_a_saved_state_that_is_too_old_is_noticed
  st26_off_only_the_log_concerned_warns
  st26_off_resent_frames_warn_once
  st26_off_the_warning_grows_with_the_count
  st26_off_own_ops_on_their_way_are_no_warning
  st26_off_a_relayed_own_op_is_no_warning
  st26_off_a_new_name_that_adopts_a_state_is_no_warning
  st26_off_a_state_with_the_own_older_ops_is_no_warning
  st26_off_schedules_without_a_loss_never_warn
  st26_governed_a_members_event_is_noticed_and_shown
  st26_governed_the_peer_is_the_author_of_the_version
  st26_governed_an_unsigned_version_counts_under_lite_only
  st26_signed_unproven_claims_are_no_warning
  st26_governed_an_own_op_not_held_is_noticed
  st26_governed_a_held_event_is_noticed_when_it_is_admitted
  st26_governed_resent_frames_warn_once
  st26_governed_normal_replicas_never_warn)
touched() { find moirai-protocol moirai-governance adapters moirai-interp tools -name '*.rs' -not -path '*/target/*' -exec touch {} + 2>/dev/null; }
export -f touched
cargo_() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" bash -c 'touched; exec nice -n 10 cargo "$@"' cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: ST26_ONLY=$ONLY"; fail=1; return 1; }; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
other=$(grep -lE 'moirai-lanes/' "$CARGO_TARGET_DIR"/debug/deps/*.d 2>/dev/null | xargs -r grep -hoE '/[^ :]*moirai-lanes/[^ /]+/moirai-model-plane' | grep -vxF "$ROOT" | sort -u | head -n 3)
[ -z "$other" ] || { echo "SETUP: $CARGO_TARGET_DIR holds builds of $other: cargo clean -p those crates first"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"
SPEC=${ST26_SPEC:-$(git log -1 --format=%H --grep='^ST\.26 oracle')}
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

# A Rust test target (cargo arguments): every name ok. name target names...
names() {
  local name=$1 target=$2 notok="" n code; shift 2
  # shellcheck disable=SC2086
  cargo_ test -j 2 --locked $target -- --test-threads=1 > "$OUT/$name.log" 2>&1; code=$?
  for n in "$@"; do grep -qx "test $n ... ok" "$OUT/$name.log" || notok="$notok $n"; done
  if [ $code = 0 ] && [ -z "$notok" ]; then echo "PASS $name ($# tests)"
  else bad "$name" "exit $code; not ok:$notok; $(grep -E '^error(\[|:)|panicked at' -A1 "$OUT/$name.log" | grep -vE '^--$' | head -n 8 | cut -c1-400 | tr '\n' ' ')"; fi
}

# 0
if on oracle_unchanged; then
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no ST.26 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  stray=$(changes . | grep -vE '^(adapters/(interp|governed)/src/.+\.rs|moirai-interp/examples/model_node\.rs|adapters/interp/tests/st26_own_history\.rs|tests/st26/(gate\.sh|nodes\.py))$')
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
on history && names history "-p moirai-netstack-interp --test st26_own_history" "${NAMES[@]}"

# 4
if on nodes; then
  cargo_ build -j 2 --locked -p moirai-interp --features moirai-interp/network --example model_node > "$OUT/build.log" 2>&1; code=$?
  node=$CARGO_TARGET_DIR/debug/examples/model_node
  if [ $code != 0 ]; then bad nodes "model_node does not build: $(grep -E '^error' "$OUT/build.log" | head -n 2 | tr '\n' ' ')"
  else
    sha256sum "$node" > "$OUT/binaries.sha256"
    flock "$LOCKS/nodes.lock" timeout 300 unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' python3 -I -B tests/st26/nodes.py --node "$node" --out "$OUT/nodes" \
      --ops tests/gv00/model-ops.json --descriptor moirai-interp/tests/fixtures/json.metamodel.json > "$OUT/nodes.log" 2>&1; code=$?
    [ $code = 1 ] && grep -q '^ST26 nodes FAIL' "$OUT/nodes.log" || [ $code = 0 ] || { echo "SETUP: nodes: $(tail -n 3 "$OUT/nodes.log" | cut -c1-400 | tr '\n' ' ')"; exit 2; }
    if [ $code = 0 ] && grep -qx 'ST26 nodes PASS' "$OUT/nodes.log"; then echo "PASS nodes (model_node $(cut -c1-12 < "$OUT/binaries.sha256"))"
    else bad nodes "$(tail -n 1 "$OUT/nodes.log" | cut -c1-400)"; fi
  fi
fi

# 5
if on interp; then
  (unset MOIRAI_GOVERNANCE; cargo_ test -j 2 --locked --no-fail-fast -p moirai-netstack-interp) > "$OUT/interp.log" 2>&1; code=$?
  MOIRAI_GOVERNANCE=off cargo_ test -j 2 --locked -p moirai-netstack-interp --test gv00_port_bytes > "$OUT/port-bytes-off.log" 2>&1; off=$?
  n=$(grep -cE '^test .* \.\.\. ok$' "$OUT/interp.log")
  if [ $code = 0 ] && [ $off = 0 ] && [ "$n" = 96 ] && grep -q 'test result: ok. 1 passed' "$OUT/port-bytes-off.log"; then echo "PASS interp ($n tests, port bytes under off too)"
  else bad interp "exits $code $off; $n ok; $(grep -hE '^error|FAILED|panicked' "$OUT/interp.log" "$OUT/port-bytes-off.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 6
if on ports; then
  cargo_ test -j 2 --locked --no-fail-fast -p moirai-interp --features network --test gv04_admission --test gv06_signed --test gv09_log_bound --test gv10_caps --test gv11_transfer --test gv11_rules --test gv19_gate -- --test-threads=1 > "$OUT/ports.log" 2>&1; code=$?
  got=$(grep -E '^test result: ' "$OUT/ports.log" | grep -oE 'ok\. [0-9]+ passed; 0 failed; 0 ignored' | cut -d' ' -f2 | sort -n | tr '\n' ' ')
  if [ $code = 0 ] && [ "$got" = "2 2 3 10 16 18 44 " ]; then echo "PASS ports (gv04 10, gv06 16, gv09 3, gv10 2, gv11 18 and 2, gv19 44)"
  else bad ports "exit $code; passed $got; $(grep -E '^error|FAILED|panicked' "$OUT/ports.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN gv14, gv11, gv08, gv07, g0: subset (the full run's)"
  echo "ST26_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 7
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

# 8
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

# 9
if on gv07; then
  touched
  GV07_SPEC=44e963c GV07_OUT="$OUT/gv07" bash tests/gv07/gate.sh --subset > "$OUT/gv07.log" 2>&1; code=$?
  sub gv07 "$OUT/gv07.log" $code change_set oracle_unchanged second_genesis nodes readout editor_lite
fi

# 10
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

echo "ST26_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
