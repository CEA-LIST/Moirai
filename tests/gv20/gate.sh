#!/usr/bin/env bash
# GV.20 gate (vault spec/items/GV.20.md): the interpreted adapter's stable frontier never moves back
# behind a silent new member, and a replica drops its own event. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject
#    starts "GV.20 oracle" (GV20_SPEC overrides), and no #[test] or #[cfg(test)] line added or
#    removed in any other .rs file since then.
#  1 change_set since fc7a3a2: only adapters/interp/src/**.rs and this item's oracle files.
#  2 fmt: rustfmt --check on the changed .rs files outside tests/.
#  3 frontier: adapters/interp's gv20_frontier, its 8 tests ok by name.
#  4 own_events: adapters/interp's gv20_own_events, its 7 tests ok by name.
#  5 interp: adapters/interp's other tests, 38 passed; gv00_port_bytes again under MOIRAI_GOVERNANCE=off.
#  6 ports: gv04_admission 10, gv06_signed 16, gv09_log_bound 3, gv10_caps 2, gv11_transfer 18, gv11_rules 2, all ok.
#  7 gv08, 8 gv07, 9 g0 (full run only): read as tests/gv16/gate.sh's checks 14 to 16 read them: gv08 and gv07 may
#    fail change_set alone (their allowlists predate this item), and g0's http by NW.39's re-ruling alone. g0's names
#    part is the workspace suite (its log: $OUT/g0/names/workspace.log).
# The target is shared with other lanes: every cargo call touches the in-scope sources inside the lock, and a
# test binary of another lane in the target is a set-up error. Run the full gate while no other lane builds.
# --subset runs 0 to 6 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The full run
# exits 0 with GATE PASS only when 0 to 9 pass. Exit 1 when a check fails or is not run, 2 on a set-up error.
# GV20_ONLY (comma list of check names) runs those only and never passes (arms). Takes cargo.lock and nodes.lock
# itself, and the gates it runs take them too: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=fc7a3a2
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV20_OUT:-$LOCKS/GV.20/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
ONLY=${GV20_ONLY:-}
FRONTIER=(gv20_frontier_holds_behind_a_silent_member_named_by_a_frame
  gv20_frontier_holds_at_the_old_minimum_and_moves_on_once_the_member_writes
  gv20_frontier_holds_when_a_sibling_log_brought_the_member_in gv20_frontier_holds_after_an_adopted_transfer
  gv20_a_lone_writer_still_serves_every_op_to_a_newcomer gv20_governed_frontier_holds_behind_an_admitted_silent_member
  gv20_governed_frontier_holds_after_an_adopted_transfer
  gv20_off_schedules_never_move_back_and_otherwise_equal_the_plain_replica)
OWN=(gv20_off_own_event_alone_is_dropped gv20_off_own_event_in_a_batch_is_dropped_and_the_others_handled
  gv20_off_own_answer_and_own_batch_are_dropped gv20_off_a_restarted_replica_drops_its_old_op
  gv20_governed_own_event_is_dropped_and_the_others_handled gv20_governed_own_event_is_never_held
  gv20_signed_forged_event_claiming_the_local_origin_is_refused_visibly)
touched() { find moirai-protocol moirai-governance adapters moirai-interp tools -name '*.rs' -not -path '*/target/*' -exec touch {} + 2>/dev/null; }
export -f touched
cargo_() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" bash -c 'touched; exec nice -n 10 cargo "$@"' cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: GV20_ONLY=$ONLY"; fail=1; return 1; }; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
other=$(grep -lE 'moirai-lanes/' "$CARGO_TARGET_DIR"/debug/deps/*.d 2>/dev/null | xargs -r grep -hoE '/[^ :]*moirai-lanes/[^ /]+/moirai-model-plane' | grep -vxF "$ROOT" | sort -u | head -n 3)
[ -z "$other" ] || [ "$ROOT" != "${ROOT%/moirai-lanes/*}/moirai-lanes/gv20/moirai-model-plane" ] || { echo "SETUP: $CARGO_TARGET_DIR holds builds of $other: cargo clean -p those crates first"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"
changes() { { git diff --name-only "$BASE" -- "$@"; git ls-files --others --exclude-standard -- "$@"; } | sort -u; }
named() { # check log code tests...
  local name=$1 log=$2 code=$3 t missing=""; shift 3
  for t in "$@"; do grep -qx "test $t ... ok" "$log" || missing="$missing $t"; done
  if [ "$code" = 0 ] && [ -z "$missing" ]; then echo "PASS $name ($# tests)"
  else bad "$name" "exit $code; not ok:$missing $(grep -E '^error' "$log" | head -n 2 | cut -c1-200 | tr '\n' ' ')"; fi
}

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

# 0
if on oracle_unchanged; then
  SPEC=${GV20_SPEC:-$(git log -1 --format=%H --grep='^GV\.20 oracle')}
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no GV.20 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  stray=$(changes . | grep -vE '^(adapters/interp/src/.+\.rs|adapters/interp/tests/gv20(_frontier|_own_events)\.rs|adapters/interp/tests/gv20/common\.rs|tests/gv20/gate\.sh)$')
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
if on frontier; then
  cargo_ test -j 2 --locked -p moirai-netstack-interp --test gv20_frontier > "$OUT/frontier.log" 2>&1; code=$?
  named frontier "$OUT/frontier.log" $code "${FRONTIER[@]}"
fi

# 4
if on own_events; then
  cargo_ test -j 2 --locked -p moirai-netstack-interp --test gv20_own_events > "$OUT/own_events.log" 2>&1; code=$?
  named own_events "$OUT/own_events.log" $code "${OWN[@]}"
fi

# 5
if on interp; then
  (unset MOIRAI_GOVERNANCE; cargo_ test -j 2 --locked --no-fail-fast -p moirai-netstack-interp --lib --test gv00_port_bytes --test nw31p_contract --test nw31p_deep \
    --test nw31p_frames --test nw31p_intake --test nw31p_refusals --test nw31x_shared_members --test undelivered) > "$OUT/interp.log" 2>&1; code=$?
  MOIRAI_GOVERNANCE=off cargo_ test -j 2 --locked -p moirai-netstack-interp --test gv00_port_bytes > "$OUT/port-bytes-off.log" 2>&1; off=$?
  n=$(grep -cE '^test .* \.\.\. ok$' "$OUT/interp.log")
  if [ $code = 0 ] && [ $off = 0 ] && [ "$n" = 38 ] && grep -q 'test result: ok. 1 passed' "$OUT/port-bytes-off.log"; then echo "PASS interp ($n tests, port bytes under off too)"
  else bad interp "exits $code $off; $n ok; $(grep -hE '^error|FAILED|panicked' "$OUT/interp.log" "$OUT/port-bytes-off.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 6
if on ports; then
  cargo_ test -j 2 --locked -p moirai-interp --features network --test gv04_admission --test gv06_signed --test gv09_log_bound --test gv10_caps \
    --test gv11_transfer --test gv11_rules -- --test-threads=1 > "$OUT/ports.log" 2>&1; code=$?
  got=$(grep -hE '^test result: ' "$OUT/ports.log" | grep -oE 'ok\. [0-9]+ passed; 0 failed; 0 ignored' | cut -d' ' -f2 | sort -n | tr '\n' ' ')
  if [ $code = 0 ] && [ "$got" = "2 2 3 10 16 18 " ]; then echo "PASS ports (gv04 10, gv06 16, gv09 3, gv10 2, gv11 18 and 2)"
  else bad ports "exit $code; passed $got; $(grep -hE '^error|FAILED|panicked' "$OUT/ports.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN gv08, gv07, g0: subset (the full run's)"
  echo "GV20_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 7
if on gv08; then
  touched
  GV08_SPEC=21bb517 GV08_OUT="$OUT/gv08" bash tests/gv08/gate.sh --subset > "$OUT/gv08.log" 2>&1; code=$?
  sub gv08 "$OUT/gv08.log" $code change_set oracle_unchanged one_binary signed modes fail_closed governance_lib lite
fi

# 8
if on gv07; then
  touched
  GV07_SPEC=44e963c GV07_OUT="$OUT/gv07" bash tests/gv07/gate.sh --subset > "$OUT/gv07.log" 2>&1; code=$?
  sub gv07 "$OUT/gv07.log" $code change_set oracle_unchanged second_genesis nodes readout editor_lite
fi

# 9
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

echo "GV20_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
