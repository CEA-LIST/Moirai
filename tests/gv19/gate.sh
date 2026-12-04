#!/usr/bin/env bash
# GV.19 gate (vault spec/items/GV.19.md, last round): the admission gate's second judgement, when a
# withdrawn member leaves a log's stable minimum, and when an op counts as written after a withdrawal.
# Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject
#    starts "GV.19 oracle" (GV19_SPEC overrides), and no #[test] or #[cfg(test)] line added or
#    removed in any other .rs file since then.
#  1 change_set since 9fa82fa: only adapters/interp/src/**.rs, moirai-governance/src/plane.rs and this
#    item's oracle files.
#  2 reruled: since 9fa82fa, gv04_admission.rs and gv06_signed.rs differ only by the hunk GV.19 registers.
#  3 fmt: rustfmt --check on the changed .rs files outside tests/.
#  4 gate: moirai-interp/tests/gv19_gate.rs (network feature), its 44 names ok.
#  5 ports: gv04_admission 10, gv06_signed 16, gv09_log_bound 3, gv10_caps 2, gv11_transfer 18, gv11_rules 2, all ok.
#  6 interp: every test of adapters/interp, 53 ok (GV.20's 8 and 7 among them).
#  6b governance: cargo test -p moirai-governance, every test ok, 114 at least.
#  7 gv14 and gv11 (full run only): GV15_ONLY=gv14 bash tests/gv15/gate.sh --subset passes gv14_mint and gv14_door
#    (the door's refold case revokes a member), GV11_ONLY=nodes bash tests/gv11/gate.sh --subset passes nodes.
#  8 gv08 (full run only): GV08_SPEC=<this oracle's commit> bash tests/gv08/gate.sh --subset. Its change_set may fail
#    (its list predates this item) and so may lite, whose GV.04 gate pins gv04_admission.rs at 188e5b8; lite is then
#    read here from that gate's own log: admission and nodes PASS, only oracle_unchanged, change_set and GV.02's
#    retired signed_without_gov_crypto fail, the same binaries, and of GV.04's oracle only gv04_admission.rs moved.
#  9 gv07 (full run only): GV07_SPEC=44e963c bash tests/gv07/gate.sh --subset, its change_set alone may fail.
# 10 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh: GATE PASS, or its only FAIL is http by NW.39's
#    re-ruling (tests/nw39/g0_reread.py exits 0); its model_node is the one gv07 ran. Its names part is the
#    workspace suite (log: $OUT/g0/names/workspace.log).
# The target is shared with other lanes: every cargo call touches the in-scope sources inside the lock, and a
# test binary of another lane in the target is a set-up error. Run the full gate while no other lane builds.
# --subset runs 0 to 6b and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The full run
# exits 0 with GATE PASS only when 0 to 10 pass. Exit 1 when a check fails or is not run, 2 on a set-up error.
# GV19_ONLY (comma list of check names) runs those only and never passes (arms). Takes cargo.lock and nodes.lock
# itself, and the gates it runs take them too: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=9fa82fa
RERULED=4200326905a755972229e20682d86303e269c5d49993e7f6c5451c8359c9f768
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV19_OUT:-$LOCKS/GV.19/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
ONLY=${GV19_ONLY:-}
NAMES=(gv19_lite_every_order_of_two_ops_a_tie_and_the_revoke_follows_the_rule
  gv19_signed_every_order_of_two_ops_a_tie_and_the_revoke_follows_the_rule
  gv19_lite_every_order_with_another_members_predecessor_follows_the_rule
  gv19_signed_every_order_with_another_members_predecessor_follows_the_rule
  gv19_lite_every_order_through_a_held_and_released_op_follows_the_rule
  gv19_signed_every_order_through_a_held_and_released_op_follows_the_rule
  gv19_every_order_without_a_tie_delivers_only_what_was_ready_before_the_revoke
  gv19_the_catch_up_fences_a_waiting_op_and_a_survivors_tie_lifts_it
  gv19_a_waiting_op_is_judged_again_after_a_state_transfer
  gv19_signed_a_forged_or_refuted_tie_lifts_no_fence
  gv19_a_tie_is_evidence_by_its_authorship
  gv19_a_revoked_members_tie_lifts_no_fence
  gv19_lite_a_strangers_tie_lifts_no_fence
  gv19_lite_one_revocation_fences_two_model_logs
  gv19_signed_one_revocation_fences_two_model_logs
  gv19_one_revocation_fences_the_held_ops_of_two_model_logs
  gv19_mask_ops_held_until_one_governance_body_are_delivered
  gv19_mask_an_op_and_its_tie_after_the_revoke_are_delivered
  gv19_mask_every_order_of_an_op_its_tie_and_the_revoke_delivers_both
  gv19_mask_a_lost_predecessor_does_not_keep_the_member_counted
  gv19_mask_a_survival_of_an_undelivered_op_ends_with_its_witness
  gv19_mask_the_survival_is_recorded_at_delivery
  gv19_mask_drops_the_members_ops_with_one_decision_and_nothing_else
  gv19_mask_crossing_revokes_mask_every_withdrawn_member_in_one_step
  gv19_mask_a_revoke_by_two_votes_is_shown_by_both
  gv19_mask_is_kept_when_another_member_is_revoked
  gv19_mask_a_member_readmitted_before_the_mask_goes_on
  gv19_mask_a_member_readmitted_after_the_mask_is_counted_and_its_stale_op_is_shown
  gv19_mask_waits_for_an_offline_survivor_whose_tie_delivers
  gv19_mask_waits_for_a_writer_that_never_writes_until_it_is_revoked
  gv19_mask_a_joiner_counts_the_member_until_the_carried_cuts_show_the_revoke
  gv19_mask_a_joiner_masks_at_once_when_the_carried_cuts_show_the_revoke
  gv19_mask_is_taken_per_log
  gv19_mask_a_governance_op_is_applied_only_after_its_parents
  gv19_mask_every_order_of_two_ops_a_tie_and_the_revoke_follows_the_rule
  gv19_mask_every_order_with_another_members_predecessor_follows_the_rule
  gv19_mask_every_order_through_a_held_and_released_op_follows_the_rule
  gv19_votes_every_order_of_two_votes_an_op_and_its_tie_delivers_both
  gv19_votes_every_order_of_two_votes_and_an_untied_op_is_never_a_refusal
  gv19_votes_an_op_between_two_votes_is_held_and_released_by_a_tie
  gv19_votes_every_order_with_an_unauthorized_revoke_delivers_the_tied_op
  gv19_votes_an_op_written_after_every_vote_is_refused_with_its_cause
  gv19_votes_an_unauthorized_revoke_does_not_delay_the_mask
  gv19_votes_every_order_of_a_late_vote_and_a_readmission_delivers_the_tied_op)
GOVERNANCE=114
touched() { find moirai-protocol moirai-governance adapters moirai-interp tools -name '*.rs' -not -path '*/target/*' -exec touch {} + 2>/dev/null; }
export -f touched
cargo_() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" bash -c 'touched; exec nice -n 10 cargo "$@"' cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: GV19_ONLY=$ONLY"; fail=1; return 1; }; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
other=$(grep -lE 'moirai-lanes/' "$CARGO_TARGET_DIR"/debug/deps/*.d 2>/dev/null | xargs -r grep -hoE '/[^ :]*moirai-lanes/[^ /]+/moirai-model-plane' | grep -vxF "$ROOT" | sort -u | head -n 3)
[ -z "$other" ] || { echo "SETUP: $CARGO_TARGET_DIR holds builds of $other: cargo clean -p those crates first"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"
SPEC=${GV19_SPEC:-$(git log -1 --format=%H --grep='^GV\.19 oracle')}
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
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no GV.19 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  stray=$(changes . | grep -vE '^(adapters/interp/src/.+\.rs|moirai-governance/src/plane\.rs|moirai-interp/tests/(gv19_gate|gv04_admission|gv06_signed)\.rs|tests/gv19/gate\.sh)$')
  if [ -z "$stray" ]; then echo "PASS change_set ($(changes . | grep -c .) files since $BASE)"
  else bad change_set "outside the registered paths: $(echo $stray | head -c 600)"; fi
fi

# 2
if on reruled; then
  got=$(git diff --no-color --no-ext-diff -U0 "$BASE" -- moirai-interp/tests/gv04_admission.rs moirai-interp/tests/gv06_signed.rs | grep -E '^[+-]' | sha256sum | cut -c1-64)
  if [ "$got" = "$RERULED" ]; then echo "PASS reruled ($got)"; else bad reruled "$got"; fi
fi

# 3
if on fmt; then
  files=$(changes . | grep -E '\.rs$' | grep -vE '(^|/)tests/' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
  # shellcheck disable=SC2086
  out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
  if [ $code = 0 ]; then echo "PASS fmt ($(echo $files | wc -w) files)"; else bad fmt "$(head -n 3 <<<"$out")"; fi
fi

# 4
on gate && names gate "-p moirai-interp --features network --test gv19_gate" "${NAMES[@]}"

# 5
if on ports; then
  cargo_ test -j 2 --locked --no-fail-fast -p moirai-interp --features network --test gv04_admission --test gv06_signed --test gv09_log_bound --test gv10_caps --test gv11_transfer --test gv11_rules -- --test-threads=1 > "$OUT/ports.log" 2>&1; code=$?
  got=$(grep -E '^test result: ' "$OUT/ports.log" | grep -oE 'ok\. [0-9]+ passed; 0 failed; 0 ignored' | cut -d' ' -f2 | sort -n | tr '\n' ' ')
  if [ $code = 0 ] && [ "$got" = "2 2 3 10 16 18 " ]; then echo "PASS ports (gv04 10, gv06 16, gv09 3, gv10 2, gv11 18 and 2)"
  else bad ports "exit $code; passed $got; $(grep -E '^error|FAILED|panicked' "$OUT/ports.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 6
if on interp; then
  (unset MOIRAI_GOVERNANCE; cargo_ test -j 2 --locked --no-fail-fast -p moirai-netstack-interp) > "$OUT/interp.log" 2>&1; code=$?
  n=$(grep -cE '^test .* \.\.\. ok$' "$OUT/interp.log")
  if [ $code = 0 ] && [ "$n" = 53 ]; then echo "PASS interp ($n tests)"
  else bad interp "exit $code; $n ok; $(grep -E '^error|FAILED|panicked' "$OUT/interp.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 6b
if on governance; then
  cargo_ test -j 2 --locked --no-fail-fast -p moirai-governance > "$OUT/governance.log" 2>&1; code=$?
  n=$(grep -cE '^test .* \.\.\. ok$' "$OUT/governance.log")
  if [ $code = 0 ] && [ "$n" -ge "$GOVERNANCE" ]; then echo "PASS governance ($n tests)"
  else bad governance "exit $code; $n ok; $(grep -E '^error|FAILED|panicked' "$OUT/governance.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN gv14, gv11, gv08, gv07, g0: subset (the full run's)"
  echo "GV19_GATE subset fail=$fail"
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

echo "GV19_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
