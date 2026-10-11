#!/usr/bin/env bash
# DT.12a oracle: the feasibility slice of the governance gate port, with R1m-f-p, on
# akira/detune-component. Spec: cea-cdrt-knowledge/spec/items/DT.12a.md.
# Exit 0 only if every registered slice test passes and the AlwaysAdmit regression holds.
#
#   tests/dt12a/oracle.sh          the slice (cases i to vii), then the regression (DT.11's checks)
#   tests/dt12a/oracle.sh slice    the slice only (the MUT arms use this on a scratch copy)
#
# DT12A_ROOT    tree under test (default: the workspace holding this script)
# DT12A_LOGDIR  where each cargo command's full output goes (default: $TMPDIR/dt12a-oracle)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT12A_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT12A_LOGDIR:-${TMPDIR:-/tmp}/dt12a-oracle}"
MODE="${1:-all}"
mkdir -p "$LOGDIR"

CARGO=(nice -n 10 cargo)
fails=0
pass() { printf 'PASS %s\n' "$1"; }
fail() { printf 'FAIL %s: %s\n' "$1" "$2"; fails=$((fails + 1)); }

# The registered slice tests, by case. Every one must run and pass.
TESTS=(
  "i    dt12a_i_signed_receive_through_translation"
  "i    dt12a_i_tampered_signature_is_not_delivered"
  "i    dt12a_i_altered_operation_is_not_delivered"
  "ii   dt12a_ii_unknown_gref_held_then_drained"
  "iii  dt12a_iii_readdressed_operation_is_not_delivered"
  "iv   dt12a_iv_join_by_transfer_beside_a_sibling_log"
  "v    dt12a_v_approve_alice_first"
  "v    dt12a_v_approve_bob_first"
  "v    dt12a_v_member_revoke_changes_nothing"
  "vi   dt12a_vi_later_log_counts_every_named_principal"
  "vii  dt12a_vii_bs1_unsigned_operation_claiming_an_inherited_identity"
)

# ---------------------------------------------------------------- the slice
check_slice() {
  local log="$LOGDIR/slice.log" entry case name status harness
  (cd "$ROOT" && "${CARGO[@]}" test -j 2 --locked -p moirai-governance --test dt12a_slice \
      --no-fail-fast -- --test-threads=1 --show-output) > "$log" 2>&1
  if grep -qE '^error(\[E[0-9]+\])?:' "$log" && ! grep -q '^test result:' "$log"; then
    fail SLICE "the slice does not compile: $(grep -m3 -E '^error' "$log" | tr '\n' ' ' | head -c 600)"
    for entry in "${TESTS[@]}"; do
      read -r case name <<< "$entry"
      printf 'CASE (%s) %s: FAIL (does not compile)\n' "$case" "$name"
    done
    return
  fi
  harness="$(grep -c 'DT.12a HARNESS ERROR' "$log")"
  [ "$harness" != 0 ] && fail SLICE-HARNESS "$harness harness errors: $(grep -m3 'DT.12a HARNESS ERROR' "$log" | tr '\n' ' ' | head -c 600)"
  local cases_failed=""
  for entry in "${TESTS[@]}"; do
    read -r case name <<< "$entry"
    status="$(grep -E "^test $name \.\.\. (ok|FAILED|ignored)" "$log" | head -1 | sed -E 's/.* \.\.\. //')"
    if [ "$status" = ok ]; then
      printf 'CASE (%s) %s: PASS\n' "$case" "$name"
    else
      printf 'CASE (%s) %s: FAIL (%s)\n' "$case" "$name" "${status:-not run}"
      cases_failed="$cases_failed $name"
    fi
  done
  # Every case verdict line the tests printed, for the record.
  grep -E '^DT\.12a CASE .*: (PASS|FAIL)' "$log" | sed 's/^/  /'
  # No test outside the registered list may run in this target.
  local extra
  extra="$(grep -oE '^test dt12a_[a-z0-9_]+' "$log" | sed 's/^test //' | sort -u \
    | grep -vxF -f <(for entry in "${TESTS[@]}"; do read -r case name <<< "$entry"; echo "$name"; done))"
  [ -n "$extra" ] && fail SLICE-LIST "tests outside the registered list: $(printf '%s ' $extra)"
  if [ -z "$cases_failed" ]; then pass "SLICE 11 registered tests"
  else fail SLICE "failing:$cases_failed"; fi
}

# ---------------------------------------------------------------- AlwaysAdmit regression
# DT.11's checks on this tree. Required: the compile checks in both modes, the governance
# crate's own tests in both modes, the Event fields and the 425602e wire, the model plane's
# lib and integration suites, the two model_node scenarios, no new AdmissionOracle
# implementation, and the dependency-tree properties. Reported only: T1 and S1, which DT.12a
# supersedes by design (it ports R1m-f-p into the governance files and wires the gate into
# the Tcsb), and S3.
REQUIRED=(C1 C2 G1 G2 E R1 R2 L S2 S4a S4b S4c)
REPORTED=(T1 S1 S3)
check_regression() {
  local out="$LOGDIR/dt11_oracle.out" id line
  DT11_ROOT="$ROOT" DT11_LOGDIR="$LOGDIR/dt11" "$ROOT/tests/dt11/oracle.sh" > "$out" 2>&1
  for id in "${REQUIRED[@]}"; do
    line="$(grep -E "^(PASS|FAIL) $id( |:)" "$out" | head -1)"
    case "$line" in
      PASS*) pass "REGRESSION $id (${line#PASS })" ;;
      FAIL*) fail "REGRESSION $id" "${line#FAIL $id: }"; grep -A40 -E "^FAIL $id(:| )" "$out" | sed -n '2,41p' | grep -E '^    ' | sed 's/^/  /' ;;
      *) fail "REGRESSION $id" "not reported by tests/dt11/oracle.sh" ;;
    esac
  done
  for id in "${REPORTED[@]}"; do
    line="$(grep -E "^(PASS|FAIL) $id( |:)" "$out" | head -1)"
    printf 'REPORT %s\n' "${line:-$id not reported}"
  done
}

check_slice
if [ "$MODE" != slice ]; then
  check_regression
fi

if [ "$fails" = 0 ]; then echo "DT.12a ORACLE: PASS"; exit 0; fi
echo "DT.12a ORACLE: FAIL ($fails failing checks; logs in $LOGDIR)"
exit 1
