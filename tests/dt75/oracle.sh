#!/usr/bin/env bash
# DT.75 oracle: after a one-sided pause, a resume brings every write to every replica without a
# further write, and the extra exchange ends by itself. Spec: cea-cdrt-knowledge/spec/items/DT.75.md,
# quick lane.
#
# Exit 0 only if model_node (B1) and moirai-router (B2) build, the three scenarios' tests are ok,
# no harness error is printed, the 23 registered checks are all printed and all PASS, and the
# change set since the base bde0510 stays inside moirai-network/src (SCOPE).
# Last line: `DT.75 ORACLE: PASS` or `DT.75 ORACLE: FAIL (...)`.
#
# No Docker, no network namespace: each scenario starts moirai-router and three model_node
# processes on 127.0.0.1 and kernel-chosen ports (MOIRAI_TRANSPORT=zenoh, ZENOH_ROUTER, PEERS
# empty, multicast off) and kills them by PID when it ends. About 4 minutes once built.
#
# DT75_ROOT     tree under test (default: the workspace holding this script)
# DT75_LOGDIR   where each command's full output goes (default: $TMPDIR/dt75-oracle)
# DT75_SCRATCH  TMPDIR for the run's node directories (default: $DT75_LOGDIR/scratch)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT75_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT75_LOGDIR:-${TMPDIR:-/tmp}/dt75-oracle}"
SCRATCH="${DT75_SCRATCH:-$LOGDIR/scratch}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
BASE_REV=bde0510d824302444f8ce624f8517f52888906c8
CHECKS=23
TESTS="p1_pause_all_on_one_replica_then_resume_all p2_pause_one_peer_on_one_replica_then_resume_it p3_a_resume_brings_a_third_partys_write_held_by_the_peer"
ORACLE_FILES="moirai-interp/tests/dt75_resume_two_way_l3.rs tests/dt75/oracle.sh"
mkdir -p "$LOGDIR" "$SCRATCH"
CARGO=(nice -n 10 cargo)
fails=0
pass() { printf 'PASS %s\n' "$1"; }
fail() { printf 'FAIL %s: %s\n' "$1" "$2"; fails=$((fails + 1)); }

# SCOPE: every path changed since the base, committed or not (untracked included), other than
# the oracle's own files, lies under moirai-network/src/ and is not moirai-network/src/transport.rs
# (TransportMessage, the wire format).
changed="$( { git -C "$ROOT" diff --name-only "$BASE_REV"; git -C "$ROOT" ls-files --others --exclude-standard; } | sort -u)"
out_of_scope=""
for path in $changed; do
  case " $ORACLE_FILES " in *" $path "*) continue ;; esac
  case "$path" in
    moirai-network/src/transport.rs) out_of_scope="$out_of_scope $path" ;;
    moirai-network/src/*) ;;
    *) out_of_scope="$out_of_scope $path" ;;
  esac
done
if [ -z "$out_of_scope" ]; then pass "SCOPE changes since $BASE_REV: $(echo $changed | tr '\n' ' ')"
else fail SCOPE "changed outside moirai-network/src (or the wire's transport.rs):$out_of_scope"; fi

build() { # id, binary, log name, cargo args...
  local id="$1" bin="$2" log="$LOGDIR/$3.log"; shift 3
  rm -f "$bin"
  (cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked "$@") > "$log" 2>&1
  if [ -x "$bin" ] && ! grep -q '^error' "$log"; then pass "$id $(basename "$bin") builds"
  else fail "$id" "$(basename "$bin") does not build: $(grep -m3 '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi
}
build B1 "$TARGET/debug/examples/model_node" build_model_node -p moirai-interp --features network --example model_node
build B2 "$TARGET/debug/moirai-router" build_router -p moirai-router

run="$LOGDIR/dt75_resume_two_way_l3.log"
(cd "$ROOT" && env -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG -u ZENOH_SCOUTING -u PEERS -u PEERS_FILE \
   -u MOIRAI_HISTORY_DIR TMPDIR="$SCRATCH" \
   MOIRAI_E2E_INTERP_NODE_BIN="$TARGET/debug/examples/model_node" MOIRAI_E2E_ROUTER_BIN="$TARGET/debug/moirai-router" \
   "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network --test dt75_resume_two_way_l3 \
     --no-fail-fast -- --test-threads=1 --show-output) > "$run" 2>&1
if grep -q 'error: could not compile' "$run"; then
  fail COMPILE "$(grep -m4 -E '^error' "$run" | tr '\n' ' ' | head -c 600)"
fi
for t in $TESTS; do
  if grep -qE "^test $t \.\.\. ok" "$run"; then pass "TEST $t ok"
  else fail "TEST $t" "$(grep -E "^test $t \.\.\." "$run" || echo 'not run or no result line')"; fi
done
harness="$(grep -c 'DT\.75 HARNESS ERROR' "$run")"
if [ "$harness" = 0 ]; then pass "no harness error"
else fail HARNESS "$harness harness errors: $(grep -m3 'DT\.75 HARNESS ERROR' "$run" | tr '\n' ' ' | head -c 600)"; fi
total="$(grep -cE '^DT\.75 CHECK P[123] [A-Z-]+ (PASS|FAIL)' "$run")"
passing="$(grep -cE '^DT\.75 CHECK P[123] [A-Z-]+ PASS' "$run")"
grep -E '^DT\.75 CHECK ' "$run" | cut -c1-600 | sed 's/^/  /'
if [ "$total" = "$CHECKS" ] && [ "$passing" = "$CHECKS" ]; then pass "CHECKS $passing of $CHECKS registered checks PASS"
else fail CHECKS "$passing of $total printed checks PASS; $CHECKS registered"; fi
if pgrep -x model_node > /dev/null; then echo "note: a model_node runs on the host after the run (pids $(pgrep -x model_node | tr '\n' ' '))"; fi

if [ "$fails" = 0 ]; then echo "DT.75 ORACLE: PASS"; exit 0; fi
echo "DT.75 ORACLE: FAIL ($fails failing lines; $passing of $CHECKS checks PASS)"
exit 1
