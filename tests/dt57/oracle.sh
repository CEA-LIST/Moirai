#!/usr/bin/env bash
# DT.57 oracle: three follow-ups of DT.26a's admin key (spec: cea-cdrt-knowledge/spec/items/DT.57.md,
# quick lane). Exit 0 only if model_node builds, the three registered tests pass, no harness error
# is printed, and every DT.57 CHECK line is PASS and their number is the registered 17.
# No gov-mint, no network namespace: model_node processes on 127.0.0.1 and port 0, over TCP.
#
# DT57_ROOT     tree under test (default: the workspace holding this script)
# DT57_LOGDIR   where each command's full output goes (default: $TMPDIR/dt57-oracle)
# DT57_SCRATCH  scratch for the model_node runs and their seed files (default: $DT57_LOGDIR/scratch)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT57_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT57_LOGDIR:-${TMPDIR:-/tmp}/dt57-oracle}"
SCRATCH="${DT57_SCRATCH:-$LOGDIR/scratch}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
mkdir -p "$LOGDIR" "$SCRATCH"

CHECKS=17
CARGO=(nice -n 10 cargo)
fails=0
pass() { printf 'PASS %s\n' "$1"; }
fail() { printf 'FAIL %s: %s\n' "$1" "$2"; fails=$((fails + 1)); }

log="$LOGDIR/build_model_node.log"
(cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked -p moirai-interp --features network --example model_node) > "$log" 2>&1
if [ -x "$TARGET/debug/examples/model_node" ] && ! grep -q '^error' "$log"; then pass "B1 model_node builds"
else fail B1 "model_node does not build: $(grep -m3 '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi

start="$LOGDIR/dt57_admin_seed_start_l2.log"
(cd "$ROOT" && env -u MOIRAI_GOV_ADMIN_SEED_FILE DT57_SCRATCH="$SCRATCH" \
   MOIRAI_E2E_INTERP_NODE_BIN="$TARGET/debug/examples/model_node" \
   "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network --test dt57_admin_seed_start_l2 \
     --no-fail-fast -- --test-threads=1 --show-output) > "$start" 2>&1
expiry="$LOGDIR/dt57_admin_expiry_l2.log"
(cd "$ROOT" && "${CARGO[@]}" test -j 2 --locked -p moirai-network --test dt57_admin_expiry_l2 \
     --no-fail-fast -- --test-threads=1 --show-output) > "$expiry" 2>&1

for log in "$start" "$expiry"; do
  if grep -q 'error: could not compile' "$log"; then
    fail COMPILE "$(basename "$log"): $(grep -m4 -E '^error' "$log" | tr '\n' ' ' | head -c 600)"
  fi
done
for pair in "dt57_admin_seed_without_genesis:$start" "dt57_admin_seed_shared_file:$start" "dt57_admin_decision_expires:$expiry"; do
  t="${pair%%:*}"; log="${pair#*:}"
  if grep -qE "^test $t \.\.\. ok" "$log"; then pass "TEST $t ok"
  else fail "TEST $t" "$(grep -E "^test $t \.\.\." "$log" || echo 'not run')"; fi
done
harness="$(cat "$start" "$expiry" | grep -cE 'DT\.(57|13) HARNESS ERROR')"
if [ "$harness" = 0 ]; then pass "no harness error"
else fail HARNESS "$harness harness errors: $(cat "$start" "$expiry" | grep -m3 -E 'DT\.(57|13) HARNESS ERROR' | tr '\n' ' ' | head -c 600)"; fi
total="$(cat "$start" "$expiry" | grep -cE '^DT\.57 CHECK ')"
passing="$(cat "$start" "$expiry" | grep -cE '^DT\.57 CHECK [A-Z]+ [A-Za-z0-9-]+ PASS ')"
cat "$start" "$expiry" | grep -E '^DT\.57 CASE .*: (PASS|FAIL)|^DT\.57 CHECK .* FAIL ' | cut -c1-600 | sed 's/^/  /'
if [ "$total" = "$CHECKS" ] && [ "$passing" = "$CHECKS" ]; then pass "CHECKS $passing of $CHECKS registered checks PASS"
else fail CHECKS "$passing of $total printed checks PASS; $CHECKS registered"; fi

if [ "$fails" = 0 ]; then echo "DT.57 ORACLE: PASS"; exit 0; fi
echo "DT.57 ORACLE: FAIL ($fails failing lines; $passing of $CHECKS checks PASS)"
exit 1
