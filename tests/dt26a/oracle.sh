#!/usr/bin/env bash
# DT.26a oracle: the admin replica's governance routes (spec: cea-cdrt-knowledge/spec/items/DT.26a.md,
# quick lane). Exit 0 only if model_node and gov-mint build, both registered tests pass, no harness
# error is printed, and every DT.26a CHECK line is PASS and their number is the registered 39.
#
# DT26A_ROOT    tree under test (default: the workspace holding this script)
# DT26A_LOGDIR  where each command's full output goes (default: $TMPDIR/dt26a-oracle)
# DT26A_SCRATCH scratch for the model_node runs (default: $DT26A_LOGDIR/scratch)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT26A_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT26A_LOGDIR:-${TMPDIR:-/tmp}/dt26a-oracle}"
SCRATCH="${DT26A_SCRATCH:-$LOGDIR/scratch}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
mkdir -p "$LOGDIR" "$SCRATCH"

CHECKS=39
TESTS="dt26a_admin_routes dt26a_admin_seed_at_start"
CARGO=(nice -n 10 cargo)
fails=0
pass() { printf 'PASS %s\n' "$1"; }
fail() { printf 'FAIL %s: %s\n' "$1" "$2"; fails=$((fails + 1)); }

log="$LOGDIR/build_model_node.log"
(cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked -p moirai-interp --features network --example model_node) > "$log" 2>&1
if [ -x "$TARGET/debug/examples/model_node" ] && ! grep -q '^error' "$log"; then pass "B1 model_node builds"
else fail B1 "model_node does not build: $(grep -m3 '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi
log="$LOGDIR/build_gov_mint.log"
(cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked --bin gov-mint) > "$log" 2>&1
if [ -x "$TARGET/debug/gov-mint" ] && ! grep -q '^error' "$log"; then pass "B2 gov-mint builds"
else fail B2 "gov-mint does not build: $(grep -m3 '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi

log="$LOGDIR/dt26a_admin.log"
(cd "$ROOT" && env -u MOIRAI_GOV_ADMIN_SEED_FILE DT21_SCRATCH="$SCRATCH" \
   MOIRAI_E2E_INTERP_NODE_BIN="$TARGET/debug/examples/model_node" DT21_GOV_MINT="$TARGET/debug/gov-mint" \
   "${CARGO[@]}" test -j 2 --locked -p moirai-network --test dt26a_admin --no-fail-fast \
     -- --test-threads=1 --show-output) > "$log" 2>&1
if grep -q 'error: could not compile' "$log"; then
  fail COMPILE "$(grep -m4 -E '^error' "$log" | tr '\n' ' ' | head -c 600)"
fi
for t in $TESTS; do
  if grep -qE "^test $t \.\.\. ok" "$log"; then pass "TEST $t ok"
  else fail "TEST $t" "$(grep -E "^test $t \.\.\." "$log" || echo 'not run')"; fi
done
harness="$(grep -cE 'DT\.(26a|21) HARNESS ERROR' "$log")"
if [ "$harness" = 0 ]; then pass "no harness error"
else fail HARNESS "$harness harness errors: $(grep -m3 -E 'DT\.(26a|21) HARNESS ERROR' "$log" | tr '\n' ' ' | head -c 600)"; fi
total="$(grep -cE '^DT\.26a CHECK ' "$log")"
passing="$(grep -cE '^DT\.26a CHECK .* PASS ' "$log")"
grep -E '^DT\.26a CASE .*: (PASS|FAIL)|^DT\.26a CHECK .* FAIL ' "$log" | cut -c1-500 | sed 's/^/  /'
if [ "$total" = "$CHECKS" ] && [ "$passing" = "$CHECKS" ]; then pass "CHECKS $passing of $CHECKS registered checks PASS"
else fail CHECKS "$passing of $total printed checks PASS; $CHECKS registered"; fi

if [ "$fails" = 0 ]; then echo "DT.26a ORACLE: PASS"; exit 0; fi
echo "DT.26a ORACLE: FAIL ($fails failing lines; $passing of $CHECKS checks PASS)"
exit 1
