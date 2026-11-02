#!/usr/bin/env bash
# DT.35 oracle: the writer side of DT.34's history capture contract (note 28 revision 3, section 5;
# spec: cea-cdrt-knowledge/spec/items/DT.35.md, quick lane). Exit 0 only if model_node builds, the
# three registered tests pass, no harness error is printed, every DT.35 CHECK line is PASS and their
# number is the registered 46 (14 L1, 25 L2, 7 by note 28's own verifier; 41 before the spec
# review's ruling of 2026-11-02 added DEF-BOB, DEF-ALICE, JOINED, FRESH and R-OTHERS).
# No gov-mint, no Docker, no network namespace: model_node processes on 127.0.0.1 and port 0, over
# TCP, with seeds drawn from /dev/urandom into DT35_SCRATCH and never printed. Runs in the Codex
# sandbox when python3 with `cryptography` is present.
#
# DT35_ROOT     tree under test (default: the workspace holding this script)
# DT35_LOGDIR   where each command's full output goes (default: $TMPDIR/dt35-oracle)
# DT35_SCRATCH  scratch for the writer files, the model_node runs and their seed files
#               (default: $DT35_LOGDIR/scratch)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT35_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOGDIR="${DT35_LOGDIR:-${TMPDIR:-/tmp}/dt35-oracle}"
SCRATCH="${DT35_SCRATCH:-$LOGDIR/scratch}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
mkdir -p "$LOGDIR" "$SCRATCH"
VECTOR_OUT="$SCRATCH/vector-files"
RUN_JSON="$SCRATCH/run.json"
rm -rf "$VECTOR_OUT" "$RUN_JSON"

CHECKS=46
CARGO=(nice -n 10 cargo)
fails=0
pass() { printf 'PASS %s\n' "$1"; }
fail() { printf 'FAIL %s: %s\n' "$1" "$2"; fails=$((fails + 1)); }

log="$LOGDIR/build_model_node.log"
(cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked -p moirai-interp --features network --example model_node) > "$log" 2>&1
if [ -x "$TARGET/debug/examples/model_node" ] && ! grep -q '^error' "$log"; then pass "B1 model_node builds"
else fail B1 "model_node does not build: $(grep -m3 '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi

writer="$LOGDIR/dt35_history_writer.log"
(cd "$ROOT" && env DT35_SCRATCH="$SCRATCH" DT35_VECTOR_OUT="$VECTOR_OUT" \
   "${CARGO[@]}" test -j 2 --locked -p moirai-network --test dt35_history_writer \
     --no-fail-fast -- --test-threads=1 --show-output) > "$writer" 2>&1
capture="$LOGDIR/dt35_history_capture_l2.log"
(cd "$ROOT" && env -u MOIRAI_HISTORY_DIR DT35_SCRATCH="$SCRATCH" DT35_RUN_JSON="$RUN_JSON" \
   MOIRAI_E2E_INTERP_NODE_BIN="$TARGET/debug/examples/model_node" \
   "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network --test dt35_history_capture_l2 \
     --no-fail-fast -- --test-threads=1 --show-output) > "$capture" 2>&1
py="$LOGDIR/verify_history.log"
{ python3 -I "$HERE/verify_history.py" vectors "$VECTOR_OUT"; echo "exit $?"
  python3 -I "$HERE/verify_history.py" run "$RUN_JSON"; echo "exit $?"; } > "$py" 2>&1

for log in "$writer" "$capture"; do
  if grep -q 'error: could not compile' "$log"; then
    fail COMPILE "$(basename "$log"): $(grep -m4 -E '^error' "$log" | tr '\n' ' ' | head -c 600)"
  fi
done
for pair in "dt35_vectors:$writer" "dt35_capture_mismatch:$writer" "dt35_history_capture:$capture"; do
  t="${pair%%:*}"; log="${pair#*:}"
  if grep -qE "^test $t \.\.\. ok" "$log"; then pass "TEST $t ok"
  else fail "TEST $t" "$(grep -E "^test $t \.\.\." "$log" || echo 'not run')"; fi
done
if grep -q '^DT\.35 PY vectors: PASS' "$py" && grep -q '^DT\.35 PY run: PASS' "$py"; then pass "PY note 28's verifier accepts the writer's files"
else fail PY "$(grep -E '^DT\.35 PY ' "$py" | tr '\n' ' ' | head -c 400)"; fi
harness="$(cat "$writer" "$capture" "$py" | grep -cE 'DT\.(35|14) HARNESS ERROR')"
if [ "$harness" = 0 ]; then pass "no harness error"
else fail HARNESS "$harness harness errors: $(cat "$writer" "$capture" "$py" | grep -m3 -E 'DT\.(35|14) HARNESS ERROR' | tr '\n' ' ' | head -c 600)"; fi
total="$(cat "$writer" "$capture" "$py" | grep -cE '^DT\.35 CHECK ')"
passing="$(cat "$writer" "$capture" "$py" | grep -cE '^DT\.35 CHECK [A-Z]+ [A-Za-z0-9-]+ PASS')"
cat "$writer" "$capture" "$py" | grep -E '^DT\.35 CASE .*: (PASS|FAIL)|^DT\.35 PY |^DT\.35 CHECK .* FAIL' | cut -c1-600 | sed 's/^/  /'
if [ "$total" = "$CHECKS" ] && [ "$passing" = "$CHECKS" ]; then pass "CHECKS $passing of $CHECKS registered checks PASS"
else fail CHECKS "$passing of $total printed checks PASS; $CHECKS registered"; fi

if [ "$fails" = 0 ]; then echo "DT.35 ORACLE: PASS"; exit 0; fi
echo "DT.35 ORACLE: FAIL ($fails failing lines; $passing of $CHECKS checks PASS)"
exit 1
