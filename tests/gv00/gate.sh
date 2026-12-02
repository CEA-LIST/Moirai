#!/usr/bin/env bash
# GV.00 gate G0 (vault spec/items/GV.00.md): with MOIRAI_GOVERNANCE unset or off, model_node and
# moirai-netstack-interp behave as at model-store 112289a. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: tests/gv00, adapters/interp/tests/gv00_port_bytes.rs and
#    adapters/interp/tests/gv00/ as at the last commit of this file (GV00_SPEC overrides).
#  2 port_bytes: adapters/interp/tests/gv00_port_bytes.rs ok with MOIRAI_GOVERNANCE unset and =off.
#  1 names: every name in tests/gv00/base-112289a-names.txt (tests/gv00/regression.sh at
#    112289a) is ok in tests/gv00/regression.sh's runs here.
#  3 http, 4 cluster: tests/gv00/http_diff.py against model_node-112289a (sha256 pinned) on
#    NW.34's three churn schedules, in a network namespace with only loopback.
#  5 editor: the model editor's 7 targeted e2e files (../model-editor) against this model_node
#    with MOIRAI_GOVERNANCE=off: 7 files passed, no skip but nw02Ports' base-only arm, no E2E-SKIP.
#  6 cost: registered as deferred to S5 (the spec); always NOT RUN, not counted.
# Exit 0 only when 0 to 5 all pass; 1 when one fails or is not run; 2 on a set-up error.
# GV00_PARTS (comma list of bytes,names,http,editor) runs those only and never passes (arms
# and red proofs). Takes cargo.lock and nodes.lock itself: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/gv00
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV00_OUT:-$LOCKS/GV.00/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/GV.00/target}
T=$CARGO_TARGET_DIR/debug
REF_BIN=$LOCKS/bin/model_node-112289a
REF_SHA=1bd1b767a623b86cc24667572db89b82420f0ea44935bd82e7b661e1605e5583
OPS_SHA=05b2656365c69ce12f5d7071920709a3585fe42dedc0fe014a48bc1e6050b516
EDITOR=${GV00_EDITOR:-$ROOT/../model-editor}
E2E=(e2e/nw02Ports.e2e.ts e2e/nw02SqueezeRelease.e2e.ts e2e/nw07NamedModelIds.e2e.ts e2e/notationSync.e2e.ts e2e/peerOverlay.e2e.ts e2e/lateRead.e2e.ts e2e/refusalRepaint.e2e.ts)
ORACLE="$HERE adapters/interp/tests/gv00_port_bytes.rs adapters/interp/tests/gv00"
PARTS=${GV00_PARTS:-bytes,names,http,editor}
on() { [[ ",$PARTS," == *",$1,"* ]]; }
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
notrun() { echo "NOT RUN $1: $2"; fail=1; }
git cat-file -e "112289a^{commit}" || { echo "SETUP: 112289a is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
[ "$(sha256sum < "$REF_BIN" 2>/dev/null | cut -c1-64)" = "$REF_SHA" ] || { echo "SETUP: $REF_BIN is not the pinned model_node-112289a"; exit 2; }
[ "$(sha256sum < "$HERE/model-ops.json" | cut -c1-64)" = "$OPS_SHA" ] || { echo "SETUP: $HERE/model-ops.json is not the pinned op script"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"
sha256sum "$REF_BIN" > "$OUT/binaries.sha256"

# 0
SPEC=${GV00_SPEC:-$(git log -1 --format=%H -- "$HERE/gate.sh")}
# shellcheck disable=SC2086
changed=$( { git diff --name-only "$SPEC" -- $ORACLE; git ls-files --others --exclude-standard -- $ORACLE; } | sort -u)
if [ -n "$SPEC" ] && [ -z "$changed" ]; then echo "PASS oracle_unchanged ($SPEC)"
else bad oracle_unchanged "since ${SPEC:-no commit}: $(echo $changed | head -c 400)"; fi

# 2
if on bytes; then
  why=""
  for mode in unset off; do
    if [ $mode = unset ]; then e=(env -u MOIRAI_GOVERNANCE); else e=(env MOIRAI_GOVERNANCE=off); fi
    "${e[@]}" flock "$LOCKS/cargo.lock" nice -n 10 cargo test -j 2 --locked -p moirai-netstack-interp --test gv00_port_bytes > "$OUT/bytes-$mode.log" 2>&1
    grep -qx 'test gv00_port_bytes_equal_112289a ... ok' "$OUT/bytes-$mode.log" \
      || why="$why [$mode: $(grep -E "^error|differs|panicked|line count" -A3 "$OUT/bytes-$mode.log" | head -n 6 | cut -c1-400)]"
  done
  if [ -z "$why" ]; then echo "PASS port_bytes (unset and off)"; else bad port_bytes "$why"; fi
else notrun port_bytes "GV00_PARTS=$PARTS"; fi

# 1
if on names; then
  OUT="$OUT/names" bash "$HERE/regression.sh" > "$OUT/names.log" 2>&1; code=$?
  [ $code = 2 ] && { echo "SETUP: regression.sh: $(tail -n 3 "$OUT/names.log")"; exit 2; }
  lost=$(comm -23 "$HERE/base-112289a-names.txt" "$OUT/names/names.txt")
  if [ -z "$lost" ]; then echo "PASS names ($(wc -l < "$HERE/base-112289a-names.txt") names; $(tail -n 1 "$OUT/names.log"))"
  else bad names "$(echo "$lost" | grep -c .) lost: $(echo $lost | head -c 1200)"; fi
else notrun names "GV00_PARTS=$PARTS"; fi

# 3, 4
if on http; then
  { cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
    && cargo_ build -j 2 --locked -p moirai-bootnode --bin moirai-bootnode; } > "$OUT/http-build.log" 2>&1 \
    || { echo "SETUP: model_node or moirai-bootnode does not build: $(grep -E '^error' -A3 "$OUT/http-build.log" | head -n 6)"; exit 2; }
  sha256sum "$T/examples/model_node" "$T/moirai-bootnode" >> "$OUT/binaries.sha256"
  mkdir -p "$OUT/metamodels" && cp moirai-interp/tests/fixtures/json.metamodel.json "$OUT/metamodels/json.json" || exit 2
  flock "$LOCKS/nodes.lock" timeout 1500 unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' python3 -I "$HERE/http_diff.py" \
    --out "$OUT/http" --ref "$REF_BIN" --cand "$T/examples/model_node" --boot "$T/moirai-bootnode" \
    --mm "$OUT/metamodels" --ops "$HERE/model-ops.json" > "$OUT/http.log" 2>&1; code=$?
  [ $code = 2 ] && { echo "SETUP: http_diff.py: $(grep -E 'SETUP|Error' "$OUT/http.log" | head -n 3 | cut -c1-600)"; exit 2; }
  # Each part is judged on its own lines; a script that did not reach its last line fails both.
  done_=$(grep -cE '^GV00 HTTP (OK|FAIL)$' "$OUT/http.log")
  for part in http cluster; do
    n=$(grep -cE "^GV00 $part .* (PASS|FAIL)" "$OUT/http.log"); f=$(grep -E "^GV00 $part .* FAIL" "$OUT/http.log" | cut -c1-700)
    if [ "$done_" = 1 ] && [ "$n" -gt 0 ] && [ -z "$f" ]; then echo "PASS $part ($n verdicts)"
    else bad $part "exit $code; $(echo "${f:-no verdict; $(tail -n 2 "$OUT/http.log" | cut -c1-300)}" | head -n 4)"; fi
  done
else notrun http "GV00_PARTS=$PARTS"; notrun cluster "GV00_PARTS=$PARTS"; fi

# 5
if on editor; then
  [ -x "$EDITOR/node_modules/.bin/vitest" ] || { echo "SETUP: no vitest in $EDITOR"; exit 2; }
  # Browser profiles and Chrome's singleton socket go to TMPDIR: a short path (the socket's is
  # capped near 108 bytes), deleted after the run.
  etmp=$(mktemp -d "$LOCKS/GV.00/e.XXXX") || exit 2
  (cd "$EDITOR" && env -u MOIRAI_GOVERNANCE_GENESIS TMPDIR="$etmp" MOIRAI_GOVERNANCE=off MOIRAI_E2E_NODE_BIN="$T/examples/model_node" \
    flock "$LOCKS/nodes.lock" timeout 3000 npx vitest run --config vitest.e2e.config.ts "${E2E[@]}") > "$OUT/editor.log" 2>&1; code=$?
  rm -rf "$etmp"
  files=$(grep -E '^ *Test Files ' "$OUT/editor.log" | tail -n 1); tests=$(grep -E '^ *Tests ' "$OUT/editor.log" | tail -n 1)
  # The one skip allowed: nw02Ports' base-only arm, it.runIf(NW02_BASE === '1').
  skips=$(grep -E '^ *↓ ' "$OUT/editor.log" | grep -v ' nw02_base_ts_ports_picked_by_the_harness_collide_under_the_same_neighbour$')
  if [ $code = 0 ] && grep -qE "Test Files +${#E2E[@]} passed \(${#E2E[@]}\)" <<<"$files" && [ -z "$skips" ] && ! grep -qi 'todo' <<<"$tests" && ! grep -q 'E2E-SKIP' "$OUT/editor.log"
  then echo "PASS editor ($files; $tests)"
  else bad editor "exit $code; $files; $tests; skips: $(echo $skips | head -c 200); $(grep -E 'FAIL|E2E-SKIP' "$OUT/editor.log" | head -n 4 | cut -c1-300)"; fi
else notrun editor "GV00_PARTS=$PARTS"; fi

echo "NOT RUN cost: deferred to S5 (spec part 6), not counted"
[ "$PARTS" = bytes,names,http,editor ] || fail=1
[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
