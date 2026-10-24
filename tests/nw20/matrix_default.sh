#!/usr/bin/env bash
# NW.20, P4's two rows on the default (vault spec/items/NW.20.md, section 2, P4), beside NW.18's
# matrix (tests/nw18/matrix.sh, unchanged, run first):
#   DEFAULT-DT14  dt14_governed_nodes_l3's GOV and UNGOV cases, unchanged, with MOIRAI_TRANSPORT
#                 unset everywhere; every process they start (four model_node and the stranger, a
#                 child of the test binary that builds its node in process) witnessed on Zenoh by
#                 NW.18's watcher program (nw18_witness_watch), from its ports file and
#                 /proc/<pid>/environ, under the principal its configuration names. This is
#                 matrix.sh's ZENOH-DT14 block with `MOIRAI_TRANSPORT=zenoh` taken out of the
#                 test's environment; nothing else differs.
#   DEFAULT-DT53  nw20_default_dt53_l2: DT.53's nine cases with no transport variable, every
#                 started node witnessed on Zenoh, every refusal before any session.
#
#   tests/nw20/matrix_default.sh <out-dir>     writes <out-dir>/matrix.txt; exit 0 iff both pass
#
# Builds first under the shared cargo lock; the caller's MOIRAI_TRANSPORT and ZENOH_* are refused.
set -uo pipefail
export LC_ALL=C

LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
OUT="${1:?out dir}"
S="${NW20_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/NW.20/matrix-default}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
export CARGO_BUILD_JOBS=2 TMPDIR="${TMPDIR:-$S/tmp}"
for v in MOIRAI_TRANSPORT ZENOH_ROUTER ZENOH_MODE ZENOH_CONFIG ZENOH_SCOUTING ZENOH_REGION MOIRAI_E2E_INTERP_NODE_BIN; do
    if [ -n "${!v+x}" ]; then echo "MATRIX-DEFAULT REFUSED: $v is set in the caller's environment"; exit 2; fi
done
mkdir -p "$OUT" "$TMPDIR" "$S/bin"
MAT="$OUT/matrix.txt"; : > "$MAT"
C=(flock "$LOCK" nice -n 10 cargo)
log() { printf '%s %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$OUT/driver.txt"; }
exe_of() { # target -> its test executable
    (cd "$ROOT" && "${C[@]}" test -j 2 --locked -p moirai-interp --features network --test "$1" --no-run --message-format=json 2>/dev/null) \
        | python3 -I -c 'import json,sys
last=""
for l in sys.stdin:
    try: m=json.loads(l)
    except Exception: continue
    if m.get("reason")=="compiler-artifact" and m.get("executable") and m["target"]["name"]==sys.argv[1]: last=m["executable"]
print(last)' "$1"
}

(cd "$ROOT" && "${C[@]}" build -j 2 --locked -p moirai-interp --features network --example model_node \
    && "${C[@]}" build -j 2 --locked --bin gov-mint --bin gov-submit --bin verify-version) > "$OUT/build.log" 2>&1 \
    || { log "BUILD FAILED: $(grep -m3 '^error' "$OUT/build.log" | tr '\n' ' ')"; echo "MATRIX-DEFAULT: build failed"; exit 1; }
PIN="$S/bin/model_node-default-$(git -C "$ROOT" rev-parse --short HEAD)"
cp "$TARGET/debug/examples/model_node" "$PIN"
log "model_node pinned at $PIN sha256 $(sha256sum "$PIN" | cut -c1-64); HEAD $(git -C "$ROOT" rev-parse HEAD)"

# ------------------------------------------------------------------ DEFAULT-DT14
wscr="$OUT/scratch/DEFAULT-DT14"; mkdir -p "$wscr"
wbin="$(exe_of nw18_witness_watch)"
rm -f "$OUT/watch.stop" "$OUT/watch.txt"
if [ -n "$wbin" ]; then
    NW18_WATCH_DIR="$wscr" NW18_WATCH_OUT="$OUT/watch.txt" NW18_WATCH_STOP="$OUT/watch.stop" \
        "$wbin" --ignored --exact watch --nocapture > "$OUT/watch.log" 2>&1 &
    wpid=$!
else wpid=""; log "no witness watcher built"; fi
(cd "$ROOT" && env MOIRAI_E2E_INTERP_NODE_BIN="$PIN" DT14_GOV_MINT="$TARGET/debug/gov-mint" DT14_GOV_SUBMIT="$TARGET/debug/gov-submit" \
    DT14_SCRATCH="$wscr" "${C[@]}" test -j 2 --locked -p moirai-interp --features network --test dt14_governed_nodes_l3 --no-fail-fast \
    -- --test-threads=1 --nocapture dt14_governed_five_nodes dt14_ungoverned_five_nodes) > "$OUT/DEFAULT-DT14.log" 2>&1
rc=$?
sleep 2; touch "$OUT/watch.stop"; [ -n "$wpid" ] && wait "$wpid"
started="$(find "$wscr" -name '*.ports.json' | wc -l)"
# nw18_witness_watch prints the process's own MOIRAI_TRANSPORT: `unset` is the default.
witnessed="$(grep -c ' transport=unset .* same=true WITNESS ' "$OUT/watch.txt" 2>/dev/null)"; witnessed="${witnessed:-0}"
checks="$(grep -cE '^DT\.14 CHECK (GOV|UNGOV) ' "$OUT/DEFAULT-DT14.log")"; passing="$(grep -cE '^DT\.14 CHECK (GOV|UNGOV) [^ ]+ PASS' "$OUT/DEFAULT-DT14.log")"
log "ROW DEFAULT-DT14 exit=$rc checks=$checks pass=$passing started=$started witnessed=$witnessed"
if [ "$rc" = 0 ] && [ "$checks" = 40 ] && [ "$passing" = 40 ] && [ "$started" -ge 10 ] && [ "$witnessed" = "$started" ]; then z14=pass
elif [ "$witnessed" != "$started" ]; then z14="fail(witnessed $witnessed of $started; checks $passing of $checks)"; else z14="fail(checks $passing of $checks, exit $rc)"; fi
printf 'MATRIX DEFAULT-DT14 %s\n' "$z14" >> "$MAT"

# ------------------------------------------------------------------ DEFAULT-DT53
(cd "$ROOT" && env MOIRAI_E2E_INTERP_NODE_BIN="$PIN" "${C[@]}" test -j 2 --locked -p moirai-interp --features network \
    --test nw20_default_dt53_l2 --no-fail-fast -- --test-threads=1 --nocapture) > "$OUT/DEFAULT-DT53.log" 2>&1
rc=$?
checks="$(grep -cE 'NW\.20 DEFAULT DT\.53 CHECK ' "$OUT/DEFAULT-DT53.log")"; fails="$(grep -cE 'NW\.20 DEFAULT DT\.53 CHECK [^ ]+ FAIL|NW\.20 DEFAULT DT\.53 CHECK [^ ]+ [^ ]+ FAIL' "$OUT/DEFAULT-DT53.log")"
harness="$(grep -c 'HARNESS ERROR' "$OUT/DEFAULT-DT53.log")"
log "ROW DEFAULT-DT53 exit=$rc checks=$checks fail=$fails harness=$harness $(grep -E '^test result' "$OUT/DEFAULT-DT53.log" | tail -1)"
if [ "$harness" != 0 ]; then d53="inconclusive(harness error)"
elif [ "$rc" = 0 ] && grep -q '^test result: ok. 9 passed' "$OUT/DEFAULT-DT53.log"; then d53=pass
else d53="fail($(grep -E '^test result' "$OUT/DEFAULT-DT53.log" | tail -1 | cut -c1-80))"; fi
printf 'MATRIX DEFAULT-DT53 %s\n' "$d53" >> "$MAT"

cat "$MAT"
bad="$(grep -vcE '^MATRIX [^ ]+ pass$' "$MAT")"
echo "NW.20 MATRIX-DEFAULT: $bad rows not as registered; $MAT"
[ "$bad" -eq 0 ]
