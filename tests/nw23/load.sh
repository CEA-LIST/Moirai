#!/usr/bin/env bash
# NW.23, the load step (vault spec/items/NW.23.md, section 4.3). A LOAD STEP: run it alone, with
# no cargo, rustc or docker build anywhere on the machine; it refuses to start otherwise, and the
# harness looks again before every round.
#
#   tests/nw23/load.sh <load-dir> <pins-dir>       (pins from tests/nw23/build.sh)
#
# Three arms in one session, in six interleaved blocks so that every arm sees the same hours of
# the machine: each block runs CONTROL for 25 sixteen-node clusters, CAND16 for 50 sixteen-node
# clusters and CAND9 for 100 nine-node clusters, one cluster at a time; in all CONTROL 2,400,
# CAND16 4,800 and CAND9 5,400 starts. CONTROL is the unpatched model_node-c8e925a (NW.22's pin,
# read only, sha256 checked); CAND16 and CAND9 are the candidate built by build.sh. Every arm uses
# the same witness probe and backtrace preload. NW.22's settings: deadline 30 s, late watch 40 s,
# HTTP_BIND_ADDR=127.0.0.1, LOG_ID as ST.05. Every capture is symbolized against its own binary
# (signatures.py), then judge.py gives the verdict and the exit code (0 PASS, 1 FAIL,
# 3 UNVERIFIED, 4 INCONCLUSIVE; 2 when a precondition refuses the run, nothing started).
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT="${1:?load dir}" PINS="${2:?pins dir}"
CONTROL_BIN=/volatile/home/vp242103/.cache/cea-crdt-scratch/bin/model_node-c8e925a
CONTROL_SHA=4b94a0e55a53344a79993c4d147d7a871c17a74e8cc9034046a3ada03ac57d1b
BLOCKS=6 CONTROL_ROUNDS=25 CAND16_ROUNDS=50 CAND9_ROUNDS=100
refuse() { echo "NW.23 LOAD: REFUSED $*"; exit 2; }

n="$(pgrep -a '^(cargo|rustc|docker|docker-buildx|docker-compose|buildkitd)$')"
[ -z "$n" ] || refuse "a neighbour is running: $(printf '%s' "$n" | tr '\n' ' ' | head -c 300)"
[ "$(sha256sum "$CONTROL_BIN" 2>/dev/null | cut -c1-64)" = "$CONTROL_SHA" ] || refuse "control binary $CONTROL_BIN absent or not sha256 $CONTROL_SHA"
[ -f "$PINS/pins.txt" ] || refuse "no $PINS/pins.txt (run tests/nw23/build.sh first)"
pin() { awk -v k="$1" '$1 == k {print $2}' "$PINS/pins.txt"; }
while read -r kind path sha; do
    case "$kind" in candidate|probe|preload) [ "$(sha256sum "$path" 2>/dev/null | cut -c1-64)" = "$sha" ] || refuse "$kind $path changed since build.sh" ;; esac
done < "$PINS/pins.txt"
CAND="$(pin candidate)" PROBE="$(pin probe)" PRELOAD="$(pin preload)"
[ -x "$CAND" ] && [ -x "$PROBE" ] && [ -f "$PRELOAD" ] || refuse "pins missing"
[ -e "$OUT" ] && refuse "$OUT exists (a load directory is used once)"
mkdir -p "$OUT/runs" "$OUT/captures" "$OUT/tmp"

{
    echo "NW.23 LOAD: start $(date -Is) load1 $(cut -d' ' -f1 /proc/loadavg)"
    echo "control $CONTROL_BIN $CONTROL_SHA"
    cat "$PINS/pins.txt"
    echo "blocks $BLOCKS: CONTROL $CONTROL_ROUNDS x 16, CAND16 $CAND16_ROUNDS x 16, CAND9 $CAND9_ROUNDS x 9 per block; deadline 30 s, late 40 s"
} | tee "$OUT/load.txt"
arm() { # arm label bin size rounds
    python3 -I "$HERE/stall_harness.py" --arm "$1" --label "$2" --bin "$3" --size "$4" --rounds "$5" \
        --probe-bin "$PROBE" --preload "$PRELOAD" --out "$OUT/runs/$1" --captures "$OUT/captures" \
        --tmpdir "$OUT/tmp" --deadline 30 --late 40 >> "$OUT/runs/$1.out" 2>&1
    echo "$(date +%H:%M:%S) $2 exit $? $(tail -1 "$OUT/runs/$1.out")" | tee -a "$OUT/load.txt"
}
for b in $(seq 1 "$BLOCKS"); do
    arm CONTROL "CONTROL-b$b" "$CONTROL_BIN" 16 "$CONTROL_ROUNDS"
    arm CAND16 "CAND16-b$b" "$CAND" 16 "$CAND16_ROUNDS"
    arm CAND9 "CAND9-b$b" "$CAND" 9 "$CAND9_ROUNDS"
done
echo "NW.23 LOAD: arms done $(date -Is) load1 $(cut -d' ' -f1 /proc/loadavg)" | tee -a "$OUT/load.txt"

# Symbolize every capture against the binary that produced it.
: > "$OUT/signatures.jsonl"
for bin in "$CONTROL_BIN" "$CAND"; do
    caps=()
    while IFS= read -r c; do caps+=("$c"); done < <(grep -l -F "bin=$bin" "$OUT"/captures/stall-*.txt 2>/dev/null | grep -v '\.sym\.txt$')
    [ "${#caps[@]}" -gt 0 ] && python3 -I "$HERE/signatures.py" "$bin" "${caps[@]}" >> "$OUT/signatures.jsonl"
done
left="$(for b in "$CONTROL_BIN" "$CAND" "$PROBE"; do pgrep -a -f -- "^$b( |$)"; done | head -5)"
[ -z "$left" ] || echo "LEFTOVER processes: $left" | tee -a "$OUT/load.txt"
python3 -I "$HERE/judge.py" "$OUT" | tee "$OUT/judge.txt"
code=${PIPESTATUS[0]}
[ -z "$left" ] || code=1
exit "$code"
