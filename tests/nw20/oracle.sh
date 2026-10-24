#!/usr/bin/env bash
# NW.20, the points that are not load steps (vault spec/items/NW.20.md, sections 2 and 5), each
# once, in this order; P6 (tests/nw20/harness.sh) and P7 (tests/nw20/dt25b/run.sh) are load
# steps and run alone, apart.
#
#   tests/nw20/oracle.sh <spec-commit> <baseline-dir> <out-dir>
#
# <baseline-dir> holds the baselines taken at the TCP-default parent Pp (the vault's
# results/validation/NW.20/baselines): A/summary.txt, B/summary.txt, M/matrix.txt.
#   P1  tests/nw20/static.sh <spec-commit>
#   P2  tests/nw20/regression.sh run (probe mode); compare with A; tests/nw20/account.py judge
#       --mode h against the P2 rows of tests/nw20/pins.tsv; P5A inside it must pass
#   P3  tests/nw18/zenoh_items.sh (NW.18's, unchanged; its p6.sh tcp now pinned) with the watcher
#       recording; compare with B; account.py judge of the P3 pin rows
#   P4  tests/nw18/matrix.sh bridge tcp zenoh p3b (NW.18's, unchanged) with the watcher
#       recording, every row pass or n/a, and the rows of M's matrix as there; account.py judge
#       of the P4 pin rows; then tests/nw20/matrix_default.sh (DEFAULT-DT14, DEFAULT-DT53)
#   P5  tests/nw20/arachne.py
# Writes <out-dir>/verdicts.txt; exit 0 only when every point passes.
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
SPEC="${1:?spec commit}"; BASE="${2:?baseline dir}"; OUT="${3:?out dir}"
S="${NW20_SCRATCH_ROOT:-/volatile/home/vp242103/.cache/cea-crdt-scratch/NW.20}"
for v in MOIRAI_TRANSPORT ZENOH_ROUTER ZENOH_MODE ZENOH_CONFIG ZENOH_SCOUTING ZENOH_REGION ROUTER_REGIONS MOIRAI_E2E_NODE_BIN MOIRAI_E2E_INTERP_NODE_BIN MOIRAI_E2E_ROUTER_BIN; do
    [ -z "${!v+x}" ] || { echo "NW.20 ORACLE REFUSED: $v is set"; exit 2; }
done
[ -e "$OUT" ] && { echo "$OUT exists"; exit 2; }
mkdir -p "$OUT"
V="$OUT/verdicts.txt"
verdict() { printf '%s %s %s\n' "$1" "$2" "$3" | tee -a "$V"; }
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
probe_bin() {
    (cd "$ROOT" && flock /volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock nice -n 10 cargo test -j 2 --locked -p moirai-interp \
        --features network --test nw16a_witness_probe --no-run --message-format=json 2>/dev/null) | python3 -I -c 'import json,sys
last=""
for l in sys.stdin:
    try: m=json.loads(l)
    except Exception: continue
    if m.get("reason")=="compiler-artifact" and m.get("executable"): last=m["executable"]
print(last)'
}
watch_start() { # out-dir, step, exe-dirs...
    local d=$1 step=$2; shift 2
    mkdir -p "$d"; rm -f "$d/stop"; printf '%s\n' "$step" > "$d/step"
    python3 -I "$HERE/watch.py" --out "$d" --stop "$d/stop" --mode record --probe "$(probe_bin)" --exe-dir "$@" \
        --step-file "$d/step" > "$d/watch.log" 2>&1 &
    WPID=$!
}
watch_stop() { touch "$1/stop"; wait "$WPID" 2>/dev/null; }
# The rows of tests/nw20/pins.tsv a point judges: its step column (the second) is P3 or P4 for
# those points, and anything else (the regression's steps) for P2.
pins_of() { awk -F '\t' -v p="$1" '!/^#/ && NF >= 5 && ((p == "P2" && $2 != "P3" && $2 != "P4") || $2 == p)' "$HERE/pins.tsv" > "$OUT/pins-$1.tsv"; echo "$OUT/pins-$1.tsv"; }

# ------------------------------------------------------------------ P1
"$HERE/static.sh" "$SPEC" "$OUT/p1" > "$OUT/p1.out" 2>&1
verdict P1 "$([ $? = 0 ] && echo PASS || echo FAIL)" "$(tail -1 "$OUT/p1.out"); $(grep -c '^FAIL' "$OUT/p1.out") failing checks"

# ------------------------------------------------------------------ P2
NW20_SCRATCH="$S/regression" "$HERE/regression.sh" run "$OUT/p2" > "$OUT/p2.out" 2>&1
p2run=$?
"$HERE/regression.sh" compare "$BASE/A/summary.txt" "$OUT/p2/summary.txt" > "$OUT/p2-compare.out" 2>&1
p2cmp=$?
python3 -I "$HERE/account.py" judge "$OUT/p2/watch/nodes.jsonl" "$(pins_of P2)" --mode h > "$OUT/p2-account.out" 2>&1
p2acc=$?
p5a="$(grep '^VERDICT P5A ' "$OUT/p2/summary.txt" | awk '{print $3}')"
verdict P2 "$([ $p2cmp = 0 ] && [ $p2acc = 0 ] && [ "$p5a" = PASS ] && echo PASS || echo FAIL)" \
    "run exit $p2run; $(tail -1 "$OUT/p2-compare.out"); $(tail -1 "$OUT/p2-account.out"); P5A $p5a"

# ------------------------------------------------------------------ P3
watch_start "$OUT/p3-watch" P3 "$TARGET"
NW18_SCRATCH="$S/zenoh-items" TMPDIR="$S/zenoh-items/tmp" "$ROOT/tests/nw18/zenoh_items.sh" "$OUT/p3" > "$OUT/p3.out" 2>&1
watch_stop "$OUT/p3-watch"
"$ROOT/tests/nw18/regression.sh" compare "$BASE/B/summary.txt" "$OUT/p3/summary.txt" > "$OUT/p3-compare.out" 2>&1
p3cmp=$?
python3 -I "$HERE/account.py" judge "$OUT/p3-watch/nodes.jsonl" "$(pins_of P3)" --mode pins > "$OUT/p3-account.out" 2>&1
p3acc=$?
verdict P3 "$([ $p3cmp = 0 ] && [ $p3acc = 0 ] && echo PASS || echo FAIL)" "$(tail -1 "$OUT/p3-compare.out"); $(tail -1 "$OUT/p3-account.out")"

# ------------------------------------------------------------------ P4
watch_start "$OUT/p4-watch" P4 "$S/matrix/bin" "$TARGET"
NW18_SCRATCH="$S/matrix" NW18_TS_COPY="$S/matrix/repos/json-editor-detune" TMPDIR="$S/matrix/tmp" \
    "$ROOT/tests/nw18/matrix.sh" "$OUT/p4" bridge tcp zenoh p3b > "$OUT/p4.out" 2>&1
p4m=$?
watch_stop "$OUT/p4-watch"
rows=0
while read -r _ row st _rest; do
    case "$st" in pass|n/a) ;; *) continue ;; esac
    got="$(grep -E "^MATRIX $row " "$OUT/p4/matrix.txt" | awk '{print $3}' | head -1)"
    [ "$got" = "$st" ] || { echo "row $row: base $st, H ${got:-absent}" >> "$OUT/p4-rows.out"; rows=$((rows + 1)); }
done < <(grep '^MATRIX ' "$BASE/M/matrix.txt")
python3 -I "$HERE/account.py" judge "$OUT/p4-watch/nodes.jsonl" "$(pins_of P4)" --mode pins > "$OUT/p4-account.out" 2>&1
p4acc=$?
NW20_SCRATCH="$S/matrix-default" "$HERE/matrix_default.sh" "$OUT/p4d" > "$OUT/p4d.out" 2>&1
p4d=$?
verdict P4 "$([ $p4m = 0 ] && [ $rows = 0 ] && [ $p4acc = 0 ] && [ $p4d = 0 ] && echo PASS || echo FAIL)" \
    "matrix exit $p4m ($(tail -1 "$OUT/p4.out")); rows of M not as there $rows; $(tail -1 "$OUT/p4-account.out"); $(tail -1 "$OUT/p4d.out")"

# ------------------------------------------------------------------ P5
python3 -I "$HERE/arachne.py" "$OUT/p5" > "$OUT/p5.out" 2>&1
verdict P5 "$([ $? = 0 ] && echo PASS || echo FAIL)" "$(tail -1 "$OUT/p5.out")"

bad="$(grep -vc ' PASS ' "$V")"
echo "NW.20 ORACLE (P1 to P5): $([ "$bad" = 0 ] && echo PASS || echo "FAIL ($bad points)")"
[ "$bad" = 0 ]
