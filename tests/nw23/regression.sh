#!/usr/bin/env bash
# NW.23, the regression (vault spec/items/NW.23.md, section 6). Three parts, each once, in order:
#   R1  NW.18's P1, the workspace tests that ran green at NW.18 on the TCP default:
#       tests/nw18/regression.sh run <out>/r1   (model_node, gov tools, DT.16/03/14/21/53 oracles,
#       moirai-interp's lib and manifest targets, moirai-crdt, moirai-governance, the frozen
#       json-editor-detune copy's tsc, oxlint, unit and e2e against a live pair of the pinned node)
#   R2  the Zenoh suites that need no Docker: tests/nw23/zenoh_suites.sh <out>/r2
#   R3  NW.18's P3 and P3b, every registered Detune network scenario on TCP and on Zenoh and the
#       governance checks on both: tests/nw18/matrix.sh <out>/r3 bridge tcp zenoh p3b
# NW.18's static.sh (P0, P4) is not run: P0 pins NW.18's own change set and fails on any later
# commit by design; NW.18's P5 and the two container steps of its P2 need Docker and are deferred
# to NW.20.
#
#   tests/nw23/regression.sh run <out-dir>
#   tests/nw23/regression.sh compare <base-dir> <run-dir>    exit 0 iff no part newly fails anything
#
# Scratch (the NW.18 drivers' NW18_SCRATCH: pinned model_node, the frozen TypeScript clone, tmp)
# lives under NW23_SCRATCH (default /volatile/home/vp242103/.cache/cea-crdt-scratch/NW.23).
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
MODE="${1:-}"
S="${NW23_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/NW.23}"

if [ "$MODE" = compare ]; then
    base="${2:?base dir}" run="${3:?run dir}" bad=0
    for part in r1 r2 r3; do
        out="$("$ROOT/tests/nw18/regression.sh" compare "$base/$part/summary.txt" "$run/$part/summary.txt")"
        rc=$?
        printf '%s\n' "$out" | sed "s/^/[$part] /"
        [ "$rc" -eq 0 ] || bad=$((bad + 1))
    done
    # R3's rows (matrix.txt): a row that was pass or n/a in the base must be so in the run.
    rows=0
    while read -r _ row st _rest; do
        case "$st" in pass|n/a) ;; *) continue ;; esac
        got="$(grep -E "^MATRIX $row " "$run/r3/matrix.txt" 2>/dev/null | awk '{print $3}' | head -1)"
        if [ "$got" != "$st" ]; then
            echo "[r3] NEW FAILURE row $row: base $st, run ${got:-absent}: $(grep -E "^MATRIX $row " "$run/r3/matrix.txt" 2>/dev/null | cut -c1-200)"
            rows=$((rows + 1))
        fi
    done < <(grep '^MATRIX ' "$base/r3/matrix.txt" 2>/dev/null)
    echo "[r3] MATRIX COMPARE: $rows rows newly not as in the base ($(grep -c '^MATRIX ' "$base/r3/matrix.txt" 2>/dev/null) base rows)"
    [ "$rows" -eq 0 ] || bad=$((bad + 1))
    echo "NW.23 REGRESSION COMPARE: $bad parts with a new failure"
    [ "$bad" -eq 0 ]
    exit $?
fi
[ "$MODE" = run ] || { echo "usage: $0 run <out-dir> | compare <base-dir> <run-dir>"; exit 2; }
OUT="${2:?out-dir}"
mkdir -p "$OUT" "$S/nw18/tmp"
export NW18_SCRATCH="$S/nw18" TMPDIR="$S/nw18/tmp"
printf 'HEAD %s\nSTATUS %s changed paths\nSTART %s\n' "$(git -C "$ROOT" rev-parse HEAD)" \
    "$(git -C "$ROOT" status --porcelain | wc -l)" "$(date -Is)" > "$OUT/heads.txt"
"$ROOT/tests/nw18/regression.sh" run "$OUT/r1" > "$OUT/r1.out" 2>&1
echo "R1 exit $? $(tail -1 "$OUT/r1.out")" | tee -a "$OUT/parts.txt"
"$HERE/zenoh_suites.sh" "$OUT/r2" > "$OUT/r2.out" 2>&1
echo "R2 exit $? $(tail -1 "$OUT/r2.out")" | tee -a "$OUT/parts.txt"
"$ROOT/tests/nw18/matrix.sh" "$OUT/r3" bridge tcp zenoh p3b > "$OUT/r3.out" 2>&1
echo "R3 exit $? $(tail -1 "$OUT/r3.out")" | tee -a "$OUT/parts.txt"
echo "END $(date -Is)" >> "$OUT/heads.txt"
git -C "$ROOT" status --porcelain > "$OUT/status-after.txt"
echo "NW.23 REGRESSION RUN: done; parts $(tr '\n' ';' < "$OUT/parts.txt")"
