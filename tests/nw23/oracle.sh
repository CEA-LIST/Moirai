#!/usr/bin/env bash
# NW.23's oracle (vault spec/items/NW.23.md, section 4): zenoh 1.10.1 carried with upstream
# PR #2779 (commit 646f2d1b730e) and nothing else, and no start stall S in its place.
#
#   tests/nw23/oracle.sh <out-dir>
#
# Three parts, always all three, in this order:
#   1. tests/nw23/structural.sh <out>/structural   S1 to S8 (cargo metadata and cargo tree only)
#   2. tests/nw23/build.sh <out>/pins              the candidate's model_node, moirai-router and
#                                                  witness probe from HEAD; B1, B2
#   3. tests/nw23/load.sh <out>/load <out>/pins    THE LOAD STEP, alone on the machine: CONTROL
#                                                  2,400, CAND16 4,800 and CAND9 5,400 starts
# Exit 0 only when every part passes; otherwise 1 when any part fails, else 2 when a part refused
# to run, else 4 when the load step was inconclusive, else 3 when its control did not qualify.
set -uo pipefail
export LC_ALL=C
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT="${1:?out dir}"
mkdir -p "$OUT"
"$HERE/structural.sh" "$OUT/structural"; s=$?
"$HERE/build.sh" "$OUT/pins"; b=$?
if [ "$b" -eq 2 ]; then echo "NW.23 LOAD: not run, the build failed"; l=2
else "$HERE/load.sh" "$OUT/load" "$OUT/pins"; l=$?; fi
echo "NW.23 ORACLE: structural exit $s, build exit $b, load exit $l"
for want in 1 2 4 3; do
    for got in "$s" "$b" "$l"; do [ "$got" -eq "$want" ] && exit "$want"; done
done
exit 0
