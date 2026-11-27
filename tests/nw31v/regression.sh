#!/usr/bin/env bash
# NW.31v regression subset (vault spec/items/NW.31v.md): every test of these
# runs that passed at f17980f (base-f17980f-names.txt, made by NW31V_BASE=1 on
# f17980f) passes on HEAD by name. Prints PASS or FAIL; exit 0 only on PASS,
# 2 on a set-up error.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${NW31V_OUT:-$LOCKS/NW.31v/regression}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/NW.31v/target}
BASE=tests/nw31v/base-f17980f-names.txt
mkdir -p "$OUT" || exit 2
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
runs=(
  "-p moirai-protocol --features serde,test_utils"
  "-p moirai-crdt"
  "-p moirai-netstack-crdt"
  "-p moirai-network --lib --test ec03c_refusal --test nw27_decode"
  "-p moirai-interp --features network --test ec03b_joiners --test ec03b_host --test si16_rebased_joiner"
)
: > "$OUT/all.log"
for r in "${runs[@]}"; do
  echo "RUN $r" >> "$OUT/all.log"
  # shellcheck disable=SC2086
  flock "$LOCKS/cargo.lock" nice -n 10 cargo test -j 2 --locked --no-fail-fast $r -- --test-threads=1 >> "$OUT/all.log" 2>&1
  echo "RUN-EXIT $?" >> "$OUT/all.log"
done
bash tests/nw31o/names.sh < "$OUT/all.log" > "$OUT/names.txt"
failed=$(grep -E '^test .* \.\.\. FAILED$' "$OUT/all.log" | sort -u)
echo "ok $(wc -l < "$OUT/names.txt"), FAILED $(echo -n "$failed" | grep -c .)"
if [ "${NW31V_BASE:-}" = 1 ]; then cp "$OUT/names.txt" "$BASE"; echo "BASE written"; exit 0; fi
[ -f "$BASE" ] || { echo "SETUP: no $BASE"; exit 2; }
lost=$(comm -23 "$BASE" "$OUT/names.txt")
if [ -z "$lost" ]; then echo "PASS regression_by_name"; exit 0; fi
echo "FAIL regression_by_name: not ok: $(echo $lost | head -c 600)"; exit 1
