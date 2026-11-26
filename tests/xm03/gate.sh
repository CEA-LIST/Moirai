#!/usr/bin/env bash
# XM.03's gate (spec: cea-cdrt-knowledge/spec/items/XM.03.md), every step once:
#   G1 the fixtures under moirai-interp/tests/fixtures/xm03 match their SHA256SUMS;
#   G2 the oracle, cargo test -p moirai-interp --test xm03_read_xmi: 9 passed, 0 failed;
#   G3 XM.02's oracle, --test xm02_read_xmi: 6 passed, 0 failed;
#   G4 no Cargo.toml and no Cargo.lock changed since <spec commit>;
#   G5 rustfmt --check (edition 2024) on every changed .rs file;
#   G6 cargo clippy -p moirai-interp --lib: exit 0, no warning located in a changed file;
#   G7 the change set since <spec commit> (commits and worktree) is moirai-interp/src/xmi.rs only;
#   G8 tests/xm03/regression.sh at HEAD against the baseline (about an hour).
# With --fresh <n> (n >= 10), first F: n fresh sequences per model (half concurrent),
# seeds from the clock and logged in <out>/fresh/seeds.txt, played by regen.sh into
# <out>/fresh and replayed by the oracle there (XM03_DIR); 9 passed, 0 failed.
# One line per step, then "XM03 GATE: PASS" (exit 0) or "XM03 GATE: FAIL" (exit 1); 75 for disk.
#
#   tests/xm03/gate.sh <out> <spec commit> [--fresh <n>] [<baseline out>]
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
LANE=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${1:?the output folder}
SPEC=${2:?the spec commit}
shift 2
FRESH=
if [ "${1:-}" = --fresh ]; then FRESH=${2:?the number of fresh sequences}; shift 2; fi
SCR=$HOME/.cache/cea-crdt-scratch
BASE=${1:-$SCR/XM.03/base}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$SCR/XM.03/reg/target}
cargo_() { (cd "$LANE" && flock "$SCR/cargo.lock" nice -n 10 cargo "$@"); }
fail=0
step() { echo "$1 $2"; [ "$2" = ok ] || fail=1; }
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
[ "$(df --output=avail -BG /volatile | tail -1 | tr -dc 0-9)" -gt 31 ] || { echo "DISK: 31 GB or less free"; exit 75; }
oracle() { grep -q '^test result: ok. 9 passed; 0 failed' "$1"; }

if [ -n "$FRESH" ]; then
    [ "$FRESH" -ge 10 ] || { echo "F needs 10 or more sequences per model"; exit 2; }
    mkdir -p "$OUT/fresh"
    base=$(date +%s%N)
    {
        echo "# XM.03 fresh seeds, $(date -Iseconds), base $base"
        for model in json shapes bt kitchen classdiagram enumkey; do
            for k in $(seq 1 "$FRESH"); do
                mode=conc; [ $((k % 2)) = 0 ] && mode=seq
                echo "$model $(( (base / 1000 + RANDOM * 65536 + RANDOM + k * 7919) % 9000000000000000000 )) $mode"
            done
        done
        echo "enumkey 0 fixed"
    } >"$OUT/fresh/seeds.txt"
    cat "$OUT/fresh/seeds.txt"
    "$LANE/moirai-interp/tests/fixtures/xm03/regen.sh" "$OUT/fresh/seeds.txt" "$OUT/fresh" >"$OUT/F-regen.log" 2>&1 &&
        XM03_DIR="$OUT/fresh" XM03_MIN="$FRESH" cargo_ test -j 2 --offline -p moirai-interp --test xm03_read_xmi >"$OUT/F.log" 2>&1
    oracle "$OUT/F.log" && step F ok || step F FAIL
fi

(cd "$LANE/moirai-interp/tests/fixtures/xm03" && sha256sum -c --quiet SHA256SUMS) >"$OUT/G1.log" 2>&1
[ $? = 0 ] && step G1 ok || step G1 FAIL

cargo_ test -j 2 --offline -p moirai-interp --test xm03_read_xmi >"$OUT/G2.log" 2>&1
oracle "$OUT/G2.log" && step G2 ok || step G2 FAIL

cargo_ test -j 2 --offline -p moirai-interp --test xm02_read_xmi >"$OUT/G3.log" 2>&1
grep -q '^test result: ok. 6 passed; 0 failed' "$OUT/G3.log" && step G3 ok || step G3 FAIL

changed=$( (git -C "$LANE" diff --name-only "$SPEC"..HEAD; git -C "$LANE" status --porcelain | cut -c4-) | sort -u)
printf '%s\n' "$changed" >"$OUT/changed.txt"

printf '%s\n' "$changed" | grep -E '(^|/)Cargo\.(toml|lock)$' >"$OUT/G4.log"
[ -s "$OUT/G4.log" ] && step G4 FAIL || step G4 ok

rs=$(printf '%s\n' "$changed" | grep '\.rs$')
if [ -n "$rs" ]; then (cd "$LANE" && rustfmt --edition 2024 --check $rs) >"$OUT/G5.log" 2>&1; else true; fi
[ $? = 0 ] && step G5 ok || step G5 FAIL

cargo_ clippy -j 2 --offline -p moirai-interp --lib >"$OUT/G6.log" 2>&1
clippy_rc=$?
hits=0
for f in $rs; do grep -q -- "--> $f:" "$OUT/G6.log" && hits=1; done
[ $clippy_rc = 0 ] && [ $hits = 0 ] && step G6 ok || step G6 FAIL

printf '%s\n' "$changed" | grep . | grep -vxE 'moirai-interp/src/xmi\.rs' >"$OUT/G7.log"
[ -s "$OUT/G7.log" ] && step G7 FAIL || step G7 ok

"$LANE/tests/xm03/regression.sh" "$OUT/G8" HEAD "$BASE" >"$OUT/G8.log" 2>&1
rc=$?
[ $rc = 75 ] && { cat "$OUT/G8.log"; echo "DISK: stopped in G8"; exit 75; }
[ $rc = 0 ] && step G8 ok || step G8 FAIL

[ $fail = 0 ] && { echo "XM03 GATE: PASS"; exit 0; }
echo "XM03 GATE: FAIL"
exit 1
