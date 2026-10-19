#!/usr/bin/env bash
# DT.53 oracle, the moirai-detune half: claims 1 and 2. Spec:
# cea-cdrt-knowledge/spec/items/DT.53.md (full lane). The claim, the prediction
# and the control arms live there, not here.
#
#   tests/dt53/oracle.sh
#
# B: build model_node (moirai-interp's example, feature network) and the two
# test targets, all with --locked. RUN: moirai-governance's dt53_seed_hex
# (2 tests: the decoded bytes on the stack and on the heap) and moirai-interp's
# dt53_seed_l2 (9 tests: six model_node starts for claim 1, three under the
# LD_PRELOAD probe for claim 2), each once with --test-threads=1 --nocapture,
# never retried.
# A target passes only when libtest's own summary line says ok with exactly its
# registered count passed and none failed.
#
# Exit 0: both targets pass. Exit 1: a test failed. Exit 2: a build failed or a
# tool is missing; nothing judged.
#
# Every cargo call takes the shared cargo lock (flock) unless the caller says
# it holds it already (DT53_HOLDS_CARGO_LOCK=1), and runs nice -n 10 with -j 2.
#
# Knobs (for the control arms in the spec, never for a counted run):
#   DT53_ROOT        the moirai-detune tree under test (default: the workspace holding this script)
#   CARGO_TARGET_DIR the target directory (default: DT53_ROOT/target)
#   DT53_LOGDIR      where the output goes (default under the item's scratch directory)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT53_ROOT:-$(cd "$HERE/../.." && pwd)}"
LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
RUN_ID="$(date +%Y%m%dT%H%M%S)-$$"
LOGDIR="${DT53_LOGDIR:-/volatile/home/vp242103/.cache/cea-crdt-scratch/DT.53/oracle/run-$RUN_ID}"
mkdir -p "$LOGDIR"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT/target}"
export CARGO_BUILD_JOBS=2

# Registered test counts per target.
GOV_TESTS=2
INTERP_TESTS=9

for tool in cargo cc flock; do
    command -v "$tool" >/dev/null 2>&1 || { echo "PRECONDITION NOT MET: $tool is not on PATH"; echo "DT.53 MOIRAI ORACLE: not judged (exit 2)"; exit 2; }
done

cargo_locked() { # args...
    if [ "${DT53_HOLDS_CARGO_LOCK:-0}" = 1 ]; then
        (cd "$ROOT" && nice -n 10 cargo "$@")
    else
        (cd "$ROOT" && flock "$LOCK" nice -n 10 cargo "$@")
    fi
}

printf 'DT.53 moirai oracle run %s on %s (HEAD %s), target %s, logs %s\n' "$RUN_ID" "$ROOT" \
    "$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo none)" "$CARGO_TARGET_DIR" "$LOGDIR"

# B
build() { # name, cargo args...
    local name=$1
    shift
    if ! cargo_locked "$@" > "$LOGDIR/build-$name.log" 2>&1; then
        echo "BUILD FAILED $name: $(grep -m3 '^error' "$LOGDIR/build-$name.log" | tr '\n' ' ' | head -c 600)"
        echo "DT.53 MOIRAI ORACLE: not judged (exit 2); logs in $LOGDIR"
        exit 2
    fi
    echo "BUILD ok $name"
}
build model_node build -j 2 --locked -p moirai-interp --features network --example model_node
build dt53_seed_hex test -j 2 --locked -p moirai-governance --test dt53_seed_hex --no-run
build dt53_seed_l2 test -j 2 --locked -p moirai-interp --features network --test dt53_seed_l2 --no-run

# RUN
FAILS=0
run_target() { # name, registered count, cargo args...
    local name=$1 want=$2 out summary
    shift 2
    out="$LOGDIR/run-$name.log"
    cargo_locked "$@" > "$out" 2>&1
    local rc=$?
    grep -oE 'DT\.53 (CHECK|HARNESS ERROR) .*' "$out" | cut -c1-700 | sed 's/^/  /'
    summary="$(grep -E '^test result: ' "$out" | tail -1)"
    if [ "$rc" -eq 0 ] && printf '%s' "$summary" | grep -qE "^test result: ok\. $want passed; 0 failed"; then
        echo "PASS $name: $summary"
    else
        FAILS=$((FAILS + 1))
        echo "FAIL $name (exit $rc, $want registered): ${summary:-no libtest summary}"
        awk '/^failures:$/ {list = 1; next} /^test result:/ {list = 0} list && /^    [a-z0-9_]+$/ {print "  failed: " $1}' "$out" | sort -u
    fi
}
run_target dt53_seed_hex "$GOV_TESTS" test -j 2 --locked -p moirai-governance --test dt53_seed_hex -- --test-threads=1 --nocapture
run_target dt53_seed_l2 "$INTERP_TESTS" test -j 2 --locked -p moirai-interp --features network --test dt53_seed_l2 -- --test-threads=1 --nocapture

if [ "$FAILS" -eq 0 ]; then
    echo "DT.53 MOIRAI ORACLE: PASS ($((GOV_TESTS + INTERP_TESTS)) tests)"
    exit 0
fi
echo "DT.53 MOIRAI ORACLE: FAIL ($FAILS of 2 targets failed; logs in $LOGDIR)"
exit 1
