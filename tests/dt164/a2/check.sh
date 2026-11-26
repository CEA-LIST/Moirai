#!/bin/bash
# DT.164a2's oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a2.md), piece P2
# of the DT.164a port (vault spec/items/DT.164a-port-design.md, section 4).
# From this worktree, every step run once:
#   S1..S5 EC.M2's in-process commands, as moirai-interp/tests/ecm2/check.sh
#          writes them (they also build and run this item's moirai-protocol tests);
#   G1 G2  moirai-governance's library checks, default features and
#          --no-default-features, --offline --locked;
#   G3     no stub: the todo!/unimplemented! count in moirai-protocol/src is the
#          spec commit's (8, all model-store's own) and moirai-governance/src has
#          none and no test-only code (its tests are P3's);
#   E1     EC.03's differential, moirai-interp/tests/ec03/run.sh, exit 0.
# The S1..S5 names must equal names.txt (beside this file) line for line, as
# EC.M2's check compares them, and every command must exit 0. Exit 0 when all
# hold, 1 otherwise.
#
#   [DT164A2_SCRATCH=<dir>] tests/dt164/a2/check.sh
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
# Builds only: no debug info, so the scratch targets stay small.
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
SCRATCH=${DT164A2_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/DT.164a2}
OUT=$SCRATCH/check
LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock

P() { (cd "$REPO" && CARGO_TARGET_DIR=$SCRATCH/target CARGO_BUILD_JOBS=2 \
    flock -w 3000 "$LOCK" nice -n 10 cargo "$@"); }
# Test binaries are only needed until their step's log is written.
prune() { find "$SCRATCH/target/debug/deps" -maxdepth 1 -type f -executable ! -name '*.*' -delete 2>/dev/null; true; }

# `<suite> <target> :: <name> <ok|FAILED|ignored>`, as moirai-interp/tests/ecm2/check.sh prints them.
names_of() { # suite log
    awk -v s="$1" '/^ *Running .*\(.*\/deps\/[^)]*\)$/{b=$NF; sub(/^\(.*\/deps\//,"",b); sub(/\)$/,"",b); sub(/-[0-9a-f]+$/,"",b); t=b}
        /^test .* \.\.\. /{o=$NF; if ($0 ~ /\.\.\. ignored/) o="ignored"; print s" "t" :: "$2" "o}' "$2"
}

rm -rf "$OUT" && mkdir -p "$OUT"
status=0
step() { # id command...
    local id=$1; shift
    "$@" >"$OUT/$id.log" 2>&1
    local code=$?
    echo "$id exit $code"
    [ "$code" = 0 ] || status=1
}
T="test -j 2 --offline --no-fail-fast"
step S1 P $T -p moirai-crdt -p moirai-protocol -p moirai-macros -p moirai-fuzz; prune
step S2 P $T -p moirai-protocol --features test_utils,serde; prune
step S3 P $T -p moirai-semantics -p moirai-interp; prune
step S4 P $T -p moirai-interp --features fuzz; prune
step S5 P $T -p moirai-interp --features sink; prune
step G1 P check -j 2 --offline --locked -p moirai-governance --lib
step G2 P check -j 2 --offline --locked -p moirai-governance --lib --no-default-features
stubs() {
    local protocol governance tests
    protocol=$(grep -rEc 'todo!|unimplemented!' "$REPO/moirai-protocol/src" | awk -F: '{n+=$NF} END {print n+0}')
    governance=$(grep -rEc 'todo!|unimplemented!' "$REPO/moirai-governance/src" 2>/dev/null | awk -F: '{n+=$NF} END {print n+0}')
    tests=$(grep -rEc 'cfg\((all\()?test' "$REPO/moirai-governance/src" 2>/dev/null | awk -F: '{n+=$NF} END {print n+0}')
    echo "todo/unimplemented: moirai-protocol/src $protocol (8 expected), moirai-governance/src $governance; test-only items in moirai-governance/src: $tests"
    [ -d "$REPO/moirai-governance/src" ] && [ "$protocol" = 8 ] && [ "$governance" = 0 ] && [ "$tests" = 0 ]
}
step G3 stubs
step E1 env EC03_SCRATCH="$SCRATCH/ec03" bash "$REPO/moirai-interp/tests/ec03/run.sh"

for s in S1 S2 S3 S4 S5; do names_of "$s" "$OUT/$s.log"; done | sort >"$OUT/names.txt"
if diff "$HERE/names.txt" "$OUT/names.txt" >"$OUT/names.diff"; then
    echo "names: $(wc -l <"$OUT/names.txt") equal to names.txt"
else
    echo "names: FAIL, $(grep -c '^<' "$OUT/names.diff") expected lines missing or changed, $(grep -c '^>' "$OUT/names.diff") observed lines not expected (< expected, > observed; first 60):"
    grep '^[<>]' "$OUT/names.diff" | head -60
    status=1
fi
grep -h 'todo/unimplemented' "$OUT/G3.log"
tail -n 3 "$OUT/E1.log"
[ "$status" = 0 ] && echo PASS || echo FAIL
exit $status
