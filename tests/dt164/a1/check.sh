#!/bin/bash
# DT.164a1's oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a1.md), piece P1
# of the DT.164a port (vault spec/items/DT.164a-port-design.md, section 4).
# From this worktree, every step run once:
#   A0     moirai-protocol has no log_id module (hook H1: the log is its text);
#   B0..B2 cargo check -p moirai-protocol with default features, with serde, and
#          with serde,test_utils, each exit 0;
#   T1     the protocol's lib and integration tests under serde,test_utils;
#   T2     moirai-network's dt11_wire (the relocated wire half of dt11, T-D2).
# Every line of names.txt (beside this file) must be observed as written, every
# observed test must be ok, and every command must exit 0. Names observed and
# not listed are printed, not judged. Exit 0 when all hold, 1 otherwise.
#
#   [DT164A1_SCRATCH=<dir>] tests/dt164/a1/check.sh
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
# Builds only: no debug info, so the scratch target stays small.
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
SCRATCH=${DT164A1_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/DT.164a1}
OUT=$SCRATCH/check
LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock

P() { (cd "$REPO" && CARGO_TARGET_DIR=$SCRATCH/target \
    flock -w 3000 "$LOCK" nice -n 10 cargo "$@"); }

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
step A0 bash -c "! grep -qE '^pub mod log_id' '$REPO/moirai-protocol/src/lib.rs'"
step B0 P check -j 2 --offline --locked -p moirai-protocol
step B1 P check -j 2 --offline --locked -p moirai-protocol --features serde
step B2 P check -j 2 --offline --locked -p moirai-protocol --features serde,test_utils
step T1 P test -j 2 --offline --locked --no-fail-fast -p moirai-protocol --features serde,test_utils --lib --tests
step T2 P test -j 2 --offline --locked --no-fail-fast -p moirai-network --no-default-features --test dt11_wire

for s in T1 T2; do names_of "$s" "$OUT/$s.log"; done | sort >"$OUT/names.txt"
sort "$HERE/names.txt" >"$OUT/expected.txt"
comm -23 "$OUT/expected.txt" "$OUT/names.txt" >"$OUT/missing.txt"
comm -13 "$OUT/expected.txt" "$OUT/names.txt" >"$OUT/unlisted.txt"
grep -v ' ok$' "$OUT/names.txt" >"$OUT/not-ok.txt"
echo "names: $(wc -l <"$OUT/names.txt") observed, $(wc -l <"$OUT/expected.txt") expected, $(wc -l <"$OUT/missing.txt") expected and not observed ok, $(wc -l <"$OUT/not-ok.txt") observed and not ok, $(wc -l <"$OUT/unlisted.txt") unlisted"
if [ -s "$OUT/missing.txt" ] || [ -s "$OUT/not-ok.txt" ]; then
    echo "missing (first 60):"; head -60 "$OUT/missing.txt"
    echo "not ok:"; cat "$OUT/not-ok.txt"
    status=1
fi
[ -s "$OUT/unlisted.txt" ] && { echo "unlisted (reported, not judged):"; cat "$OUT/unlisted.txt"; }
[ "$status" = 0 ] && echo PASS || echo FAIL
exit $status
