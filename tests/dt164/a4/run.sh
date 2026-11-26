#!/bin/bash
# DT.164a4's oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a4.md), piece P4 of the
# DT.164a port (vault spec/items/DT.164a-port-design.md, section 3.4, layer L2): the
# governed-replica traces of 388715b (R) and of this tree (A), compared line by line.
#
# Records the seeded schedules on R (a git archive of repos/moirai-detune at 388715b,
# with this oracle's files and trace_side_388715b.rs in place of trace_side.rs),
# replays them on R twice and on this worktree once, and compares.
#   R0  the archive builds and the recorder writes the schedules;
#   R1  the schedules are the registered ones (schedules.sha256);
#   R2  R replays its own schedules; R3 two R replays are identical;
#   R4  R's trace holds every case the claim names (counts printed);
#   C1  A's trace equals R's.
# Exit 0: C1 holds. Exit 1: A's replay did not run, or a line differs (the first
# difference is printed). Exit 2: the instrument failed R0 to R4 or the disk check,
# so nothing was compared.
#
#   [DT164A4_SCRATCH=<dir>] [DT164A4_TARGET=<dir>] tests/dt164/a4/run.sh
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
SCRATCH=${DT164A4_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/DT.164a4}
TARGET=${DT164A4_TARGET:-$SCRATCH/target}
REF_REPO=${DT164A4_REF_REPO:-$REPO/../../../moirai-detune}
REF=$SCRATCH/ref
OUT=$SCRATCH/run
LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
R=388715b
TEST="test -j 2 --offline --locked -p moirai-governance --test dt164_trace"

cargo_in() { # dir target args...
    local dir=$1 target=$2
    shift 2
    (cd "$dir" && CARGO_TARGET_DIR=$target CARGO_BUILD_JOBS=2 \
        flock -w 3000 "$LOCK" nice -n 10 cargo "$@")
}

free=$(df --output=avail -BG /volatile | tail -1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "DISK: ${free}G free on /volatile, under the 31G stop"; exit 2; }

if [ ! -f "$REF/.dt164a4-$R" ]; then
    rm -rf "$REF" && mkdir -p "$REF"
    git -C "$REF_REPO" archive "$R" | tar -x -C "$REF" || exit 2
    touch "$REF/.dt164a4-$R"
fi
G=moirai-governance/tests
mkdir -p "$REF/$G/dt164"
cp "$REPO/$G/dt164_trace.rs" "$REF/$G/dt164_trace.rs"
cp "$REPO/$G/dt164/trace_side_388715b.rs" "$REF/$G/dt164/trace_side.rs"

rm -rf "$OUT" && mkdir -p "$OUT/schedules"
export DT164_SCHEDULES=$OUT/schedules

echo "== record on $R"
cargo_in "$REF" "$SCRATCH/ref-target" $TEST -- --ignored --exact dt164_record >"$OUT/record.log" 2>&1 \
    || { echo "R0: the recorder failed"; tail -30 "$OUT/record.log"; exit 2; }
n=$(ls "$OUT"/schedules/*.jsonl 2>/dev/null | wc -l)
[ "$n" -gt 0 ] || { echo "R0: no schedule was written"; exit 2; }

sha=$(cd "$OUT/schedules" && cat $(ls *.jsonl | sort) | sha256sum | cut -d' ' -f1)
want=$(cat "$HERE/schedules.sha256" 2>/dev/null)
echo "schedules: $n files, $(cat "$OUT"/schedules/*.jsonl | wc -l) lines, sha256 $sha"
[ "$sha" = "$want" ] || { echo "R1 FAIL: registered ${want:-nothing}"; exit 2; }

echo "== replay on $R"
for i in 1 2; do
    DT164_OUT=$OUT/trace-ref$i.txt cargo_in "$REF" "$SCRATCH/ref-target" $TEST -- --ignored --exact dt164_replay \
        >"$OUT/replay-ref$i.log" 2>&1 || { echo "R2: the reference replay failed"; tail -30 "$OUT/replay-ref$i.log"; exit 2; }
done
cmp -s "$OUT/trace-ref1.txt" "$OUT/trace-ref2.txt" || { echo "R3 FAIL: two reference replays differ"; exit 2; }

# R4: the cases section 3.4 names, each present in R's own trace.
T=$OUT/trace-ref1.txt
r4=0
while IFS='|' read -r label pattern; do
    c=$(grep -cE "$pattern" "$T")
    echo "R4 $label: $c"
    [ "$c" -gt 0 ] || r4=1
done <<'CASES'
five replicas|^s[0-9]+ 0 setup nodes=([^,]+,){4}[^,]+$
three replicas|^s[0-9]+ 0 setup nodes=[^,]+,[^,]+,[^,]+$
issued signed|^s[0-9]+ [0-9]+ [^ ]+ write f1 #[0-9]+ sig=[0-9a-f]+:[0-9a-f]+ digest=[0-9a-f]{64}
issue refused|^s[0-9]+ [0-9]+ [^ ]+ write f1 #[0-9]+ refused
invite applied|gov invite_jo ok
approve applied|gov approve_jo ok
revoke applied|gov revoke_x ok
unauthorized revoke applied|gov revoke_jo_by_bob ok
refuted copy|refuted_refusals [1-9]
held|held=[1-9]
fresh join adopted|join from [^ ]+ adopt ok
join refused, holding delivered work|adopt refused delivered=[1-9]
join refused, holding held work|adopt refused delivered=[0-9]+ held=[1-9]
quiet governance apply|govquiet invite_zed ok
hold lifted by a model frame|deliver #[0-9]+ note release
mask promotion over a stable frontier|note promote
masked member's operation below the stable frontier|note h16
issue witness|issue_witness (marker|transfer)
stable frontier advanced|stable_prefix=[1-9]
absent frame|absent$
CASES
[ "$r4" = 0 ] || { echo "R4 FAIL: a named case is missing from the reference trace"; exit 2; }
echo "reference trace: $(wc -l <"$T") lines, R1 R2 R3 R4 ok"

echo "== replay on the candidate ($(git -C "$REPO" rev-parse --short HEAD))"
if ! DT164_OUT=$OUT/trace-cand.txt cargo_in "$REPO" "$TARGET" $TEST -- --ignored --exact dt164_replay \
    >"$OUT/replay-cand.log" 2>&1; then
    echo "FAIL: the candidate replay did not run"; grep -E '^error|panicked' "$OUT/replay-cand.log" | head -20; exit 1
fi
if cmp -s "$T" "$OUT/trace-cand.txt"; then
    echo "PASS: $(wc -l <"$T") trace lines equal across $n schedules"
    exit 0
fi
diff "$T" "$OUT/trace-cand.txt" >"$OUT/trace.diff"
echo "FAIL: first difference:"
grep -m2 '^[<>]' "$OUT/trace.diff"
echo "candidate lines that differ: $(grep -c '^>' "$OUT/trace.diff"); schedules with a difference: $(grep '^[<>]' "$OUT/trace.diff" | awk '{print $2}' | sort -u | tr '\n' ' ')"
exit 1
