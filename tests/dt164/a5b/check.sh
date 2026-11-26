#!/bin/bash
# DT.164a5b's oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a5b.md), piece P5b of the
# DT.164a port (vault spec/items/DT.164a-port-design.md, section 4 row P5b): a governed
# donor signs and a governed joiner verifies a state transfer before install exactly as
# at 388715b, on model-store's snapshot shape plus the admission mask (H15 as Cam ruled).
# From this worktree, every step once:
#   B1     EC.M2's B2 command, --locked: moirai-interp with network, every target, the
#          model_node example included (P's own suites build it);
#   T1 T2  388715b's network tests of P5b (and dt13_node's DT.18 hand-over, deferred by
#          DT.164a5a), default features and --no-default-features, under nodes.lock;
#          their names and outcomes must equal names.txt (388715b's own runs of the
#          same targets);
#   S7     EC.M2's S7 command gives exactly the S7 lines of
#          moirai-interp/tests/ecm2/names.txt (176): P's ec03c_refusal names among them;
#   S16    si16_rebased_joiner, EC.M2's S6 flags: exactly its 4 S6 lines of that file;
#   R1     (mode "all" only) DT.164a5a's tests/dt164/a5a/check.sh all, exit 0 (it runs
#          DT.164a4's run.sh and DT.164a3's check.sh all as its own R1 and R2).
# Exit 0 when all hold, 1 otherwise.
#
#   [DT164A5B_SCRATCH=<dir>] tests/dt164/a5b/check.sh [all|oracle]
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
MODE=${1:-all}
SCRATCH=${DT164A5B_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/DT.164a5b}
OUT=$SCRATCH/out
LOCKS=/volatile/home/vp242103/.cache/cea-crdt-scratch

P() { (cd "$REPO" && CARGO_TARGET_DIR=$SCRATCH/target CARGO_BUILD_JOBS=2 \
    flock -w 3000 "$LOCKS/cargo.lock" nice -n 10 cargo "$@"); }
# Node runs: nodes.lock inside cargo.lock.
N() { (cd "$REPO" && CARGO_TARGET_DIR=$SCRATCH/target CARGO_BUILD_JOBS=2 \
    flock -w 3000 "$LOCKS/cargo.lock" flock -w 3600 "$LOCKS/nodes.lock" nice -n 10 cargo "$@"); }

# `<mode> <target> :: <name> <ok|FAILED|ignored>`; <target> is the test binary without its hash.
names_of() { # mode log
    awk -v s="$1" '/^ *Running .*\(.*\/deps\/[^)]*\)$/{b=$NF; sub(/^\(.*\/deps\//,"",b); sub(/\)$/,"",b); sub(/-[0-9a-f]+$/,"",b); t=b}
        /^test .* \.\.\. /{o=$NF; if ($0 ~ /\.\.\. ignored/) o="ignored"; print s" "t" :: "$2" "o}' "$2"
}

free=$(df --output=avail -BG /volatile | tail -1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "DISK: ${free}G free on /volatile, under the 31G stop"; exit 1; }

rm -rf "$OUT" && mkdir -p "$OUT"
status=0
report() { # id code detail
    echo "$1 $([ "$2" = 0 ] && echo PASS || echo FAIL)${3:+ $3}"
    [ "$2" = 0 ] || status=1
}

P build -j 2 --offline --locked -p moirai-interp --features network --all-targets >"$OUT/B1.log" 2>&1; b1=$?
report B1 "$b1" "EC.M2's B2 build, model_node example included, exit $b1"
[ "$b1" = 0 ] || grep -m 8 -E '^error(\[|:)|^ *--> ' "$OUT/B1.log"

DEFAULT="dt13_node dt13_transfer dt18_destination dt18_refuted_counter dt20_bytes dt20_content dt20_nonce dt20_ungoverned dt20_vector"
LITE="dt18_destination dt18_refuted_counter"
a1=(); for t in $DEFAULT; do a1+=(--test "$t"); done
a2=(); for t in $LITE; do a2+=(--test "$t"); done
T="test -j 2 --offline --locked --no-fail-fast -p moirai-network"
N $T "${a1[@]}" >"$OUT/T1.log" 2>&1; t1=$?
N $T --no-default-features "${a2[@]}" >"$OUT/T2.log" 2>&1; t2=$?
{ names_of default "$OUT/T1.log"; names_of lite "$OUT/T2.log"; } | sort >"$OUT/names.txt"
if diff "$HERE/names.txt" "$OUT/names.txt" >"$OUT/names.diff"; then d=0; else d=1; fi
report T1 "$t1" "exit $t1"
report T2 "$t2" "exit $t2"
report NAMES "$d" "$(wc -l <"$OUT/names.txt") observed, $(wc -l <"$HERE/names.txt") registered; $(grep -c '^<' "$OUT/names.diff") registered lines missing or changed, $(grep -c '^>' "$OUT/names.diff") observed lines not registered"
[ "$d" = 0 ] || grep '^[<>]' "$OUT/names.diff" | head -60
[ "$t1" = 0 ] || grep -m 16 -E '^error(\[|:)|^ *--> |panicked at|CHECK .* FAIL|HARNESS ERROR' "$OUT/T1.log"

NET="layering nw15_choice_zenoh nw15_contract_direct nw15_contract_zenoh nw15_default_tcp nw15_nodes_tcp nw15_nodes_zenoh nw15_zenoh_config nw15_zenoh_transport nw16a_paused_broadcast_l2 nw16a_presence_l2 nw16a_wait_before_close_l1 nw16d_publisher_qos_l2 nw16d_publisher_source_l0 nw16e_region_config_l1 nw19_default_l1 nw19_default_zenoh nw27_decode ec03c_refusal ec03c2b_inline"
a7=(--lib); for t in $NET; do a7+=(--test "$t"); done
N test -j 2 --offline --no-fail-fast -p moirai-network "${a7[@]}" >"$OUT/S7.log" 2>&1; s7=$?
names_of S7 "$OUT/S7.log" | sort >"$OUT/S7.names"
grep '^S7 ' "$REPO/moirai-interp/tests/ecm2/names.txt" | sort >"$OUT/S7.expect"
diff "$OUT/S7.expect" "$OUT/S7.names" >"$OUT/S7.diff"; s7d=$?
[ "$s7" = 0 ] && [ "$s7d" = 0 ]; report S7 "$?" "exit $s7; $(wc -l <"$OUT/S7.names") names against $(wc -l <"$OUT/S7.expect") of EC.M2's names.txt"
[ "$s7d" = 0 ] || grep '^[<>]' "$OUT/S7.diff" | head -20

N test -j 2 --offline --no-fail-fast -p moirai-interp --features network --test si16_rebased_joiner >"$OUT/S16.log" 2>&1; s16=$?
names_of S6 "$OUT/S16.log" | sort >"$OUT/S16.names"
grep '^S6 si16_rebased_joiner ' "$REPO/moirai-interp/tests/ecm2/names.txt" | sort >"$OUT/S16.expect"
diff "$OUT/S16.expect" "$OUT/S16.names" >"$OUT/S16.diff"; s16d=$?
[ "$s16" = 0 ] && [ "$s16d" = 0 ]; report S16 "$?" "exit $s16; $(wc -l <"$OUT/S16.names") names against $(wc -l <"$OUT/S16.expect") of EC.M2's names.txt"
[ "$s16d" = 0 ] || grep '^[<>]' "$OUT/S16.diff"

if [ "$MODE" = all ]; then
    DT164A5A_SCRATCH="$SCRATCH" bash "$REPO/tests/dt164/a5a/check.sh" all >"$OUT/R1.log" 2>&1
    r1=$?; report R1 "$r1" "DT.164a5a check.sh all exit $r1: $(grep -E '^(B0|B1|T1|T2|NAMES|SURF|DEF|S7|R1|R2) ' "$OUT/R1.log" | tr '\n' ';')"
fi

[ "$status" = 0 ] && echo "DT.164a5b PASS" || echo "DT.164a5b FAIL"
exit $status
