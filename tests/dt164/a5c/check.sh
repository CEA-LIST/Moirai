#!/bin/bash
# DT.164a5c's oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a5c.md), piece P5c of the
# DT.164a port (vault spec/items/DT.164a-port-design.md, section 4 row P5c): DT.35's history
# writer and DT.16's version producer and verifier behave on A as at 388715b. From this
# worktree, every step once:
#   B1     EC.M2's B2 command, --locked: moirai-interp with network, every target, the
#          model_node example included;
#   B2     the verify-version binary (moirai-network) and gov-mint, --locked;
#   T1     388715b's dt35_history_writer, dt16_producer and dt16_verifier on A (the dt16
#          targets moved from moirai-interp to moirai-network, spec C3); their names and
#          outcomes must equal names.txt and their CHECK lines checks.txt (388715b's own
#          runs of the same sources);
#   DEF    no test file defines a test deferred to P6 (deferred.txt): never stubbed;
#   S7     EC.M2's S7 command gives exactly the S7 lines of moirai-interp/tests/ecm2/names.txt
#          (176): P's network inline and integration names unchanged;
#   R1     (mode "all" only) DT.164a5b's tests/dt164/a5b/check.sh all, exit 0 (it runs
#          DT.164a5a's check.sh all, which runs DT.164a4's run.sh and DT.164a3's check.sh all).
# Exit 0 when all hold, 1 otherwise.
#
#   [DT164A5C_SCRATCH=<dir>] tests/dt164/a5c/check.sh [all|oracle]
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
MODE=${1:-all}
SCRATCH=${DT164A5C_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/DT.164a5c}
OUT=$SCRATCH/c5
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

rm -rf "$OUT" && mkdir -p "$OUT/scratch"
status=0
report() { # id code detail
    echo "$1 $([ "$2" = 0 ] && echo PASS || echo FAIL)${3:+ $3}"
    [ "$2" = 0 ] || status=1
}

P build -j 2 --offline --locked -p moirai-interp --features network --all-targets >"$OUT/B1.log" 2>&1; b1=$?
report B1 "$b1" "EC.M2's B2 build, model_node example included, exit $b1"
[ "$b1" = 0 ] || grep -m 8 -E '^error(\[|:)|^ *--> ' "$OUT/B1.log"

P build -j 2 --offline --locked -p moirai-network -p gov-mint --bin verify-version --bin gov-mint >"$OUT/B2.log" 2>&1; b2=$?
report B2 "$b2" "verify-version and gov-mint, exit $b2"
[ "$b2" = 0 ] || grep -m 8 -E '^error(\[|:)|^ *--> ' "$OUT/B2.log"

# gov-mint and verify-version as built by B2; dt21_common serves dt16's mint and scratch.
DT21_GOV_MINT=$SCRATCH/target/debug/gov-mint DT16_VERIFY_BIN=$SCRATCH/target/debug/verify-version \
DT21_SCRATCH=$OUT/scratch DT35_SCRATCH=$OUT/scratch \
    P test -j 2 --offline --locked --no-fail-fast -p moirai-network \
    --test dt35_history_writer --test dt16_producer --test dt16_verifier \
    -- --test-threads=1 --show-output >"$OUT/T1.log" 2>&1; t1=$?
names_of default "$OUT/T1.log" | sort >"$OUT/names.txt"
grep -oE 'DT\.[0-9]+ CHECK [^ ]+ [^ ]+ (PASS|FAIL)' "$OUT/T1.log" | sort >"$OUT/checks.txt"
if diff "$HERE/names.txt" "$OUT/names.txt" >"$OUT/names.diff"; then d=0; else d=1; fi
if diff "$HERE/checks.txt" "$OUT/checks.txt" >"$OUT/checks.diff"; then c=0; else c=1; fi
report T1 "$t1" "exit $t1"
report NAMES "$d" "$(wc -l <"$OUT/names.txt") observed, $(wc -l <"$HERE/names.txt") registered; $(grep -c '^<' "$OUT/names.diff") registered lines missing or changed, $(grep -c '^>' "$OUT/names.diff") observed lines not registered"
[ "$d" = 0 ] || grep '^[<>]' "$OUT/names.diff" | head -20
report CHECKS "$c" "$(wc -l <"$OUT/checks.txt") observed, $(wc -l <"$HERE/checks.txt") registered; $(grep -c '^<' "$OUT/checks.diff") registered lines missing or changed, $(grep -c '^>' "$OUT/checks.diff") observed lines not registered"
[ "$c" = 0 ] || grep '^[<>]' "$OUT/checks.diff" | head -30
[ "$t1" = 0 ] || grep -m 16 -E '^error(\[|:)|^ *--> |panicked at|CHECK .* FAIL|HARNESS ERROR' "$OUT/T1.log"

stubs=""
while read -r piece target name; do
    case "$piece" in ''|'#'*) continue ;; esac
    grep -rqE "fn $name\b" "$REPO/moirai-network/tests" "$REPO/moirai-interp/tests" && stubs="$stubs $target::$name"
done <"$HERE/deferred.txt"
[ -z "$stubs" ]; report DEF "$?" "$(grep -cvE '^(#|$)' "$HERE/deferred.txt") deferred names defined nowhere${stubs:+; defined:$stubs}"

NET="layering nw15_choice_zenoh nw15_contract_direct nw15_contract_zenoh nw15_default_tcp nw15_nodes_tcp nw15_nodes_zenoh nw15_zenoh_config nw15_zenoh_transport nw16a_paused_broadcast_l2 nw16a_presence_l2 nw16a_wait_before_close_l1 nw16d_publisher_qos_l2 nw16d_publisher_source_l0 nw16e_region_config_l1 nw19_default_l1 nw19_default_zenoh nw27_decode ec03c_refusal ec03c2b_inline"
a7=(--lib); for t in $NET; do a7+=(--test "$t"); done
N test -j 2 --offline --no-fail-fast -p moirai-network "${a7[@]}" >"$OUT/S7.log" 2>&1; s7=$?
names_of S7 "$OUT/S7.log" | sort >"$OUT/S7.names"
grep '^S7 ' "$REPO/moirai-interp/tests/ecm2/names.txt" | sort >"$OUT/S7.expect"
diff "$OUT/S7.expect" "$OUT/S7.names" >"$OUT/S7.diff"; s7d=$?
[ "$s7" = 0 ] && [ "$s7d" = 0 ]; report S7 "$?" "exit $s7; $(wc -l <"$OUT/S7.names") names against $(wc -l <"$OUT/S7.expect") of EC.M2's names.txt"
[ "$s7d" = 0 ] || grep '^[<>]' "$OUT/S7.diff" | head -20

if [ "$MODE" = all ]; then
    DT164A5B_SCRATCH="$SCRATCH" bash "$REPO/tests/dt164/a5b/check.sh" all >"$OUT/R1.log" 2>&1
    r1=$?; report R1 "$r1" "DT.164a5b check.sh all exit $r1: $(grep -E '^(B1|T1|T2|NAMES|S7|S16|R1) ' "$OUT/R1.log" | tr '\n' ';')"
fi

[ "$status" = 0 ] && echo "DT.164a5c PASS" || echo "DT.164a5c FAIL"
exit $status
