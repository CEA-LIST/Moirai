#!/bin/bash
# DT.164a5a's oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a5a.md), piece P5a of the
# DT.164a port (vault spec/items/DT.164a-port-design.md, section 4 row P5a): a GenericNode
# hosts every log under one governance plane with 388715b's governance frames, routes and
# readiness refusals. From this worktree, every step once:
#   B1     (round 2) EC.M2's B2 command, --locked: moirai-interp with network, every target,
#          the model_node example included (P's own suites build it);
#   T1 T2  388715b's network tests of P5a (and III-1 of dt12a_iii, moved here by T-D1),
#          default features and --no-default-features, under nodes.lock; their names and
#          outcomes must equal names.txt (388715b's own runs of the same sources);
#   SURF   moirai-network/src/log_replica.rs defines the LogReplica surface of design 2.3;
#   DEF    no test file defines a test deferred to P5b or P6 (deferred.txt): never stubbed;
#   S7     EC.M2's S7 command (moirai-interp/tests/ecm2/check.sh) gives exactly the S7
#          lines of moirai-interp/tests/ecm2/names.txt (176): P's network names unchanged;
#   R1 R2  (mode "all" only) DT.164a4's tests/dt164/a4/run.sh and DT.164a3's
#          tests/dt164/a3/check.sh all, each exit 0.
# Exit 0 when all hold, 1 otherwise.
#
#   [DT164A5A_SCRATCH=<dir>] tests/dt164/a5a/check.sh [all|oracle]
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
MODE=${1:-all}
SCRATCH=${DT164A5A_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/DT.164a5a}
OUT=$SCRATCH/check
LOCKS=/volatile/home/vp242103/.cache/cea-crdt-scratch
export DT21_GOV_MINT=$SCRATCH/target/debug/gov-mint DT21_GOV_SUBMIT=$SCRATCH/target/debug/gov-submit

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

P build -j 2 --offline --locked -p gov-mint -p gov-submit >"$OUT/B0.log" 2>&1
report B0 "$?" "gov-mint and gov-submit for dt21_submit"

P build -j 2 --offline --locked -p moirai-interp --features network --all-targets >"$OUT/B1.log" 2>&1; b1=$?
report B1 "$b1" "EC.M2's B2 build, model_node example included, exit $b1"
[ "$b1" = 0 ] || grep -m 8 -E '^error(\[|:)|^ *--> ' "$OUT/B1.log"

DEFAULT="dt12a_iii1_node dt12b_node_boundary dt13_bootstrap dt13_discovery dt13_node dt21_premises dt21_submit dt57_admin_expiry_l2 nw20_default_l1"
LITE="dt12b_node_boundary dt13_discovery dt21_premises dt21_submit nw20_default_l1"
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
[ "$d" = 0 ] || grep '^[<>]' "$OUT/names.diff" | head -40
[ "$t1" = 0 ] || grep -m 12 -E '^error(\[|:)|^ *--> |panicked at|CHECK .* FAIL' "$OUT/T1.log"

missing=""
for f in set_governance set_delivery_observer drain_ready send send_in_context causal_frontier issue_refusal issue_witness accept_transfer_witness delivered_frontier refuted_refusals held_by_origin snapshot try_adopt refuted_in_suffix; do
    grep -qE "^ *pub fn $f\b" "$REPO/moirai-network/src/log_replica.rs" || missing="$missing $f"
done
[ -z "$missing" ]; report SURF "$?" "LogReplica surface of design 2.3${missing:+, missing:$missing}"

stubs=""
while read -r piece target name; do
    case "$piece" in ''|'#'*) continue ;; esac
    grep -rqE "fn $name\b" "$REPO/moirai-network/tests" && stubs="$stubs $target::$name"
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
    DT164A4_SCRATCH="$SCRATCH/a4" bash "$REPO/tests/dt164/a4/run.sh" >"$OUT/R1.log" 2>&1
    r1=$?; report R1 "$r1" "DT.164a4 run.sh exit $r1: $(grep -E '^(PASS|FAIL)' "$OUT/R1.log" | head -1)"
    DT164A3_SCRATCH="$SCRATCH/a3" bash "$REPO/tests/dt164/a3/check.sh" all >"$OUT/R2.log" 2>&1
    r2=$?; report R2 "$r2" "DT.164a3 check.sh all exit $r2: $(grep -E '^(T1|T2|NAMES|R1) ' "$OUT/R2.log" | tr '\n' ';')"
fi

[ "$status" = 0 ] && echo "DT.164a5a PASS" || echo "DT.164a5a FAIL"
exit $status
