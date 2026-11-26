#!/bin/bash
# DT.164a6's oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a6.md), piece P6 of the
# DT.164a port (vault spec/items/DT.164a-port-design.md, section 4 row P6): model_node runs
# governed from 388715b's environment on A, with audit_replay and the transfer header hook.
# From this worktree, every step once:
#   L1 L2  the launcher's two release build lines for the replica, router and tools images
#          (repos/ledgera-detune run/participant_images.py at 177aff6, lines 93 and 179 to 180),
#          run as it runs them; target/release is deleted afterwards (disk);
#   B1     EC.M2's B2 build, --locked: moirai-interp with network, every target;
#   B2     the binaries the node tests start: gov-mint, gov-submit, moirai-router, verify-version;
#   T1 T2  388715b's P6 targets on A: the moirai-interp node targets of design section 3.2
#          (both transports where 388715b runs both: nw18_tcp_* and nw18_zenoh_*) and the P6
#          names DT.164a5a and DT.164a5c deferred; their names and outcomes must equal
#          names.txt (388715b's own run of the same sources);
#   PN     P's node suites (the DT.164 notes): names and outcomes equal pnodes.txt (the base
#          commit's run, 3f4a756); nw19_default_node_l3's two network_node tests are skipped
#          (they need Arachne's network_node, MOIRAI_E2E_NODE_BIN: baseline failures, spec);
#   DEF    no test file defines a name deferred to P7 or P8 (deferred.txt): never stubbed;
#   R1     (mode "all" only) DT.164a5c's tests/dt164/a5c/check.sh all, exit 0.
# Node runs take nodes.lock inside cargo.lock. Exit 0 when all hold, 1 otherwise.
#
#   [DT164A6_SCRATCH=<dir>] tests/dt164/a6/check.sh [all|oracle]
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
MODE=${1:-all}
SCRATCH=${DT164A6_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/DT.164a6}
OUT=$SCRATCH/c6
LOCKS=/volatile/home/vp242103/.cache/cea-crdt-scratch
TGT=$SCRATCH/target

P() { (cd "$REPO" && CARGO_TARGET_DIR=$TGT CARGO_BUILD_JOBS=2 \
    flock -w 3000 "$LOCKS/cargo.lock" nice -n 10 cargo "$@"); }
N() { (cd "$REPO" && CARGO_TARGET_DIR=$TGT CARGO_BUILD_JOBS=2 \
    flock -w 3000 "$LOCKS/cargo.lock" flock -w 3600 "$LOCKS/nodes.lock" nice -n 10 cargo "$@"); }

# `<suite> <target> :: <name> <ok|FAILED|ignored>`; <target> is the test binary without its hash.
names_of() { # suite log
    awk -v s="$1" '/^ *Running .*\(.*\/deps\/[^)]*\)$/{b=$NF; sub(/^\(.*\/deps\//,"",b); sub(/\)$/,"",b); sub(/-[0-9a-f]+$/,"",b); t=b}
        /^test .* \.\.\. /{o=$NF; if ($0 ~ /\.\.\. ignored/) o="ignored"; print s" "t" :: "$2" "o}' "$2"
}

disk() { local free; free=$(df --output=avail -BG /volatile | tail -1 | tr -dc 0-9)
    [ "$free" -ge 31 ] || { echo "DISK: ${free}G free on /volatile, under the 31G stop"; exit 1; }; }
disk

rm -rf "$OUT" && mkdir -p "$OUT/scratch"
status=0
report() { # id code detail
    echo "$1 $([ "$2" = 0 ] && echo PASS || echo FAIL)${3:+ $3}"
    [ "$2" = 0 ] || status=1
}
errors() { grep -m 8 -E '^error(\[|:)|^ *--> ' "$1"; }

# The launcher's lines, as release() runs them (RUSTUP_TOOLCHAIN=stable, --offline --locked).
RUSTUP_TOOLCHAIN=stable P build --release -j 2 --offline --locked \
    -p moirai-interp --features network --example model_node --example audit_replay >"$OUT/L1.log" 2>&1; l1=$?
report L1 "$l1" "release model_node and audit_replay, exit $l1"; [ "$l1" = 0 ] || errors "$OUT/L1.log"
RUSTUP_TOOLCHAIN=stable P build --release -j 2 --offline --locked \
    -p moirai-router -p gov-mint >"$OUT/L2.log" 2>&1; l2=$?
report L2 "$l2" "release moirai-router and gov-mint, exit $l2"; [ "$l2" = 0 ] || errors "$OUT/L2.log"
rm -rf "$TGT/release"
disk

P build -j 2 --offline --locked -p moirai-interp --features network --all-targets >"$OUT/B1.log" 2>&1; b1=$?
report B1 "$b1" "EC.M2's B2 build, model_node and audit_replay examples included, exit $b1"; [ "$b1" = 0 ] || errors "$OUT/B1.log"
P build -j 2 --offline --locked -p gov-mint -p gov-submit -p moirai-router -p moirai-network \
    --bin gov-mint --bin gov-submit --bin moirai-router --bin verify-version >"$OUT/B2.log" 2>&1; b2=$?
report B2 "$b2" "gov-mint, gov-submit, moirai-router, verify-version, exit $b2"; [ "$b2" = 0 ] || errors "$OUT/B2.log"

# A's binaries as B1 and B2 built them, never a pinned copy from the caller's environment
# (nw16a's node_binary() and nw16b's router_binary() read ../target otherwise).
unset DT14_GOV_MINT DT14_GOV_SUBMIT DT21_GOV_MINT DT21_GOV_SUBMIT DT16_VERIFY_BIN DT64_GOV_MINT
export MOIRAI_E2E_INTERP_NODE_BIN=$TGT/debug/examples/model_node MOIRAI_E2E_ROUTER_BIN=$TGT/debug/moirai-router
export DT16_TS_REPO=${DT16_TS_REPO:-/volatile/home/vp242103/Documents/Projects/cea-crdt/repos/json-editor-detune}
for v in DT14 DT16 DT21 DT35 DT36 DT57 DT64; do export ${v}_SCRATCH=$OUT/scratch; done
export DT16_EVIDENCE=$OUT/scratch/dt16-evidence

IT="dt03_frontier_l3 dt14_governed_nodes_l3 dt14_transfer_header dt16_capture_l3 dt35_history_capture_l2 dt36_audit_replay_l2 dt64_governance_export_l2 nw18_tcp_dt03_l3 nw18_tcp_dt16_l3 nw18_tcp_gov_l3 nw18_tcp_transfer_l3 nw18_zenoh_dt03_l3 nw18_zenoh_dt16_l3 nw18_zenoh_gov_l3 nw18_zenoh_transfer_l3 dt57_admin_seed_start_l2 dt75_resume_two_way_l3 si01_store_identity_races_3"
NT="dt21_door dt21_mint dt21_outage dt21_policy dt26a_admin"
it=(); for t in $IT; do it+=(--test "$t"); done
nt=(); for t in $NT; do nt+=(--test "$t"); done
N test -j 2 --offline --locked --no-fail-fast -p moirai-interp --features network "${it[@]}" -- --test-threads=1 >"$OUT/T1.log" 2>&1; t1=$?
report T1 "$t1" "moirai-interp P6 targets, exit $t1"
[ "$t1" = 0 ] || grep -m 16 -E '^error(\[|:)|^ *--> |panicked at|HARNESS ERROR|^test .* FAILED' "$OUT/T1.log"
N test -j 2 --offline --locked --no-fail-fast -p moirai-network "${nt[@]}" -- --test-threads=1 >"$OUT/T2.log" 2>&1; t2=$?
report T2 "$t2" "moirai-network P6 targets, exit $t2"
[ "$t2" = 0 ] || grep -m 16 -E '^error(\[|:)|^ *--> |panicked at|HARNESS ERROR|^test .* FAILED' "$OUT/T2.log"
{ names_of interp "$OUT/T1.log"; names_of network "$OUT/T2.log"; } | sort >"$OUT/names.txt"
if diff "$HERE/names.txt" "$OUT/names.txt" >"$OUT/names.diff"; then d=0; else d=1; fi
report NAMES "$d" "$(wc -l <"$OUT/names.txt") observed, $(wc -l <"$HERE/names.txt") registered; $(grep -c '^<' "$OUT/names.diff") registered lines missing or changed, $(grep -c '^>' "$OUT/names.diff") observed lines not registered"
[ "$d" = 0 ] || grep '^[<>]' "$OUT/names.diff" | head -30

PNT="nw30_zenoh_port0_held_l3 nw16a_scouting_l3 nw16a_state_transfer_size_l3 nw16a_opcount_l3 si16_rebased_joiner_l3 st05_recursive_keyed_class_l3 st05_removed_key_l3 ed10_umlclass_u2_l3 ed20_join_without_metamodel_l3 ar02_declarations_served_l3 nw02_loopback_ports nw16b_router_l3 nw19_default_node_l3"
pn=(); for t in $PNT; do pn+=(--test "$t"); done
N test -j 2 --offline --locked --no-fail-fast -p moirai-interp --features network "${pn[@]}" -- --test-threads=1 \
    --skip nw19_l3_network_node_ >"$OUT/PN.log" 2>&1; pnx=$?
names_of P "$OUT/PN.log" | sort >"$OUT/pnodes.txt"
diff "$HERE/pnodes.txt" "$OUT/pnodes.txt" >"$OUT/pnodes.diff"; pnd=$?
[ "$pnx" = 0 ] && [ "$pnd" = 0 ]; report PN "$?" "exit $pnx; $(wc -l <"$OUT/pnodes.txt") names against $(wc -l <"$HERE/pnodes.txt") registered"
[ "$pnd" = 0 ] || grep '^[<>]' "$OUT/pnodes.diff" | head -20

stubs=""
while read -r piece target name; do
    case "$piece" in ''|'#'*) continue ;; esac
    for crate in moirai-interp moirai-network; do
        [ -e "$REPO/$crate/tests/$target.rs" ] && stubs="$stubs $target"
    done
    [ "$name" = - ] || ! grep -rqE "fn $name\b" "$REPO/moirai-network/tests" "$REPO/moirai-interp/tests" || stubs="$stubs $target::$name"
done <"$HERE/deferred.txt"
[ -z "$stubs" ]; report DEF "$?" "$(grep -cvE '^(#|$)' "$HERE/deferred.txt") deferred rows, none present${stubs:+; present:$stubs}"

if [ "$MODE" = all ]; then
    DT164A5C_SCRATCH="$SCRATCH" bash "$REPO/tests/dt164/a5c/check.sh" all >"$OUT/R1.log" 2>&1
    r1=$?; report R1 "$r1" "DT.164a5c check.sh all exit $r1: $(grep -E '^(B1|B2|T1|NAMES|CHECKS|DEF|S7|R1) ' "$OUT/R1.log" | tr '\n' ';')"
fi

[ "$status" = 0 ] && echo "DT.164a6 PASS" || echo "DT.164a6 FAIL"
exit $status
