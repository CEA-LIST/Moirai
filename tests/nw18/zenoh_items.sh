#!/usr/bin/env bash
# NW.18, P2: the Zenoh items' suites (vault spec/items/NW.18.md, section P2), the commands NW.17
# registered (spec/items/NW.17.md, section 4.2: NW.16e's sections 5 and 8), on a tree that has
# them: the merge HEAD, or 9d1485f for the baseline.
#
#   tests/nw18/zenoh_items.sh <out-dir>            writes <out-dir>/summary.txt (TEST and VERDICT lines)
#   tests/nw18/regression.sh compare <base>/summary.txt <out-dir>/summary.txt    the P2 comparison
#
# In order, each once: nw16b_router_config_l1 first (multicast off; if it fails no router starts
# and the run stops); model_node and moirai-router built; moirai-router's tests; NW.15's eight
# moirai-network targets; the seven NW.16 moirai-network targets; NW.16a's, NW.16b's, NW.16d's and
# NW.16e's moirai-interp targets, one test thread; nw16b/container.sh (R6 with its scouting
# witness) and nw16a/p7_container.sh, each in its own --network none container the script
# removes; NW.16a's P6 by p6.sh zenoh and p6.sh tcp.
#
# NW18_ROOT names the tree (default: the workspace holding this script, or a scratch copy that
# has no tests/nw18 of its own). CARGO_TARGET_DIR is honoured. ED10_DESCRIPTOR and
# ED16A_DESCRIPTOR point at arachne-detune's examples, pinned, at the baseline and at the merge.
set -uo pipefail
export LC_ALL=C

LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${NW18_ROOT:-$(cd "$HERE/../.." && pwd)}"
OUT="${1:?out dir}"
S="${NW18_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/NW.18}"
ARACHNE="${NW18_ARACHNE:-/volatile/home/vp242103/Documents/Projects/cea-crdt/repos/arachne-detune}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
export CARGO_BUILD_JOBS=2 TMPDIR="${TMPDIR:-$S/tmp}"
export ED10_DESCRIPTOR="$ARACHNE/examples/umlclass.metamodel.json"
export ED16A_DESCRIPTOR="$ARACHNE/examples/notation.metamodel.json"
for v in MOIRAI_TRANSPORT ZENOH_ROUTER ZENOH_MODE ZENOH_CONFIG ZENOH_SCOUTING ZENOH_REGION ROUTER_REGIONS MOIRAI_E2E_INTERP_NODE_BIN MOIRAI_E2E_ROUTER_BIN; do
    if [ -n "${!v+x}" ]; then echo "P2 REFUSED: $v is set"; exit 2; fi
done
mkdir -p "$OUT" "$TMPDIR"
SUM="$OUT/summary.txt"
: > "$SUM"
C=(flock "$LOCK" nice -n 10 cargo)
verdict() { printf 'VERDICT %s %s %s\n' "$1" "$2" "$3" >> "$SUM"; printf '%s VERDICT %s %s %s\n' "$(date +%H:%M:%S)" "$1" "$2" "$3"; }
parse_tests() { # label < log
    awk -v label="$1" '
      /^ *Running / { src = $2; if (src == "unittests") src = $3; next }
      /^test .* \.\.\. (ok|FAILED|ignored)/ {
        name = $0; sub(/^test /, "", name); sub(/ \.\.\. .*/, "", name); gsub(/ /, "_", name)
        st = $0; sub(/.* \.\.\. /, "", st); sub(/[, ].*/, "", st)
        print "TEST " label "|" src "::" name " " st
      }'
}
step() { # name, cargo args...
    local name=$1 log="$OUT/$1.log" p f rc
    shift
    # The binaries this tree builds, named outright: the tests look under the crate's ../target
    # unless told, which a scratch copy with its own CARGO_TARGET_DIR does not have.
    (cd "$ROOT" && env MOIRAI_E2E_INTERP_NODE_BIN="$TARGET/debug/examples/model_node" \
        MOIRAI_E2E_ROUTER_BIN="$TARGET/debug/moirai-router" "${C[@]}" "$@") > "$log" 2>&1
    rc=$?
    parse_tests "$name" < "$log" >> "$SUM"
    p="$(grep -E '^test result' "$log" | awk '{s += $4} END {print s + 0}')"
    f="$(grep -E '^test result' "$log" | awk '{s += $6} END {print s + 0}')"
    if [ "$rc" -eq 0 ]; then verdict "$name" PASS "$p passed, 0 failed"
    else verdict "$name" FAIL "exit $rc, $p passed, $f failed: $(grep -m2 -E '^error|panicked' "$log" | tr '\n' ' ' | head -c 300)"; fi
    return $rc
}
tb() { # target -> its test binary
    (cd "$ROOT" && "${C[@]}" test -j 2 -p moirai-interp --features network --test "$1" --no-run --message-format=json 2>/dev/null) \
        | python3 -I -c 'import json,sys
last=""
for l in sys.stdin:
    try: m=json.loads(l)
    except Exception: continue
    if m.get("reason")=="compiler-artifact" and m.get("executable") and m["target"]["name"]==sys.argv[1]: last=m["executable"]
print(last)' "$1"
}

printf 'HEAD %s\n' "$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || echo "no git: $ROOT")" > "$OUT/heads.txt"
if ! step R0-config test -j 2 -p moirai-router --test nw16b_router_config_l1; then
    echo "NW.18 P2: nw16b_router_config_l1 failed; no router is started"; exit 1
fi
step B-model_node build -j 2 -p moirai-interp --features network --example model_node
step B-router build -j 2 -p moirai-router
step ROUTER test -j 2 -p moirai-router --no-fail-fast
step NW15 test -j 2 -p moirai-network --no-fail-fast --test nw15_contract_zenoh --test nw15_zenoh_transport --test nw15_nodes_zenoh --test nw15_zenoh_config --test nw15_choice_zenoh --test nw15_contract_direct --test nw15_nodes_tcp --test nw15_default_tcp -- --test-threads=1
step NW16-net test -j 2 -p moirai-network --no-fail-fast --test nw16a_presence_l2 --test nw16a_wait_before_close_l1 --test nw16a_paused_broadcast_l2 --test nw16b_router_pin_l0 --test nw16d_publisher_source_l0 --test nw16d_publisher_qos_l2 --test nw16e_region_config_l1 -- --test-threads=1
step NW16A test -j 2 -p moirai-interp --features network --no-fail-fast --test nw16a_peer_mode_l3 --test nw16a_scouting_l3 --test nw16a_opcount_l3 --test nw16a_state_transfer_size_l3 --test nw16a_witness_probe -- --test-threads=1
step NW16B test -j 2 -p moirai-interp --features network --no-fail-fast --test nw16b_router_l3 --test nw16b_observations_l3 -- --test-threads=1 --nocapture
step NW16D test -j 2 -p moirai-interp --features network --no-fail-fast --test nw16d_router_bytes_l3 --test nw16d_first_write_l2 -- --test-threads=1 --nocapture
step NW16E test -j 2 -p moirai-interp --features network --no-fail-fast --test nw16e_refusals_l2 --test nw16e_regions_l3 -- --test-threads=1 --nocapture

NODE="$TARGET/debug/examples/model_node" ROUTER="$TARGET/debug/moirai-router"
iso="$(tb nw16b_isolated_l3)"; sco="$(tb nw16a_scouting_l3)"
log="$OUT/container-nw16b.log"
(cd "$ROOT" && flock "$LOCK" moirai-interp/tests/nw16b/container.sh "$iso" "$NODE" "$ROUTER" "$OUT/container-nw16b") > "$log" 2>&1
rc=$?; parse_tests CONTAINER-NW16B < "$log" >> "$SUM"
if [ "$rc" -eq 0 ]; then verdict CONTAINER-NW16B PASS "$(grep -E '^test result' "$log" | tr '\n' ' ' | head -c 300)"
else verdict CONTAINER-NW16B FAIL "exit $rc: $(tail -3 "$log" | tr '\n' ' ' | head -c 300)"; fi
log="$OUT/container-p7.log"
(cd "$ROOT" && flock "$LOCK" moirai-interp/tests/nw16a/p7_container.sh "$sco" "$NODE" "$OUT/container-p7") > "$log" 2>&1
rc=$?; parse_tests CONTAINER-P7 < "$log" >> "$SUM"
if [ "$rc" -eq 0 ]; then verdict CONTAINER-P7 PASS "$(grep -E '^test result' "$log" | tr '\n' ' ' | head -c 300)"
else verdict CONTAINER-P7 FAIL "exit $rc: $(tail -3 "$log" | tr '\n' ' ' | head -c 300)"; fi
leftover="$(docker ps -a --format '{{.ID}} {{.Image}}' | grep busybox | tr '\n' ' ')"
if [ -z "$leftover" ]; then verdict CONTAINERS-REMOVED PASS "no busybox container left"; else verdict CONTAINERS-REMOVED FAIL "left: $leftover"; fi

for t in zenoh tcp; do
    log="$OUT/p6-$t.log"
    (cd "$ROOT" && moirai-interp/tests/nw16a/p6.sh "$t" "$OUT/p6") > "$log" 2>&1
    rc=$?
    for d in "$OUT/p6/$t"/*/; do
        [ -f "$d/run.log" ] && parse_tests "P6-$t-$(basename "$d")" < "$d/run.log" >> "$SUM"
    done
    cp "$OUT/p6/$t/summary.txt" "$OUT/p6-$t-summary.txt" 2>/dev/null
    if [ "$rc" -eq 0 ]; then verdict "P6-$t" PASS "$(tail -1 "$OUT/p6/$t/summary.txt" 2>/dev/null | head -c 300)"
    else verdict "P6-$t" FAIL "exit $rc: $(tail -2 "$OUT/p6/$t/summary.txt" 2>/dev/null | tr '\n' ' ' | head -c 300)"; fi
done
sort -u -o "$SUM" "$SUM"
fails="$(grep -c '^VERDICT [^ ]* FAIL' "$SUM")"
echo "NW.18 P2 RUN: $fails failing steps; $(grep -c '^TEST ' "$SUM") tests; summary $SUM"
[ "$fails" -eq 0 ]
