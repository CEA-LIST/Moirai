#!/usr/bin/env bash
# NW.23, the build step (vault spec/items/NW.23.md, section 4.2): builds the candidate as the
# pin of NW.22 was built (debug, cargo build -p moirai-interp --features network --example
# model_node), moirai-router, and the NW.16a witness probe, from this worktree at HEAD; copies
# them to <pins-dir> so that no later build can swap a binary under the load step; compiles the
# backtrace preload. Then four binary checks, two per binary:
#   B1 MODEL_NODE-SOURCE  the candidate model_node was compiled from vendor/zenoh-1.10.1: it names
#                         vendor/zenoh-1.10.1/src/net/runtime/orchestrator.rs (cargo passes a path
#                         package under the workspace root by its relative path) and never the
#                         registry's .../index.crates.io-1949cf8c6b5b557f/zenoh-1.10.1/src
#   B2 MODEL_NODE-FIX     the fix is in the binary (nm -C --defined-only): no ZRuntime::block_in_place
#                         instantiated over StartConditions or route_declare_final (4 in NW.22's
#                         unpatched pin), no tokio::sync::Mutex<Vec<PeerConnector>> (16 symbols in the
#                         pin), and a std::sync Mutex<Vec<PeerConnector>> (0 in the pin)
#   B3 ROUTER-SOURCE, B4 ROUTER-FIX   the same for target/debug/moirai-router
# Writes <pins-dir>/pins.txt (one line per pinned file: name, path, sha256), exit 0 only when
# every build and all four checks pass, 1 when a check fails, 2 when a build fails.
#
#   tests/nw23/build.sh <pins-dir>
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
PINS="${1:?pins dir}"
LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
C=(flock "$LOCK" nice -n 10 cargo)
export CARGO_BUILD_JOBS=2
REGISTRY_ZENOH="index.crates.io-1949cf8c6b5b557f/zenoh-1.10.1/src"
VENDOR_ZENOH="vendor/zenoh-1.10.1/src/net/runtime/orchestrator.rs"
[ -e "$PINS" ] && { echo "NW.23 BUILD: REFUSED $PINS exists (a pins directory is used once)"; exit 2; }
mkdir -p "$PINS"
cd "$ROOT" || exit 2
HEAD="$(git rev-parse HEAD)"; SHORT="${HEAD:0:7}"
echo "NW.23 BUILD: tree $ROOT at $HEAD on $(git branch --show-current), $(git status --porcelain --untracked-files=no | wc -l) changed tracked paths" | tee "$PINS/build.txt"

"${C[@]}" build -j 2 --locked -p moirai-interp --features network --example model_node > "$PINS/b-model_node.log" 2>&1 || { echo "NW.23 BUILD: FAIL model_node does not build: $(grep -m3 '^error' "$PINS/b-model_node.log" | tr '\n' ' ')" | tee -a "$PINS/build.txt"; exit 2; }
"${C[@]}" build -j 2 --locked -p moirai-router > "$PINS/b-router.log" 2>&1 || { echo "NW.23 BUILD: FAIL moirai-router does not build" | tee -a "$PINS/build.txt"; exit 2; }
probe="$("${C[@]}" test -j 2 --locked -p moirai-interp --features network --test nw16a_witness_probe --no-run --message-format=json 2> "$PINS/b-probe.log" \
    | python3 -I -c 'import json, sys
out = [m["executable"] for m in map(json.loads, sys.stdin) if m.get("reason") == "compiler-artifact" and m.get("executable")]
print(out[-1] if out else "")')"
[ -x "$probe" ] || { echo "NW.23 BUILD: FAIL no witness probe built" | tee -a "$PINS/build.txt"; exit 2; }
gcc -O1 -g -shared -fPIC -o "$PINS/libbtdump.so" "$HERE/btdump.c" > "$PINS/b-btdump.log" 2>&1 || { echo "NW.23 BUILD: FAIL btdump.c" | tee -a "$PINS/build.txt"; exit 2; }

cp "$TARGET/debug/examples/model_node" "$PINS/model_node-cand-$SHORT"
cp "$TARGET/debug/moirai-router" "$PINS/moirai-router-cand-$SHORT"
cp "$probe" "$PINS/nw16a_witness_probe-$SHORT"
chmod a-w "$PINS"/model_node-cand-* "$PINS"/moirai-router-cand-* "$PINS"/nw16a_witness_probe-* "$PINS/libbtdump.so"
{
    printf 'candidate %s %s\n' "$PINS/model_node-cand-$SHORT" "$(sha256sum "$PINS/model_node-cand-$SHORT" | cut -c1-64)"
    printf 'router %s %s\n' "$PINS/moirai-router-cand-$SHORT" "$(sha256sum "$PINS/moirai-router-cand-$SHORT" | cut -c1-64)"
    printf 'probe %s %s\n' "$PINS/nw16a_witness_probe-$SHORT" "$(sha256sum "$PINS/nw16a_witness_probe-$SHORT" | cut -c1-64)"
    printf 'preload %s %s\n' "$PINS/libbtdump.so" "$(sha256sum "$PINS/libbtdump.so" | cut -c1-64)"
    printf 'head %s\n' "$HEAD"
} > "$PINS/pins.txt"
cat "$PINS/pins.txt" | tee -a "$PINS/build.txt"

fails=0
bincheck() { # binary-label binary
    local reg ven f1 f2 f3 names
    reg="$(grep -c -a -F "$REGISTRY_ZENOH" "$2")"
    ven="$(grep -c -a -F "$VENDOR_ZENOH" "$2")"
    if [ "$reg" -eq 0 ] && [ "$ven" -gt 0 ]; then
        echo "$1-SOURCE PASS $(basename "$2"): $ven strings name $VENDOR_ZENOH, none the registry's zenoh-1.10.1" | tee -a "$PINS/build.txt"
    else
        echo "$1-SOURCE FAIL $(basename "$2"): $reg strings name the registry's $REGISTRY_ZENOH, $ven the vendored orchestrator.rs" | tee -a "$PINS/build.txt"
        fails=$((fails + 1))
    fi
    names="$PINS/$(basename "$2").names"
    nm -C --defined-only "$2" | cut -d' ' -f3- > "$names"
    f1="$(grep -cE '^<zenoh_runtime::ZRuntime>::block_in_place::<.*(StartConditions|route_declare_final)' "$names")"
    f2="$(grep -cF 'tokio::sync::mutex::Mutex<alloc::vec::Vec<zenoh::net::runtime::orchestrator::PeerConnector>>' "$names")"
    f3="$(grep -cE 'std::sync::(poison::)?(mutex::)?Mutex<alloc::vec::Vec<zenoh::net::runtime::orchestrator::PeerConnector>>' "$names")"
    if [ "$f1" -eq 0 ] && [ "$f2" -eq 0 ] && [ "$f3" -gt 0 ]; then
        echo "$1-FIX PASS $(basename "$2"): block_in_place over StartConditions or route_declare_final 0, tokio Mutex<Vec<PeerConnector>> 0, std Mutex<Vec<PeerConnector>> $f3" | tee -a "$PINS/build.txt"
    else
        echo "$1-FIX FAIL $(basename "$2"): block_in_place over StartConditions or route_declare_final $f1, tokio Mutex<Vec<PeerConnector>> $f2, std Mutex<Vec<PeerConnector>> $f3" | tee -a "$PINS/build.txt"
        fails=$((fails + 1))
    fi
    rm -f "$names"
}
bincheck B1B2-MODEL_NODE "$PINS/model_node-cand-$SHORT"
bincheck B3B4-ROUTER "$PINS/moirai-router-cand-$SHORT"
if [ "$fails" -eq 0 ]; then echo "NW.23 BUILD: PASS (4 of 4)" | tee -a "$PINS/build.txt"; exit 0
else echo "NW.23 BUILD: FAIL ($fails of 4 binary checks)" | tee -a "$PINS/build.txt"; exit 1; fi
