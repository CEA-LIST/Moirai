#!/usr/bin/env bash
# DT.166a's suite (vault spec/items/DT.166a.md): the same commands on 00be01c, f17980f and the merge M.
# Builds the binaries the node tests start from the tree itself, then
#   W  cargo test --workspace --exclude moirai-interp, one test thread (node tests share ports and scratch);
#   F  cargo test -p moirai-interp --features network (the feature model_node and Detune's node tests need), one thread.
# Writes <out>/names.txt, one line per test: "<step> <target> :: <name> <ok|FAILED|ignored>",
# target being the test binary without its hash or "doc:<crate>"; and <out>/exit.txt.
#   suite.sh <repo> <out>     (CARGO_TARGET_DIR defaults to the item's scratch target)
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
unset MOIRAI_TRANSPORT ZENOH_ROUTER ZENOH_MODE ZENOH_CONFIG MOIRAI_E2E_NODE_BIN
REPO=$(cd "$1" && pwd); OUT=$2
LOCKS=/volatile/home/vp242103/.cache/cea-crdt-scratch
TGT=${CARGO_TARGET_DIR:-$LOCKS/DT.166a/target}
C() { (cd "$REPO" && CARGO_TARGET_DIR=$TGT flock -w 3000 "$LOCKS/cargo.lock" nice -n 10 cargo "$@"); }
N() { (cd "$REPO" && CARGO_TARGET_DIR=$TGT flock -w 3000 "$LOCKS/cargo.lock" flock -w 3600 "$LOCKS/nodes.lock" nice -n 10 cargo "$@"); }
free=$(df --output=avail -BG /volatile | tail -1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "DISK: ${free}G free on /volatile, under the 31G stop"; exit 2; }
rm -rf "$OUT" && mkdir -p "$OUT/scratch" || exit 2

C build -j 2 --locked --workspace --bins >"$OUT/B1.log" 2>&1; b1=$?
C build -j 2 --locked -p moirai-interp --features network --examples >"$OUT/B2.log" 2>&1; b2=$?
export MOIRAI_E2E_INTERP_NODE_BIN=$TGT/debug/examples/model_node MOIRAI_E2E_ROUTER_BIN=$TGT/debug/moirai-router
export NW31I_ROUTER_BIN=$TGT/debug/moirai-netstack-router NW31I_DIR=$OUT/scratch/nw31i
export DT16_TS_REPO=${DT16_TS_REPO:-/volatile/home/vp242103/Documents/Projects/cea-crdt/repos/json-editor-detune}
for v in DT14 DT16 DT21 DT35 DT36 DT57 DT64; do export ${v}_SCRATCH=$OUT/scratch; done
export DT16_EVIDENCE=$OUT/scratch/dt16-evidence
unset DT14_GOV_MINT DT14_GOV_SUBMIT DT21_GOV_MINT DT21_GOV_SUBMIT DT16_VERIFY_BIN DT64_GOV_MINT

N test -j 2 --locked --no-fail-fast --workspace --exclude moirai-interp -- --test-threads=1 >"$OUT/W.log" 2>&1; w=$?
N test -j 2 --locked --no-fail-fast -p moirai-interp --features network -- --test-threads=1 >"$OUT/F.log" 2>&1; f=$?

names_of() { awk -v s="$1" '/^ *Running .*\(.*\/deps\/[^)]*\)$/{b=$NF; sub(/^\(.*\/deps\//,"",b); sub(/\)$/,"",b); sub(/-[0-9a-f]+$/,"",b); t=b}
    /^ *Doc-tests /{t="doc:"$2}
    /^test .* \.\.\. (ok|FAILED|ignored)/{o=($0 ~ /\.\.\. ignored/) ? "ignored" : $NF; sub(/^test /,""); sub(/ \.\.\. .*$/,""); print s" "t" :: "$0" "o}' "$2"; }
{ names_of W "$OUT/W.log"; names_of F "$OUT/F.log"; } | sort -u >"$OUT/names.txt"
printf 'B1 %s\nB2 %s\nW %s\nF %s\n' "$b1" "$b2" "$w" "$f" >"$OUT/exit.txt"
echo "suite: B1 $b1 B2 $b2 W $w F $f; $(grep -c ' ok$' "$OUT/names.txt") ok, $(grep -c ' FAILED$' "$OUT/names.txt") FAILED, $(grep -c ' ignored$' "$OUT/names.txt") ignored"
