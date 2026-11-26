#!/usr/bin/env bash
# XM.03: regenerate this directory's goldens and traces from the generated path.
#
# For each model: Arachne f3f94bb's describe -o --xmi-profile writes
# <out>/<model>/metamodel.json and xmi-profile.json; its generate writes the
# model's crate in scratch against Moirai v0.8.2 (the tag the generator pins, a git
# archive of it, as XM.02's regen.sh does); gen/<model>.rs and gen/common.rs become
# the crate's examples/xm03, and running it plays every line of the seed list
# naming the model, writing <seed>.trace and the ReadAsEcore bytes
# <seed>.<point>.<a|b>.xmi, unmodified. Into this directory, SHA256SUMS then pins
# every file here. Spec: cea-cdrt-knowledge/spec/items/XM.03.md.
#
#   moirai-interp/tests/fixtures/xm03/regen.sh [<seed list> [<out>]]
#
# Defaults: seeds.txt here, and this directory. A fresh run (the gate's --fresh)
# gives its own list and an output folder in scratch; no SHA256SUMS is written there.
# Env: ARACHNE_REPO (default: repos/arachne-model-plane beside repos/moirai-lanes),
# XM03_WORK (default ~/.cache/cea-crdt-scratch/XM.03/regen), XM03_MODELS. Cargo runs
# offline, under the machine's cargo.lock, niced, two jobs.
set -euo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
HERE=$(cd "$(dirname "$0")" && pwd)
LANE=$(cd "$HERE/../../../.." && pwd)
SEEDS=$(realpath "${1:-$HERE/seeds.txt}")
OUT=${2:-$HERE}
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
REV=f3f94bb
MOIRAI_TAG=v0.8.2
ARACHNE_REPO=${ARACHNE_REPO:-$(cd "$LANE/../../.." && pwd)/arachne-model-plane}
SCRATCH=$HOME/.cache/cea-crdt-scratch
WORK=${XM03_WORK:-$SCRATCH/XM.03/regen}
LOCK=$SCRATCH/cargo.lock
cargo_() { flock "$LOCK" nice -n 10 cargo "$@"; }

rm -rf "$WORK/src" "$WORK/gen"
mkdir -p "$WORK/src/arachne-model-plane" "$WORK/gen"
git -C "$ARACHNE_REPO" archive "$REV" | tar -x -C "$WORK/src/arachne-model-plane"
# arachne-cli depends on ../../moirai-model-plane: this workspace.
ln -sfn "$LANE" "$WORK/src/moirai-model-plane"
(cd "$WORK/src/arachne-model-plane" &&
    CARGO_TARGET_DIR="$WORK/target-arachne" cargo_ build -j 2 --offline -q -p arachne-cli)
ARACHNE=$WORK/target-arachne/debug/arachne
mkdir -p "$WORK/src/moirai-$MOIRAI_TAG"
git -C "$LANE" archive "$MOIRAI_TAG" | tar -x -C "$WORK/src/moirai-$MOIRAI_TAG"
EX=$WORK/src/arachne-model-plane

model_input() {
    case $1 in
    json) echo "$EX/examples/json.ecore" ;;
    shapes) echo "$EX/arachne-cli/tests/fixtures/xm01/shapes.ecore" ;;
    kitchen) echo "$EX/examples/pet_metamodels/kitchen_sink.ecore" ;;
    classdiagram) echo "$EX/examples/class_diagram.ecore" ;;
    bt) echo "$EX/examples/behavior_tree.ecore" ;;
    enumkey) echo "$HERE/enumkey.ecore" ;;
    *) echo "no model $1" >&2; exit 2 ;;
    esac
}

for model in ${XM03_MODELS:-json shapes bt kitchen classdiagram enumkey}; do
    input=$(model_input "$model")
    rm -rf "${OUT:?}/$model"
    mkdir -p "$OUT/$model"
    "$ARACHNE" describe "$input" -o "$OUT/$model/metamodel.json" --xmi-profile "$OUT/$model/xmi-profile.json" >/dev/null
    crate=$WORK/gen/$model
    "$ARACHNE" generate "$input" -o "$crate" -p "$model-crdt" --moirai-path "$WORK/src/moirai-$MOIRAI_TAG" >/dev/null 2>&1
    mkdir -p "$crate/examples/xm03"
    cp "$HERE/gen/$model.rs" "$crate/examples/xm03/main.rs"
    cp "$HERE/gen/common.rs" "$crate/examples/xm03/common.rs"
    (cd "$crate" && CARGO_TARGET_DIR="$WORK/target-gen" cargo_ run -j 2 --offline -q --example xm03 -- "$OUT/$model" "$SEEDS")
done

[ "$SEEDS" = "$OUT/seeds.txt" ] || cp "$SEEDS" "$OUT/seeds.txt"
if [ "$OUT" = "$HERE" ]; then
    (cd "$HERE" && find . -type f ! -name SHA256SUMS | sort | xargs sha256sum >SHA256SUMS)
fi
echo "XM03 regen: done"
