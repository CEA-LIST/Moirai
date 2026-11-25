#!/usr/bin/env bash
# XM.02: regenerate the goldens in this directory from the generated path.
#
# For each model: Arachne f3f94bb's `describe -o --xmi-profile` writes
# <model>/metamodel.json and <model>/xmi-profile.json; its `generate` writes the
# model's crate in scratch against the Moirai the generator pins (tag v0.8.2,
# project.rs; given as --moirai-path to a git archive of that tag, since this
# workspace's Moirai lacks the API the generated code uses), gen/<model>.rs
# (plus gen/common.rs) becomes the crate's examples/xm02, and running it writes
# <model>/<scenario>.xmi, the crate's ReadAsEcore bytes, unmodified. Last,
# SHA256SUMS pins every file here. Spec: cea-cdrt-knowledge/spec/items/XM.02.md.
#
#   moirai-interp/tests/fixtures/xm02/regen.sh
#
# Env: ARACHNE_REPO (default: repos/arachne-model-plane beside repos/moirai-lanes),
# XM02_WORK (default ~/.cache/cea-crdt-scratch/XM.02/regen). Cargo runs offline,
# under the machine's cargo.lock, niced, two jobs.
set -euo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
HERE=$(cd "$(dirname "$0")" && pwd)
LANE=$(cd "$HERE/../../../.." && pwd)
REV=f3f94bb
MOIRAI_TAG=v0.8.2
ARACHNE_REPO=${ARACHNE_REPO:-$(cd "$LANE/../../.." && pwd)/arachne-model-plane}
SCRATCH=$HOME/.cache/cea-crdt-scratch
WORK=${XM02_WORK:-$SCRATCH/XM.02/regen}
LOCK=$SCRATCH/cargo.lock
cargo_() { flock "$LOCK" nice -n 10 cargo "$@"; }

rm -rf "$WORK/src" "$WORK/gen"
mkdir -p "$WORK/src/arachne-model-plane" "$WORK/gen"
git -C "$ARACHNE_REPO" archive "$REV" | tar -x -C "$WORK/src/arachne-model-plane"
# arachne-cli depends on ../../moirai-model-plane: this workspace.
ln -sfn "$LANE" "$WORK/src/moirai-model-plane"
(cd "$WORK/src/arachne-model-plane" &&
    CARGO_TARGET_DIR="$WORK/target-arachne" cargo_ build -j 2 --offline -p arachne-cli)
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
    *) echo "no model $1" >&2; exit 2 ;;
    esac
}

for model in ${XM02_MODELS:-json shapes bt kitchen classdiagram}; do
    input=$(model_input "$model")
    rm -rf "${HERE:?}/$model"
    mkdir -p "$HERE/$model"
    "$ARACHNE" describe "$input" -o "$HERE/$model/metamodel.json" --xmi-profile "$HERE/$model/xmi-profile.json" >/dev/null
    crate=$WORK/gen/$model
    "$ARACHNE" generate "$input" -o "$crate" -p "$model-crdt" --moirai-path "$WORK/src/moirai-$MOIRAI_TAG" >/dev/null 2>&1
    mkdir -p "$crate/examples/xm02"
    cp "$HERE/gen/$model.rs" "$crate/examples/xm02/main.rs"
    cp "$HERE/gen/common.rs" "$crate/examples/xm02/common.rs"
    (cd "$crate" && CARGO_TARGET_DIR="$WORK/target-gen" cargo_ run -j 2 --offline -q --example xm02 -- "$HERE/$model")
done

(cd "$HERE" && find . -type f ! -name SHA256SUMS | sort | xargs sha256sum >SHA256SUMS)
echo "XM02 regen: done"
