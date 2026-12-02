#!/usr/bin/env bash
# GV.05 part A, one arm: the model editor's e2e files that start a model_node, then the agent's,
# each node through tests/gv05/node.sh in mode $1 (off or lite), into folder $2, against the
# model_node $3. Writes $2/editor.json and $2/agent.json (vitest's json reporter), $2/*.log and
# $2/run/{starts.txt,nodes/}. Exit 0 when both vitest runs ended (whatever their result), 2 on a
# set-up error. Takes nodes.lock itself: never wrap it in it.
set -uo pipefail
export LC_ALL=C
HERE=$(cd "$(dirname "$0")" && pwd)
MODE=${1:-} OUT=${2:-} NODE=${3:-}
EDITOR=${GV05_EDITOR:-$HERE/../../../model-editor}
LOCKS=$HOME/.cache/cea-crdt-scratch
# Every editor e2e file but the three that start no node and talk to MOIRAI_LIVE_NODES' pair
# (addMetamodel, ipEditor, sysmlEditor); nw02SqueezeRelease starts none either and stays as in G0.
E2E=(ar04Registers ar05aSettle chatPanel classDiagram diagramEdge diagramPanel ec08eSubpackages ed02DiagramPanel
  ed09Notation ed11Layout ed11Relayout ed13UmlClass ed14GeneralView ed15Interconnection ed16bDiagrams ed17ActionFlow
  ed20SeenOpen ed21DiagramPanel ed26RealModels ed31Diagrams ed33StaleIdentity ed34RebaseFollowups ed36DerivedView
  ed36Round2 ed44CrossModel ed51SampleModel ed54RequirementCase ed56InterconnectionLines ed57BehaviorRows lateRead
  mp26 notationSync nw02Ports nw02SqueezeRelease nw07NamedModelIds peerOverlay refusalRepaint si05References)
AGENT=(ag01CanvasPlacement ag02OwningEnd ag03Diagrams ag05OwningOpposite agent keyed nw02Ports)
case "$MODE" in off|lite) ;; *) echo "SETUP: mode '$MODE' is not off or lite"; exit 2 ;; esac
[ -n "$OUT" ] && [ -x "$NODE" ] || { echo "SETUP: usage: editor_arm.sh off|lite <out> <model_node>"; exit 2; }
VITEST=$EDITOR/node_modules/.bin/vitest  # the agent's too: its package runs ../node_modules/vitest
[ -x "$VITEST" ] || { echo "SETUP: no vitest in $EDITOR"; exit 2; }
files=(); for f in "${E2E[@]}"; do files+=("e2e/$f.e2e.ts"); done
afiles=(); for f in "${AGENT[@]}"; do afiles+=("e2e/$f.e2e.ts"); done
rm -rf "$OUT"; mkdir -p "$OUT/run" "$OUT/envdir" "$LOCKS/GV.05" || exit 2
# Browser profiles and Chrome's singleton socket go to TMPDIR, as in G0: a short path, deleted after.
etmp=$(mktemp -d "$LOCKS/GV.05/e.XXXX") || exit 2
run() {
  env -u MOIRAI_GOVERNANCE -u MOIRAI_GOVERNANCE_GENESIS TMPDIR="$etmp" HTTP_BIND_ADDR=127.0.0.1 \
    GV05_MODE="$MODE" GV05_RUN="$OUT/run" GV05_NODE="$NODE" GV05_ENVDIR="$OUT/envdir" MOIRAI_E2E_NODE_BIN="$HERE/node.sh" \
    flock "$LOCKS/nodes.lock" timeout "$@"
}
(cd "$EDITOR" && run 3600 "$VITEST" run --config vitest.e2e.config.ts --reporter=verbose --reporter=json \
  --outputFile.json="$OUT/editor.json" "${files[@]}") > "$OUT/editor.log" 2>&1
echo "editor vitest exit $?" > "$OUT/exits.txt"
(cd "$EDITOR/agent" && run 900 "$VITEST" run --root . --config "$HERE/agent-e2e.config.mjs" --reporter=verbose --reporter=json \
  --outputFile.json="$OUT/agent.json" "${afiles[@]}") > "$OUT/agent.log" 2>&1
echo "agent vitest exit $?" >> "$OUT/exits.txt"
rm -rf "$etmp"
[ -s "$OUT/editor.json" ] && [ -s "$OUT/agent.json" ] || { echo "SETUP: a vitest run wrote no json: $(tr '\n' ' ' < "$OUT/exits.txt")"; exit 2; }
exit 0
