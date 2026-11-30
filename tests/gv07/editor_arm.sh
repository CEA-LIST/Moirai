#!/usr/bin/env bash
# GV.07, one arm (vault spec/items/GV.07.md): GV.05's file list (tests/gv05/editor_arm.sh), each node
# through tests/gv07/node.sh in mode $1 (off or lite), into folder $2, against the model_node $3, with
# gov_bootstrap $4. GV07_FILES (e2e file stems, an agent file as agent/<stem>) runs those files only,
# skipping a suite it names none of (check readout, compare.py's paired reruns); GV07_AGENT=0 skips
# the agent suite; GV07_EXTRA passes to session.py. Writes $2/editor.json and, unless GV07_AGENT=0,
# $2/agent.json (vitest's json reporter), $2/*.log and $2/run/{starts.txt,sessions/,nodes/}. Exit 0
# when the vitest runs ended (whatever their result), 2 on a set-up error. Takes nodes.lock itself:
# never wrap it in it.
set -uo pipefail
export LC_ALL=C
HERE=$(cd "$(dirname "$0")" && pwd)
MODE=${1:-} OUT=${2:-} NODE=${3:-} BOOT=${4:-}
EDITOR=${GV07_EDITOR:-$HERE/../../../model-editor}
LOCKS=$HOME/.cache/cea-crdt-scratch
E2E=(ar04Registers ar05aSettle chatPanel classDiagram diagramEdge diagramPanel ec08eSubpackages ed02DiagramPanel
  ed09Notation ed11Layout ed11Relayout ed13UmlClass ed14GeneralView ed15Interconnection ed16bDiagrams ed17ActionFlow
  ed20SeenOpen ed21DiagramPanel ed26RealModels ed31Diagrams ed33StaleIdentity ed34RebaseFollowups ed36DerivedView
  ed36Round2 ed44CrossModel ed51SampleModel ed54RequirementCase ed56InterconnectionLines ed57BehaviorRows lateRead
  mp26 notationSync nw02Ports nw02SqueezeRelease nw07NamedModelIds peerOverlay refusalRepaint si05References)
AGENT=(ag01CanvasPlacement ag02OwningEnd ag03Diagrams ag05OwningOpposite agent keyed nw02Ports)
if [ -n "${GV07_FILES:-}" ]; then
  E2E=(); AGENT=()
  for f in $GV07_FILES; do case $f in agent/*) AGENT+=("${f#agent/}") ;; *) E2E+=("$f") ;; esac; done
fi
case "$MODE" in off|lite) ;; *) echo "SETUP: mode '$MODE' is not off or lite"; exit 2 ;; esac
[ -n "$OUT" ] && [ -x "$NODE" ] && [ -x "$BOOT" ] || { echo "SETUP: usage: editor_arm.sh off|lite <out> <model_node> <gov_bootstrap>"; exit 2; }
VITEST=$EDITOR/node_modules/.bin/vitest
[ -x "$VITEST" ] || { echo "SETUP: no vitest in $EDITOR"; exit 2; }
files=(); for f in "${E2E[@]}"; do files+=("e2e/$f.e2e.ts"); done
afiles=(); for f in "${AGENT[@]}"; do afiles+=("e2e/$f.e2e.ts"); done
rm -rf "$OUT"; mkdir -p "$OUT/run" "$OUT/envdir" "$LOCKS/GV.07" || exit 2
etmp=$(mktemp -d "$LOCKS/GV.07/e.XXXX") || exit 2
run() {
  env -u MOIRAI_GOVERNANCE -u MOIRAI_GOVERNANCE_GENESIS TMPDIR="$etmp" HTTP_BIND_ADDR=127.0.0.1 \
    GV07_MODE="$MODE" GV07_RUN="$OUT/run" GV07_NODE="$NODE" GV07_BOOTSTRAP="$BOOT" GV07_EXTRA="${GV07_EXTRA:-}" \
    GV05_ENVDIR="$OUT/envdir" MOIRAI_E2E_NODE_BIN="$HERE/node.sh" flock "$LOCKS/nodes.lock" timeout "$@"
}
if [ ${#files[@]} -gt 0 ]; then
  (cd "$EDITOR" && run 3600 "$VITEST" run --config vitest.e2e.config.ts --reporter=verbose --reporter=json \
    --outputFile.json="$OUT/editor.json" "${files[@]}") > "$OUT/editor.log" 2>&1
  echo "editor vitest exit $?" > "$OUT/exits.txt"
else echo '{"testResults": []}' > "$OUT/editor.json"; echo "editor not run" > "$OUT/exits.txt"; fi
if [ "${GV07_AGENT:-1}" != 0 ] && [ ${#afiles[@]} -gt 0 ]; then
  (cd "$EDITOR/agent" && run 900 "$VITEST" run --root . --config "$HERE/../gv05/agent-e2e.config.mjs" --reporter=verbose \
    --reporter=json --outputFile.json="$OUT/agent.json" "${afiles[@]}") > "$OUT/agent.log" 2>&1
  echo "agent vitest exit $?" >> "$OUT/exits.txt"
else echo '{"testResults": []}' > "$OUT/agent.json"; fi
sleep 1  # the watchers write .end within 0.1 s of their node's end
rm -rf "$etmp"
[ -s "$OUT/editor.json" ] && [ -s "$OUT/agent.json" ] || { echo "SETUP: a vitest run wrote no json: $(tr '\n' ' ' < "$OUT/exits.txt")"; exit 2; }
exit 0
