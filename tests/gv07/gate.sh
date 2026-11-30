#!/usr/bin/env bash
# GV.07 gate (vault spec/items/GV.07.md): each editor test session's genesis lists the replicas that
# start it, a later joiner is admitted by an admin first, GET /api/governance names the members
# holding a log's stable frontier back, a revoke of a never-started member frees it, and a second
# Genesis changes no role. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: tests/gv07 and moirai-governance/tests/gv07_second_genesis.rs as at the last
#    commit of this file (GV07_SPEC overrides).
#  1 change_set: since 11f249e only this oracle, adapters/governed/** and adapters/interp/** outside
#    their tests/, moirai-interp/examples/model_node.rs, moirai-governance/src/**.rs (a read-out
#    accessor only, which the review checks) and Cargo.lock.
#  2 second_genesis: moirai-governance's gv07_second_genesis, its three tests ok.
#  3 nodes: tests/gv07/nodes.py, revoke_unstarted and joiner_admitted, in a network namespace with
#    only loopback.
#  4 readout: tests/gv07/editor_arm.sh lite on e2e/ed20SeenOpen alone with b put back into a and c's
#    genesis (GV07_EXTRA=a,c:b), judged by tests/gv07/compare.py --readout.
#  5 editor_lite: tests/gv07/editor_arm.sh off, then lite, on GV.05's 45 files, the editor at 9542ab6
#    with a clean tracked tree; judged by tests/gv07/compare.py, which reruns a test that passed at
#    off and failed at lite in 3 off/lite pairs of its file alone (round 2's paired-rerun rule).
#  6 gv04 (full run only): GV04_SPEC=188e5b8 bash tests/gv04/gate.sh --subset ends SUBSET PASS, or
#    exits 1 with PASS oracle_unchanged, admission, nodes and gv02_nodes and its only FAIL change_set.
#  7 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh, exit 0 with GATE PASS.
# The watcher in tests/gv07/session.py reads a node's governance once the PEERS_FILE it waits for
# exists, its first read queued until the node serves (a node the harness stops right after its
# health check is still read).
# Writes $OUT/facts.json. --subset runs 0 to 5 and ends "SUBSET PASS", exit 3, when they pass (the
# executor's proof). The full run exits 0 only when 0 to 7 pass. Exit 1 when a check fails (or, in
# the full run, is not run), 2 on a set-up error. Takes cargo.lock and nodes.lock itself, and runs
# GV.04's gate and G0 outside both: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/gv07
BASE=11f249e
EDITOR_HEAD=9542ab6
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV07_OUT:-$LOCKS/GV.07/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/GV.07/target}
T=$CARGO_TARGET_DIR/debug
EDITOR=${GV07_EDITOR:-$ROOT/../model-editor}
export GV07_EDITOR=$EDITOR
OPS=tests/gv00/model-ops.json
OPS_SHA=05b2656365c69ce12f5d7071920709a3585fe42dedc0fe014a48bc1e6050b516
ORACLE="$HERE moirai-governance/tests/gv07_second_genesis.rs"
NAMES=(gv07_a_second_root_genesis_merged_into_a_live_g_changes_no_role gv07_a_genesis_naming_the_live_heads_changes_no_role
  gv07_a_genesis_by_the_founder_on_the_live_heads_changes_no_role)
SCHEDULES=(revoke_unstarted joiner_admitted)
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
ns() { flock "$LOCKS/nodes.lock" timeout "$1" unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' "${@:2}"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
[ "$(sha256sum < "$OPS" | cut -c1-64)" = "$OPS_SHA" ] || { echo "SETUP: $OPS is not GV.00's pinned op script"; exit 2; }
ehead=$(git -C "$EDITOR" rev-parse HEAD 2>/dev/null)
[[ "$ehead" == "$EDITOR_HEAD"* ]] && [ -z "$(git -C "$EDITOR" status --porcelain --untracked-files=no)" ] \
  || { echo "SETUP: the editor at $EDITOR is not $EDITOR_HEAD with a clean tracked tree (HEAD ${ehead:-none})"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"

# 0
SPEC=${GV07_SPEC:-$(git log -1 --format=%H -- "$HERE/gate.sh")}
# shellcheck disable=SC2086
changed=$( { git diff --name-only "$SPEC" -- $ORACLE; git ls-files --others --exclude-standard -- $ORACLE; } | sort -u)
if [ -n "$SPEC" ] && [ -z "$changed" ]; then echo "PASS oracle_unchanged ($SPEC)"
else bad oracle_unchanged "since ${SPEC:-no commit}: $(echo $changed | head -c 400)"; fi

# 1
files=$( { git diff --name-only "$BASE" --; git ls-files --others --exclude-standard; } | sort -u)
outside=$( { grep -vE '^(tests/gv07/.*|moirai-governance/tests/gv07_second_genesis\.rs|adapters/(governed|interp)/.*|moirai-interp/examples/model_node\.rs|moirai-governance/src/.+\.rs|Cargo\.lock)$' <<<"$files"; grep -E '^adapters/[^/]+/tests/' <<<"$files"; } | sort -u)
if [ -z "$outside" ]; then echo "PASS change_set ($(grep -c . <<<"$files") files since $BASE)"
else bad change_set "outside the registered paths: $(echo $outside | head -c 600)"; fi

# builds
{ cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
  && cargo_ build -j 2 --locked -p moirai-bootnode --bin moirai-bootnode \
  && cargo_ build -j 2 --locked -p moirai-governance --example gov_bootstrap; } > "$OUT/build.log" 2>&1 \
  || { echo "SETUP: a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
sha256sum "$T/examples/model_node" "$T/moirai-bootnode" "$T/examples/gov_bootstrap" > "$OUT/binaries.sha256"
mkdir -p "$OUT/metamodels" && cp moirai-interp/tests/fixtures/json.metamodel.json "$OUT/metamodels/json.json" || exit 2

# 2
cargo_ test -j 2 --locked -p moirai-governance --test gv07_second_genesis > "$OUT/second_genesis.log" 2>&1; code=$?
notok=""; for n in "${NAMES[@]}"; do grep -qx "test $n ... ok" "$OUT/second_genesis.log" || notok="$notok $n"; done
if [ $code = 0 ] && [ -z "$notok" ]; then echo "PASS second_genesis (${#NAMES[@]} tests)"
else bad second_genesis "exit $code; not ok:$notok; $(grep -E '^error|panicked at' -A2 "$OUT/second_genesis.log" | head -n 8 | cut -c1-300 | tr '\n' ' ')"; fi

# 3
ns 900 python3 -I -B "$HERE/nodes.py" --out "$OUT/nodes" --node "$T/examples/model_node" --boot "$T/moirai-bootnode" \
  --bootstrap "$T/examples/gov_bootstrap" --mm "$OUT/metamodels" --ops "$OPS" > "$OUT/nodes.log" 2>&1; code=$?
[ $code = 2 ] && { echo "SETUP: nodes.py: $(grep -E 'SETUP|Error' "$OUT/nodes.log" | head -n 3 | cut -c1-600)"; exit 2; }
missing=""; for s in "${SCHEDULES[@]}"; do grep -qx "GV07 nodes $s PASS" "$OUT/nodes.log" || missing="$missing $s"; done
if [ $code = 0 ] && [ -z "$missing" ] && grep -qx 'GV07 NODES OK' "$OUT/nodes.log"; then echo "PASS nodes (${#SCHEDULES[@]} schedules; $(grep -o 'moved [0-9.]* s after the revoke' "$OUT/nodes.log"))"
else bad nodes "exit $code; not passed:$missing; $(grep -E '^GV07 nodes .* FAIL' "$OUT/nodes.log" | cut -c1-500 | head -n 3 | tr '\n' ' ')"; fi

# 4
GV07_FILES=ed20SeenOpen GV07_AGENT=0 GV07_EXTRA=a,c:b bash "$HERE/editor_arm.sh" lite "$OUT/readout" "$T/examples/model_node" \
  "$T/examples/gov_bootstrap" > "$OUT/arm-readout.log" 2>&1 || { echo "SETUP: editor_arm.sh readout: $(tail -n 2 "$OUT/arm-readout.log")"; exit 2; }
python3 -I -B "$HERE/compare.py" --readout "$OUT/readout" --facts "$OUT/readout-facts.json" > "$OUT/readout.log" 2>&1; code=$?
[ $code = 2 ] && { echo "SETUP: compare.py --readout: $(grep -E 'SETUP|Error' "$OUT/readout.log" | head -n 3 | cut -c1-600)"; exit 2; }
if [ $code = 0 ] && grep -qx 'GV07 READOUT OK' "$OUT/readout.log"; then echo "PASS readout ($(grep '^GV07 readout evidence' "$OUT/readout.log" | cut -c23-300))"
else bad readout "exit $code; $(grep '^GV07 readout FAIL' "$OUT/readout.log" | head -n 4 | cut -c1-400 | tr '\n' ' ')"; fi

# 5
for mode in off lite; do
  bash "$HERE/editor_arm.sh" "$mode" "$OUT/$mode" "$T/examples/model_node" "$T/examples/gov_bootstrap" > "$OUT/arm-$mode.log" 2>&1 \
    || { echo "SETUP: editor_arm.sh $mode: $(tail -n 2 "$OUT/arm-$mode.log")"; exit 2; }
done
python3 -I -B "$HERE/compare.py" --off "$OUT/off" --lite "$OUT/lite" --facts "$OUT/editor-facts.json" \
  --node "$T/examples/model_node" --bootstrap "$T/examples/gov_bootstrap" > "$OUT/editor.log" 2>&1; code=$?
[ $code = 2 ] && { echo "SETUP: compare.py: $(grep -E 'SETUP|Error' "$OUT/editor.log" | head -n 3 | cut -c1-600)"; exit 2; }
if [ $code = 0 ] && grep -qx 'GV07 EDITOR OK' "$OUT/editor.log"; then echo "PASS editor_lite ($(grep -c '^GV07 editor .* off ' "$OUT/editor.log") files; $(grep -c '^GV07 editor JOINER' "$OUT/editor.log") joiners, $(grep -c '^GV07 editor EXEMPT' "$OUT/editor.log") exempt nodes, $(grep -c '^GV07 editor FLAKE' "$OUT/editor.log") recorded flakes; $(python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print(d["green_at_off"], "tests green at off,", d["nodes"]["lite"], "lite nodes")' "$OUT/editor-facts.json"))"
else bad editor_lite "exit $code; $(grep -c '^GV07 editor FAIL' "$OUT/editor.log") failures: $(grep '^GV07 editor FAIL' "$OUT/editor.log" | head -n 4 | cut -c1-400 | tr '\n' ' ')"; fi

facts() {
  python3 -I - "$OUT" "$ehead" <<'PY'
import json, sys
from pathlib import Path
out = Path(sys.argv[1])
read = lambda name: json.loads((out / name).read_text()) if (out / name).is_file() else None
(out / "facts.json").write_text(json.dumps({
    "item": "GV.07", "registered_at": "2026-11-30T08:35:14+01:00", "commit": (out / "head.txt").read_text().strip(),
    "base": "11f249e", "editor_head": sys.argv[2], "binaries": (out / "binaries.sha256").read_text().splitlines(),
    "editor": read("editor-facts.json"), "readout": read("readout-facts.json"),
    "nodes": (out / "nodes.log").read_text().splitlines() if (out / "nodes.log").is_file() else None,
    "commands": {"subset": "bash tests/gv07/gate.sh --subset", "full": "bash tests/gv07/gate.sh",
                 "arm": "bash tests/gv07/editor_arm.sh off|lite <out> <model_node> <gov_bootstrap>"},
}, indent=2))
PY
}

# 6, 7
if [ $SUBSET = 1 ]; then
  echo "NOT RUN gv04, g0: subset (the full run's)"
  facts
  [ "$fail" = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi
GV04_SPEC=188e5b8 GV04_OUT="$OUT/gv04" bash tests/gv04/gate.sh --subset > "$OUT/gv04.log" 2>&1; code=$?
others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/gv04.log" | grep -vE '^FAIL change_set: |^NOT RUN g0: subset')
held=1; for c in oracle_unchanged admission nodes gv02_nodes; do grep -q "^PASS $c " "$OUT/gv04.log" || held=0; done
if { [ $code = 3 ] && grep -qx 'SUBSET PASS' "$OUT/gv04.log"; } || { [ $code = 1 ] && [ $held = 1 ] && [ -z "$others" ]; }; then
  echo "PASS gv04 ($(grep -E '^PASS' "$OUT/gv04.log" | cut -d' ' -f2 | tr '\n' ' '))"
else bad gv04 "exit $code; $(grep -E '^(FAIL|SETUP)' "$OUT/gv04.log" | head -n 4 | cut -c1-400 | tr '\n' ' ')"; fi
GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
else bad g0 "exit $code; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 6 | cut -c1-400)"; fi
facts
[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
