#!/usr/bin/env bash
# GV.05 gate (vault spec/items/GV.05.md, step S5 of plan D3): the model editor's e2e files under
# MOIRAI_GOVERNANCE=lite, each replica a founder of its session's genesis, pass as at off, and the
# lite receive costs at most 4.0 times off's. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: tests/gv05 and moirai-interp/tests/gv05_cost.rs as at the last commit of
#    this file (GV05_SPEC overrides).
#  1 change_set: since 94f9e9b only this oracle (tests/gv05/**, moirai-interp/tests/gv05_cost.rs,
#    moirai-interp/Cargo.toml) and GV.04's implementation paths (adapters/governed/** and
#    adapters/interp/** outside their tests/, moirai-interp/examples/model_node.rs, Cargo.lock,
#    moirai-protocol/src/replica.rs).
#  2 founders: tests/gv05/founders.py, in a network namespace with only loopback.
#  3 editor_lite: tests/gv05/editor_arm.sh off, then lite, on this model_node, the editor at
#    9542ab6 with a clean tracked tree; judged by tests/gv05/compare.py (one known race there; round 2
#    rulings R1, ED.20 E1 by design with its cause shown, and R2, short-lived nodes, 2026-11-29T14:49:13+01:00).
#  4 cost: moirai-interp's gv05_cost (release, --ignored) under cargo.lock and nodes.lock with no
#    cargo, rustc, model_node or moirai-bootnode running (else NOT RUN, which fails).
#  5 gv04 (full run only): GV04_SPEC=188e5b8 bash tests/gv04/gate.sh --subset ends SUBSET PASS, or
#    its only FAIL is change_set and names nothing but this oracle's paths.
#  6 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh, exit 0 with GATE PASS.
# Writes $OUT/facts.json: the editor table, the cost facts, the commits and the commands.
# --subset runs 0 to 4 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof).
# The full run exits 0 only when 0 to 6 pass. Exit 1 when a check fails (or, in the full run, is
# not run), 2 on a set-up error. Takes cargo.lock and nodes.lock itself: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/gv05
BASE=94f9e9b
EDITOR_HEAD=9542ab6
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV05_OUT:-$LOCKS/GV.05/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/GV.05/target}
T=$CARGO_TARGET_DIR/debug
EDITOR=${GV05_EDITOR:-$ROOT/../model-editor}
ORACLE="$HERE moirai-interp/tests/gv05_cost.rs"
COST=gv05_lite_receive_cost_within_the_registered_bound
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
ns() { flock "$LOCKS/nodes.lock" timeout "$1" unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' "${@:2}"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
ehead=$(git -C "$EDITOR" rev-parse HEAD 2>/dev/null)
[[ "$ehead" == "$EDITOR_HEAD"* ]] && [ -z "$(git -C "$EDITOR" status --porcelain --untracked-files=no)" ] \
  || { echo "SETUP: the editor at $EDITOR is not $EDITOR_HEAD with a clean tracked tree (HEAD ${ehead:-none})"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"

# 0
SPEC=${GV05_SPEC:-$(git log -1 --format=%H -- "$HERE/gate.sh")}
# shellcheck disable=SC2086
changed=$( { git diff --name-only "$SPEC" -- $ORACLE; git ls-files --others --exclude-standard -- $ORACLE; } | sort -u)
if [ -n "$SPEC" ] && [ -z "$changed" ]; then echo "PASS oracle_unchanged ($SPEC)"
else bad oracle_unchanged "since ${SPEC:-no commit}: $(echo $changed | head -c 400)"; fi

# 1
files=$( { git diff --name-only "$BASE" --; git ls-files --others --exclude-standard; } | sort -u)
outside=$( { grep -vE '^(tests/gv05/.*|moirai-interp/tests/gv05_cost\.rs|moirai-interp/Cargo\.toml|adapters/(governed|interp)/.*|moirai-interp/examples/model_node\.rs|Cargo\.lock|moirai-protocol/src/replica\.rs)$' <<<"$files"; grep -E '^adapters/[^/]+/tests/' <<<"$files"; } | sort -u)
if [ -z "$outside" ]; then echo "PASS change_set ($(grep -c . <<<"$files") files since $BASE)"
else bad change_set "outside the registered paths: $(echo $outside | head -c 600)"; fi

# builds
{ cargo_ build -j 2 --locked -p moirai-interp --features network --example model_node \
  && cargo_ build -j 2 --locked -p moirai-governance --example gov_bootstrap \
  && cargo_ test -j 2 --locked --release -p moirai-interp --features network --test gv05_cost --no-run --message-format=json > "$OUT/cost-build.json"; } > "$OUT/build.log" 2>&1 \
  || { echo "SETUP: a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
CBIN=$(grep -o '"executable":"[^"]*gv05_cost[^"]*"' "$OUT/cost-build.json" | tail -n 1 | cut -d'"' -f4)
[ -x "$CBIN" ] || { echo "SETUP: no gv05_cost test binary in $OUT/cost-build.json"; exit 2; }
sha256sum "$T/examples/model_node" "$T/examples/gov_bootstrap" "$CBIN" > "$OUT/binaries.sha256"

# 2
ns 600 python3 -I -B "$HERE/founders.py" --out "$OUT/founders" --node "$T/examples/model_node" \
  --bootstrap "$T/examples/gov_bootstrap" > "$OUT/founders.log" 2>&1; code=$?
[ $code = 2 ] && { echo "SETUP: founders.py: $(grep -E 'SETUP|Error' "$OUT/founders.log" | head -n 3 | cut -c1-600)"; exit 2; }
if [ $code = 0 ] && grep -qx 'GV05 FOUNDERS OK' "$OUT/founders.log"; then echo "PASS founders ($(grep -c ' PASS$' "$OUT/founders.log") groups)"
else bad founders "exit $code; $(grep -E '^GV05 founders .* FAIL' "$OUT/founders.log" | head -n 3 | cut -c1-500 | tr '\n' ' ')"; fi

# 3
for mode in off lite; do
  bash "$HERE/editor_arm.sh" "$mode" "$OUT/$mode" "$T/examples/model_node" > "$OUT/arm-$mode.log" 2>&1 \
    || { echo "SETUP: editor_arm.sh $mode: $(tail -n 2 "$OUT/arm-$mode.log")"; exit 2; }
done
python3 -I -B "$HERE/compare.py" --off "$OUT/off" --lite "$OUT/lite" --facts "$OUT/editor-facts.json" > "$OUT/editor.log" 2>&1; code=$?
[ $code = 2 ] && { echo "SETUP: compare.py: $(grep -E 'SETUP|Error' "$OUT/editor.log" | head -n 3 | cut -c1-600)"; exit 2; }
if [ $code = 0 ] && grep -qx 'GV05 EDITOR OK' "$OUT/editor.log"; then echo "PASS editor_lite ($(grep -c '^GV05 editor .* off ' "$OUT/editor.log") files; $(grep -c '^GV05 editor BY DESIGN' "$OUT/editor.log") by design, $(grep -c '^GV05 editor EXEMPT' "$OUT/editor.log") exempt nodes; $(python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print(d["green_at_off"], "tests green at off,", d["nodes"]["lite"], "lite nodes")' "$OUT/editor-facts.json"))"
else bad editor_lite "exit $code; $(grep -c '^GV05 editor FAIL' "$OUT/editor.log") failures: $(grep '^GV05 editor FAIL' "$OUT/editor.log" | head -n 4 | cut -c1-400 | tr '\n' ' ')"; fi

# 4
flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" bash -c '
  busy=$(for p in cargo rustc model_node moirai-bootnode; do pgrep -x "$p" > /dev/null && printf "%s " "$p"; done)
  [ -z "$busy" ] || { echo "BUSY: $busy"; exit 9; }
  echo "uptime: $(uptime)"
  GV05_COST_OUT="$1" exec "$2" --ignored --exact "$3" --nocapture --test-threads=1' _ "$OUT/cost.json" "$CBIN" "$COST" > "$OUT/cost.log" 2>&1; code=$?
if [ $code = 9 ]; then echo "NOT RUN cost: not quiet, $(grep '^BUSY' "$OUT/cost.log")"; fail=1
elif [ $code = 0 ] && grep -q '^test result: ok. 1 passed; 0 failed' "$OUT/cost.log"; then echo "PASS cost ($(grep -E '^GV05 COST [a-z"]+ median_ratio' "$OUT/cost.log" | cut -d' ' -f3- | tr '\n' ';'))"
else bad cost "exit $code; $(grep -E 'median_ratio|panicked|is over' "$OUT/cost.log" | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi

facts() {
  python3 -I - "$OUT" "$ehead" <<'PY'
import json, sys
from pathlib import Path
out = Path(sys.argv[1])
read = lambda name: json.loads((out / name).read_text()) if (out / name).is_file() else None
(out / "facts.json").write_text(json.dumps({
    "item": "GV.05", "registered_at": "2026-11-29T11:53:46+01:00", "rulings_registered_at": "2026-11-29T14:49:13+01:00", "commit": (out / "head.txt").read_text().strip(),
    "base": "94f9e9b", "editor_head": sys.argv[2], "binaries": (out / "binaries.sha256").read_text().splitlines(),
    "editor": read("editor-facts.json"), "cost": read("cost.json"), "cost_bound": 4.0,
    "commands": {"subset": "bash tests/gv05/gate.sh --subset", "full": "bash tests/gv05/gate.sh",
                 "arm": "bash tests/gv05/editor_arm.sh off|lite <out> <model_node>",
                 "cost": "GV05_COST_OUT=<file> <gv05_cost release test binary> --ignored --exact gv05_lite_receive_cost_within_the_registered_bound --nocapture --test-threads=1"},
}, indent=2))
PY
}

# 5, 6
if [ $SUBSET = 1 ]; then
  echo "NOT RUN gv04, g0: subset (the full run's)"
  facts
  [ "$fail" = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi
GV04_SPEC=188e5b8 GV04_OUT="$OUT/gv04" bash tests/gv04/gate.sh --subset > "$OUT/gv04.log" 2>&1; code=$?
fails=$(grep -E '^(FAIL|SETUP)' "$OUT/gv04.log")
ours=1
if [ $code = 1 ] && [ "$(grep -c . <<<"$fails")" = 1 ] && [[ "$fails" == "FAIL change_set: outside the registered paths: "* ]]; then
  read -ra toks <<<"${fails#FAIL change_set: outside the registered paths: }"
  last=$(( ${#toks[@]} - 1 ))
  for i in "${!toks[@]}"; do t=${toks[$i]}
    [[ "$t" =~ ^(tests/gv05/.+|moirai-interp/tests/gv05_cost\.rs)$ ]] && continue
    # GV.04 cuts the list at 600 bytes: its last token may be the start of one of ours
    [ "$i" = "$last" ] && { [[ "tests/gv05/" == "$t"* ]] || [[ "moirai-interp/tests/gv05_cost.rs" == "$t"* ]]; } && continue
    ours=0
  done
else ours=0; fi
if { [ $code = 3 ] && grep -qx 'SUBSET PASS' "$OUT/gv04.log"; } || [ $ours = 1 ]; then echo "PASS gv04 ($(grep -E '^PASS' "$OUT/gv04.log" | cut -d' ' -f2 | tr '\n' ' '); its change_set lists only GV.05's oracle)"
else bad gv04 "exit $code; $(echo "$fails" | head -n 4 | cut -c1-400)"; fi
GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
else bad g0 "exit $code; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 6 | cut -c1-400)"; fi
facts
[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
