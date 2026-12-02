#!/usr/bin/env bash
# NW.32 gate, round 2 (vault spec/items/NW.32.md, section "Round 2"): on the lane after merging
# the netstack PR line 699712e (NW.32a), model_node, moirai-interp (feature network) and
# moirai-netstack-interp link no moirai-network; Discovery from moirai-netstack-transport,
# DashboardSink from moirai-netstack-start, QueryableLog from moirai-state-json; model_node's
# bootnode and dashboard records equal model_node at 853b46f's. Checks, each PASS or FAIL:
#  1 change_set: 699712e merged; its incoming files (a0165bd..699712e) equal 699712e's but the
#    lock, the root manifest and moirai-netstack-http/src/lib.rs (every line from 853b46f's or
#    699712e's file, every line either side added kept); the root manifest is 853b46f's with
#    moirai-state-json added to members; other changes since 853b46f only in ALLOWED; no
#    #[test] or #[cfg(test)] line added or removed there; the oracle files as at this commit.
#  2 lock: no 853b46f entry lost or moved; the one added entry is moirai-state-json.
#  3 no_network_dep: no moirai-network in the normal and build trees of moirai-interp
#    --features network and of moirai-netstack-interp.
#  4 structure: model_node (debug, nm -C) holds no moirai_network:: symbol and holds
#    <moirai_netstack_transport::..Discovery>::spawn, <moirai_netstack_start::..DashboardSink<..>>::spawn
#    and <.. as moirai_state_json::..QueryableLog>::query_state_json.
#  5 state_json: moirai-state-json is Cargo.toml and src/lib.rs, its direct normal deps are
#    moirai-protocol and serde_json; moirai-network/src/query.rs re-exports it, defines no trait.
#  6 oracle_tests: the three nw32 tests ok, by name.
#  7 regression_by_name: every name ok at 853b46f or at 699712e (base-853b46f-names.txt, the
#    re-ruled nw31i name replaced by its NW.32a replacement) ok in the workspace run or in the
#    nw31i_start run of moirai-netstack-start alone (its default features).
#  8 nw32a_e2e: tests/nw32a/gate.sh (NW32A_QUICK=1, targets of its own) prints PASS node_builds,
#    PASS record_shape, PASS bootnode_builds and PASS e2e.
#  9 fmt: rustfmt --check on every changed .rs file outside tests folders.
# Exit 0 only when all pass, 1 when one fails, 2 on a set-up error. Takes cargo.lock and then
# nodes.lock itself: never wrap it in either. NW32_QUICK=1 runs the nw32 test target only, marks
# 7 NOT RUN and never passes. NW32_PREFIX (calibration only) replaces the three crate names of 4.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
HERE=tests/nw32
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${NW32_OUT:-$LOCKS/NW.32/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/NW.32/target}
export TMPDIR=$LOCKS/NW.27/work/nw32
export ED16A_DESCRIPTOR=$ROOT/moirai-interp/tests/fixtures/ed16a/notation.metamodel.json
export NW27_LOOPBACK_SHIM=$LOCKS/NW.32/loopback.so
T=$CARGO_TARGET_DIR/debug
BASE=853b46f; PR=699712e; PR_BASE=a0165bd
NAMES=$HERE/base-853b46f-names.txt
RERULED="nw31i_start tests/nw31i_start.rs nw31i_unsupported_variables_are_start_errors"
NEW_NAME="nw31i_start tests/nw31i_start.rs nw32a_default_features_refuse_bootnode_url_and_dashboard_url_and_ignore_the_other_two"
# ok at a0165bd, superseded in model-store before 853b46f (ECM2f moved the first, NW.31y 672b840 renamed the second):
SUPERSEDED="moirai_crdt src/lib.rs list::nested_list::tests::concurrent_update_delete_insert_2
nw31a_wire_v1 tests/nw31a_wire_v1.rs every_601c887_frame_decodes_to_its_variant_and_re_encodes_byte_identical"
REF_BIN=${NW32_REF_BIN:-$LOCKS/bin/model_node-853b46f}
REF_SHA=5f1e630402a7527f3fc5c7ef1a21d38fea0639f2c0cc0841693255df895264f6
X_REF_BIN=$LOCKS/bin/model_node-b35602e
X_REF_SHA=4258d22d7d687019dff301cafea2549c02c74eae7c9ca2b594bcaa3bf8734bf6
ORACLE="$HERE moirai-interp/tests/nw32_bootnode_dashboard.rs"
HTTP=moirai-netstack-http/src/lib.rs
ALLOWED='^(moirai-interp/examples/model_node\.rs|moirai-interp/src/(network|lib)\.rs|moirai-interp/Cargo\.toml|adapters/interp/(src/.*|Cargo\.toml)|moirai-state-json/(src/.*|Cargo\.toml)|moirai-network/src/query\.rs|moirai-network/Cargo\.toml|Cargo\.toml|Cargo\.lock|README\.md)$'
UNSET=(-u MOIRAI_TRANSPORT -u ZENOH_SCOUTING -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG -u BOOTNODE_URL -u PEERS -u RUST_LOG -u DASHBOARD_URL -u SESSION_ID -u ADVERTISE_ADDR -u RECONCILE_SECS)
for c in "$BASE" "$PR" "$PR_BASE"; do git cat-file -e "$c^{commit}" || { echo "SETUP: $c is not in this repository"; exit 2; }; done
mkdir -p "$OUT" "$TMPDIR" "$CARGO_TARGET_DIR" || exit 2
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
git rev-parse HEAD > "$OUT/head.txt"
[ -e target ] || ln -s "$CARGO_TARGET_DIR" target || exit 2
flock "$LOCKS/cargo.lock" nice -n 10 cargo build -j 2 --locked --workspace --bins --examples > "$OUT/build.log" 2>&1 \
  || { echo "SETUP: build failed, see $OUT/build.log"; tail -n 20 "$OUT/build.log"; exit 2; }
sha256sum "$T/examples/model_node" > "$OUT/model_node.sha256"

structure() {
  nm -C --defined-only "$T/examples/model_node" > "$OUT/symbols.txt" 2>/dev/null || { echo "SETUP: nm failed"; exit 2; }
  local old need="" p
  old=$(grep -c 'moirai_network::' "$OUT/symbols.txt")
  [ -n "${NW32_PREFIX:-}" ] && old=0
  for p in "<${NW32_PREFIX:-moirai_netstack_transport}::([a-z_]+::)*Discovery>::spawn$" \
           "<${NW32_PREFIX:-moirai_netstack_start}::([a-z_]+::)*DashboardSink<.*>>::spawn$" \
           " as ${NW32_PREFIX:-moirai_state_json}::([a-z_]+::)*QueryableLog>::query_state_json$"; do
    grep -qE "$p" "$OUT/symbols.txt" || need="$need [$p]"
  done
  if [ "$old" = 0 ] && [ -z "$need" ]; then echo "PASS structure"
  else bad structure "$old moirai_network:: symbols; missing:$need"; fi
}
if [ "${NW32_STRUCTURE_ONLY:-}" = 1 ]; then structure; [ "$fail" = 0 ] && exit 3; exit 1; fi

# 1
incoming=$(git diff --name-only "$PR_BASE" "$PR")
changed=$( { git diff --name-only "$BASE"; git ls-files --others --exclude-standard; } | sort -u | grep -vE "^($HERE/|moirai-interp/tests/nw32_bootnode_dashboard\.rs$)")
own=$(comm -23 <(echo "$changed") <(echo "$incoming" | sort -u))
why=""
git merge-base --is-ancestor "$PR" HEAD || why="$why [$PR is not merged]"
outside=$(grep -vE "$ALLOWED" <<<"$own")
[ -n "$outside" ] && why="$why [outside the scope: $(echo $outside | head -c 500)]"
# shellcheck disable=SC2046
notpr=$( { git diff --name-only "$PR" -- $(grep -vxE "Cargo\.lock|Cargo\.toml|$HTTP" <<<"$incoming"); } | sort -u)
[ -n "$notpr" ] && why="$why [incoming files not as at $PR: $(echo $notpr | head -c 500)]"
if [ -f "$HTTP" ]; then
  extra=$(comm -23 <(sort -u "$HTTP") <( { git show "$BASE:$HTTP"; git show "$PR:$HTTP"; } | sort -u))
  [ -n "$extra" ] && why="$why [$HTTP lines in neither side: $(echo $extra | head -c 300)]"
  kept=$( { git diff -U0 "$PR_BASE" "$PR" -- "$HTTP"; git diff -U0 "$PR_BASE" "$BASE" -- "$HTTP"; } | grep -E '^\+[^+]' | cut -c2- | sort -u | while IFS= read -r l; do grep -qxF -- "$l" "$HTTP" || echo "$l"; done)
  [ -n "$kept" ] && why="$why [$HTTP drops added lines: $(echo $kept | head -c 300)]"
else why="$why [$HTTP missing]"; fi
m=$(git show "$BASE:Cargo.toml" | python3 -I -c '
import sys, tomllib
old = tomllib.loads(sys.stdin.read()); new = tomllib.load(open("Cargo.toml", "rb"))
om, nm = old["workspace"].pop("members"), new["workspace"].pop("members")
print("" if old == new and sorted(nm) == sorted(om + ["moirai-state-json"]) else "root Cargo.toml is not 853b46f with moirai-state-json in members")' 2>&1)
[ -n "$m" ] && why="$why [$m]"
inline=$(grep -E '\.rs$' <<<"$own" | while read -r f; do
  diff -q <(git show "$BASE:$f" 2>/dev/null | grep -E '#\[(cfg\(test\)|test)\]') <(grep -E '#\[(cfg\(test\)|test)\]' "$f" 2>/dev/null) > /dev/null || echo "$f"; done)
[ -n "$inline" ] && why="$why [test lines changed in: $(echo $inline)]"
SPEC=${NW32_SPEC:-$(git log -1 --format=%H -- "$HERE/gate.sh")}
# shellcheck disable=SC2086
oracle=$( { git diff --name-only "$SPEC" -- $ORACLE; git ls-files --others --exclude-standard -- $ORACLE; } | sort -u)
[ -n "$oracle" ] && why="$why [oracle changed since $SPEC: $(echo $oracle | head -c 300)]"
if [ -z "$why" ]; then echo "PASS change_set"; else bad change_set "$why"; fi

# 2
entries() { awk '/^name = /{n=$3} /^version = /{print n, $3}' | sort -u; }
registry() { awk '/^\[\[package\]\]/{if(n!="" && s!="") print n, v; n=""; v=""; s=""} /^name = /{n=$3} /^version = /{v=$3} /^source = /{s=$3} END{if(n!="" && s!="") print n, v}' | sort -u; }
lost=$(comm -23 <(git show "$BASE:Cargo.lock" | entries) <(entries < Cargo.lock))
added=$(comm -13 <(git show "$BASE:Cargo.lock" | entries) <(entries < Cargo.lock) | cut -d' ' -f1)
radded=$(comm -13 <(git show "$BASE:Cargo.lock" | registry) <(registry < Cargo.lock))
if [ -z "$lost$radded" ] && [ "$added" = '"moirai-state-json"' ]; then echo "PASS lock"
else bad lock "lost: $(echo $lost | head -c 300); added: $(echo $added | head -c 300); registry added: $(echo $radded | head -c 300)"; fi

# 3
deps=""
for p in "-p moirai-interp --features network" "-p moirai-netstack-interp"; do
  # shellcheck disable=SC2086
  cargo tree --locked -e normal,build $p --prefix none > "$OUT/tree.txt" 2>&1 || { echo "SETUP: cargo tree $p failed"; exit 2; }
  grep -q '^moirai-network ' "$OUT/tree.txt" && deps="$deps [$p]"
done
if [ -z "$deps" ]; then echo "PASS no_network_dep"; else bad no_network_dep "moirai-network in the normal tree of:$deps"; fi

# 4
structure

# 5
why=""
files=$( { git ls-files -- moirai-state-json; git ls-files --others --exclude-standard -- moirai-state-json; } | sort -u | tr '\n' ' ')
[ "$files" = "moirai-state-json/Cargo.toml moirai-state-json/src/lib.rs " ] || why="$why [files: $files]"
if d=$(cargo tree --locked -e normal -p moirai-state-json --depth 1 --prefix none 2>&1); then
  d=$(tail -n +2 <<<"$d" | cut -d' ' -f1 | sort -u | tr '\n' ' ')
  [ "$d" = "moirai-protocol serde_json " ] || why="$why [direct deps: $d]"
else why="$why [no package moirai-state-json]"; fi
q=moirai-network/src/query.rs
grep -qE '^pub use moirai_state_json::' "$q" && ! grep -qE '^[[:space:]]*pub trait ' "$q" || why="$why [$q does not re-export moirai_state_json or defines a trait]"
if [ -z "$why" ]; then echo "PASS state_json"; else bad state_json "$why"; fi

# 6, 7
for b in "$REF_BIN:$REF_SHA" "$X_REF_BIN:$X_REF_SHA"; do
  [ -f "${b%%:*}" ] && [ "$(sha256sum < "${b%%:*}" | cut -c1-64)" = "${b##*:}" ] || { echo "SETUP: ${b%%:*} is not the pinned reference model_node"; exit 2; }
done
cc -shared -fPIC -O2 -o "$NW27_LOOPBACK_SHIM" tests/nw31y/loopback.c -ldl || { echo "SETUP: the loopback adapter does not build"; exit 2; }
export MOIRAI_E2E_INTERP_NODE_BIN=$T/examples/model_node MOIRAI_E2E_ROUTER_BIN=$T/moirai-router NW31I_ROUTER_BIN=$T/moirai-netstack-router \
  MOIRAI_E2E_RELAY_BIN=$T/moirai-relay MOIRAI_E2E_BOOTNODE_BIN=$T/moirai-bootnode NW31X_REF_BIN=$X_REF_BIN NW32_REF_BIN=$REF_BIN
run=(--workspace)
[ "${NW32_QUICK:-}" = 1 ] && run=(-p moirai-interp --test nw32_bootnode_dashboard)
env "${UNSET[@]}" flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo test -j 2 --locked --no-fail-fast "${run[@]}" -- --test-threads=1 > "$OUT/workspace.log" 2>&1
echo "RUN-EXIT $?" >> "$OUT/workspace.log"
: > "$OUT/start.log"
if [ "${NW32_QUICK:-}" != 1 ]; then
  # moirai-netstack-start alone, its default features, as NW.32a's replacement test is ruled (a workspace run unifies features)
  env "${UNSET[@]}" flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo test -j 2 --locked --no-fail-fast -p moirai-netstack-start --test nw31i_start -- --test-threads=1 > "$OUT/start.log" 2>&1
  echo "RUN-EXIT $?" >> "$OUT/start.log"
fi
bash tests/nw31o/names.sh < "$OUT/workspace.log" > "$OUT/workspace-names.txt"
bash tests/nw31o/names.sh < "$OUT/start.log" > "$OUT/start-names.txt"
echo "run: ok $(wc -l < "$OUT/workspace-names.txt"), FAILED $(grep -cE '^test .* \.\.\. FAILED$' "$OUT/workspace.log"); start run: ok $(wc -l < "$OUT/start-names.txt"), FAILED $(grep -cE '^test .* \.\.\. FAILED$' "$OUT/start.log")"
want=$( { grep -vxF "$RERULED" "$NAMES"; echo "$NEW_NAME"; } | sort -u)
at_pr=$( { git show "$PR:tests/nw32a/names-a0165bd.txt"; git show "$PR:tests/nw32a/names-bootnode-853b46f.txt"; } | grep -vxF "$RERULED" | grep -vxF "$SUPERSEDED" | sort -u)
uncovered=$(comm -23 <(echo "$at_pr") <(echo "$want"))
[ -z "$uncovered" ] || { echo "SETUP: names ok at $PR not in the wanted set: $uncovered"; exit 2; }
oks=$(sort -u "$OUT/workspace-names.txt" "$OUT/start-names.txt")
want3=$(sort -u <<'EOF'
nw32_bootnode_dashboard nw32_bootnode_registration_reconcile_and_leave_equal_853b46f
nw32_bootnode_dashboard nw32_bootnode_defaults_and_advertise_addr_equal_853b46f
nw32_bootnode_dashboard nw32_dashboard_records_equal_853b46f
EOF
)
missing=$(comm -23 <(echo "$want3") <(awk '{print $1, $NF}' "$OUT/workspace-names.txt" | sort -u))
if [ -z "$missing" ]; then echo "PASS oracle_tests (3 of 3)"
else bad oracle_tests "$(echo "$missing" | grep -c .) of 3 not ok: $(echo $missing | head -c 400)"; fi
if [ "${NW32_QUICK:-}" = 1 ]; then echo "NOT RUN regression_by_name (NW32_QUICK)"; fail=1
else
  lost=$(comm -23 <(echo "$want") <(echo "$oks"))
  if [ -z "$lost" ]; then echo "PASS regression_by_name ($(echo "$want" | wc -l) names)"
  else bad regression_by_name "$(echo "$lost" | grep -c .) lost: $(echo $lost | head -c 1200)"; fi
fi

# 8
if [ -f tests/nw32a/gate.sh ]; then
  env "${UNSET[@]}" CARGO_TARGET_DIR="$LOCKS/NW.32/target-nw32a" NW32A_ARACHNE_TARGET="$LOCKS/NW.32/target-arachne" \
    NW32A_SCRATCH="$OUT/nw32a" NW32A_QUICK=1 bash tests/nw32a/gate.sh > "$OUT/nw32a-gate.log" 2>&1
  echo "RUN-EXIT $?" >> "$OUT/nw32a-gate.log"
  need=""
  for c in node_builds record_shape bootnode_builds e2e; do grep -qx "PASS $c" "$OUT/nw32a-gate.log" || need="$need $c"; done
  if [ -z "$need" ]; then echo "PASS nw32a_e2e"
  else bad nw32a_e2e "not PASS:$need; $(grep -E '^(FAIL|SETUP)' "$OUT/nw32a-gate.log" | head -n 4 | cut -c1-300)"; fi
else bad nw32a_e2e "no tests/nw32a/gate.sh"; fi

# 9
rs=$( { grep -E '\.rs$' <<<"$own"; grep -qxF "$HTTP" <<<"$changed" && echo "$HTTP"; } | grep -vE '(^|/)tests/' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
# shellcheck disable=SC2086
fmt=$([ -z "$rs" ] || rustfmt --edition 2024 --check $rs 2>&1)
if [ -z "$fmt" ]; then echo "PASS fmt"; else bad fmt "$(echo $fmt | head -c 400)"; fi

[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
