#!/usr/bin/env bash
# GV.18 gate (vault spec/items/GV.18.md): audit_replay on the model store. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject starts
#    "GV.18 oracle" (GV18_SPEC overrides), and no #[test] or #[cfg(test)] line was added or removed in another .rs file.
#  1 change_set since ba7cb77: only moirai-interp/examples/audit_replay.rs, moirai-interp/examples/audit_replay/*.rs,
#    adapters/audit/src/**.rs, moirai-interp/Cargo.toml, Cargo.lock and this item's oracle files; in adapters/audit/src
#    the removed and added lines are the same once "pub ", "pub(crate) " and "pub(super) " are taken out.
#  2 deps: Cargo.lock has the same packages and versions as at ba7cb77; a line added to a Cargo.toml is an
#    [[example]] entry, a name, a required-features, a comment or blank.
#  3 reuse: the replayer's sources (examples/audit_replay.rs and examples/audit_replay/*.rs) exist, name moirai_audit,
#    chain_start, checkpoint_bytes and version_digest, define no fn of the names record_bytes, line, chain_start,
#    checkpoint_bytes, payload_v1 or version_digest, hold no "detune-history-" or "detune-version" tag, and name no
#    moirai_network, moirai_netstack*, rusqlite or zenoh.
#  4 fmt: rustfmt --check on the changed .rs files outside tests/.
#  5 build: the launcher's build command (ledgera-detune run/participant_images.py), with -j 2 and --locked:
#    cargo build --release -p moirai-interp --features network --example model_node --example audit_replay.
#  6 replay: tests/gv18/replay.py on those two release binaries, in a network namespace with only loopback, as a
#    user who is not root: 9 cases (its header). GV18_CASES is not read: the cases run together on one history.
#  7 g0 (full run only): GV.00's gate with nothing set (GV00_SPEC=4146aec), read as tests/gv17/gate.sh reads it:
#    GATE PASS, or its http part failed only by NW.39's re-ruling. Its names part is the workspace suite
#    (log: $OUT/g0/names/workspace.log).
# --subset runs 0 to 6 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The full run exits 0
# with GATE PASS only when 0 to 7 pass. Exit 1 when a check fails or is not run, 2 on a set-up error.
# GV18_ONLY (comma list of check names) runs those only and never passes (arms). Takes cargo.lock and nodes.lock
# itself, and G0 takes them too: never wrap it in either. Run the full gate while no other lane builds.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=ba7cb77
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV18_OUT:-$LOCKS/GV.18/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
ONLY=${GV18_ONLY:-}
touched() { find moirai-protocol moirai-governance adapters moirai-interp tools -name '*.rs' -not -path '*/target/*' -exec touch {} + 2>/dev/null; }
export -f touched
cargo_() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" bash -c 'touched; exec timeout 2400 nice -n 10 cargo "$@"' cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: GV18_ONLY=$ONLY"; fail=1; return 1; }; }
[ -z "$ONLY" ] || [ $SUBSET = 1 ] || { echo "SETUP: GV18_ONLY goes with --subset"; exit 2; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
other=$(grep -lE 'moirai-lanes/' "$CARGO_TARGET_DIR"/{debug,release}/deps/*.d 2>/dev/null | xargs -r grep -hoE '/[^ :]*moirai-lanes/[^ /]+/moirai-model-plane' | grep -vxF "$ROOT" | sort -u | head -n 3)
[ -z "$other" ] || { echo "SETUP: $CARGO_TARGET_DIR holds builds of $other: cargo clean -p those crates first"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"
echo "free at start: $free GB" > "$OUT/free.txt"
SPEC=${GV18_SPEC:-$(git log -1 --format=%H --grep='^GV\.18 oracle')}
changes() { { git diff --name-only "$BASE" -- "$@"; git ls-files --others --exclude-standard -- "$@"; } | sort -u; }
SOURCES="moirai-interp/examples/audit_replay.rs moirai-interp/examples/audit_replay"

# 0
if on oracle_unchanged; then
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no GV.18 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
vis() { git diff -U0 "$BASE" -- adapters/audit/src | grep -vE '^(\+\+\+|---) ' | grep -E "^[$1]" | cut -c2- | sed -E 's/(^|[^A-Za-z0-9_])pub(\((crate|super)\))? /\1/' | sort; }
if on change_set; then
  stray=$(changes . | grep -vE '^(moirai-interp/examples/audit_replay\.rs|moirai-interp/examples/audit_replay/[^/]+\.rs|adapters/audit/src/.+\.rs|moirai-interp/Cargo\.toml|Cargo\.lock|tests/gv18/(gate\.sh|replay\.py))$')
  new=$(git ls-files --others --exclude-standard -- adapters/audit/src)
  if [ -z "$stray$new" ] && [ "$(vis -)" = "$(vis +)" ]; then echo "PASS change_set ($(changes . | grep -c .) files since $BASE)"
  else bad change_set "outside the registered paths: $(echo $stray $new | head -c 600); adapters/audit/src beyond visibility: $(diff <(vis -) <(vis +) | head -n 4 | tr '\n' ' ' | cut -c1-400)"; fi
fi

# 2
if on deps; then
  pkgs() { grep -E '^(name|version) = ' | paste - - | sort; }
  lock=$(diff <(git show "$BASE:Cargo.lock" | pkgs) <(pkgs < Cargo.lock) | head -n 3)
  added=$(git diff "$BASE" -- '*Cargo.toml' | grep -E '^\+' | grep -vE '^\+\+\+ ' | grep -vE '^\+(\[\[example\]\]|name = "audit_replay"|required-features = \[[^]]*\]|\s*#.*|\s*)$')
  if [ -z "$lock$added" ]; then echo "PASS deps"
  else bad deps "lock: $lock; added: $(echo $added | head -c 400)"; fi
fi

# 3
if on reuse; then
  files=$(find $SOURCES -name '*.rs' 2>/dev/null | sort)
  why=""
  [ -f moirai-interp/examples/audit_replay.rs ] || why="no moirai-interp/examples/audit_replay.rs;"
  if [ -n "$files" ]; then
    # shellcheck disable=SC2086
    all=$(cat $files)
    for w in moirai_audit chain_start checkpoint_bytes version_digest; do grep -qw "$w" <<<"$all" || why="$why does not name $w;"; done
    def=$(grep -nE '\bfn (record_bytes|line|chain_start|checkpoint_bytes|payload_v1|version_digest)\b' $files | head -n 3)
    tag=$(grep -nE 'detune-history-|detune-version' $files | head -n 3)
    far=$(grep -nE '\b(moirai_network|moirai_netstack[a-z_]*|rusqlite|zenoh)\b' $files | head -n 3)
    [ -z "$def$tag$far" ] || why="$why defines: $def; tags: $tag; names: $far"
  fi
  if [ -z "$why" ]; then echo "PASS reuse ($(echo $files | wc -w) files)"; else bad reuse "$(echo $why | head -c 600)"; fi
fi

# 4
if on fmt; then
  files=$(changes . | grep -E '\.rs$' | grep -vE '(^|/)tests/' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
  # shellcheck disable=SC2086
  out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
  if [ $code = 0 ]; then echo "PASS fmt ($(echo $files | wc -w) files)"; else bad fmt "$(head -n 3 <<<"$out")"; fi
fi

# 5
R=$CARGO_TARGET_DIR/release/examples
built=0
if on build; then
  cargo_ build --release -j 2 --locked -p moirai-interp --features network --example model_node --example audit_replay > "$OUT/build.log" 2>&1; code=$?
  if [ $code = 0 ] && [ -x "$R/model_node" ] && [ -x "$R/audit_replay" ]; then
    built=1; sha256sum "$R/model_node" "$R/audit_replay" > "$OUT/binaries.sha256"
    echo "PASS build ($(cut -c1-12 "$OUT/binaries.sha256" | tr '\n' ' '))"
  else bad build "exit $code; $(grep -E '^error' -A2 "$OUT/build.log" | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 6
if on replay; then
  if [ $built = 0 ]; then bad replay "no release model_node and audit_replay of this tree (build)"
  elif ! cargo_ build -j 2 --locked -p moirai-governance --example gov_bootstrap > "$OUT/bootstrap.log" 2>&1; then
    bad replay "gov_bootstrap does not build: $(grep -E '^error' "$OUT/bootstrap.log" | head -n 2 | tr '\n' ' ')"
  else
    flock "$LOCKS/nodes.lock" timeout 1200 unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' \
      unshare --user --map-user="$(id -u)" --map-group="$(id -g)" \
      python3 -I -B tests/gv18/replay.py --node "$R/model_node" --replayer "$R/audit_replay" --out "$OUT/replay" \
      --ops tests/gv00/model-ops.json --descriptor moirai-interp/tests/fixtures/json.metamodel.json \
      --bootstrap "$CARGO_TARGET_DIR/debug/examples/gov_bootstrap" > "$OUT/replay.log" 2>&1; code=$?
    [ $code = 2 ] && { echo "SETUP: replay: $(grep SETUP "$OUT/replay.log" | head -n 2 | cut -c1-600 | tr '\n' ' ')"; exit 2; }
    grep -E '^GV18 replay ' "$OUT/replay.log" | cut -c1-300 | sed 's/^/  /'
    n=$(grep -cE '^GV18 replay [a-z0-9_]+ PASS$' "$OUT/replay.log")
    if [ $code = 0 ] && [ "$n" = 9 ]; then echo "PASS replay (9 cases)"; else bad replay "exit $code; $n of 9 pass"; fi
  fi
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN g0: subset (the full run's)"
  echo "GV18_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 7
if on g0; then
  touched
  GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
  held=1; for c in oracle_unchanged port_bytes names cluster editor; do grep -qE "^PASS $c( |$)" "$OUT/g0.log" || held=0; done
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/g0.log" | grep -vE '^FAIL http:|^NOT RUN cost:')
  python3 -I -B tests/nw39/g0_reread.py "$OUT/g0" > "$OUT/g0_reread.log" 2>&1; rc=$?
  sed 's/^/  /' "$OUT/g0_reread.log"
  if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  elif [ $code = 1 ] && [ $held = 1 ] && [ -z "$others" ] && [ $rc = 0 ]; then
    echo "PASS g0 (re-ruled by NW.39: http differs only by join refusals; $(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad g0 "exit $code; reread exit $rc; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
fi
echo "free at the end: $(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9) GB" >> "$OUT/free.txt"

echo "GV18_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
