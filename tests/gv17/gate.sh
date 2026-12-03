#!/usr/bin/env bash
# GV.17 gate (vault spec/items/GV.17.md): the signed history a model_node writes under MOIRAI_HISTORY_DIR, from
# the rows it saved, and its end on SIGTERM. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject
#    starts "GV.17 oracle" (GV17_SPEC overrides); nothing but nodes.py and gate.sh of this item changed there since
#    a59fa86, the first one, and no #[test] or #[cfg(test)] line was added or removed in any other .rs file since a59fa86.
#  1 change_set since 5408063: only adapters/{audit,store,interp,governed}/{src/**.rs,Cargo.toml},
#    moirai-governance/src/{model,lib}.rs, moirai-interp/{Cargo.toml,examples/model_node.rs}, Cargo.lock and this item's
#    oracle files; moirai-governance gains at most one pub fn.
#  2 deps: Cargo.lock has the same packages and versions as at 5408063; a dependency line added to a Cargo.toml is a
#    path of this workspace or base64; moirai-audit reaches no moirai-network, moirai-netstack*, moirai-interp or rusqlite.
#  3 fixtures: note 28's script and its vectors are the pinned files.
#  4 fmt: rustfmt --check on the changed .rs files outside tests/.
#  5 history: adapters/audit's gv17_history (4).
#  6 nodes: tests/gv17/nodes.py on this tree's model_node, 18 checks: 16 as a plain user in a network namespace with
#    a file system of 2 MiB, 2 as root of one. GV17_NODES (comma list) picks some and never passes.
#  7 interp: every test of adapters/interp, 112 ok; gv00_port_bytes again under MOIRAI_GOVERNANCE=off.
#  8 ports: gv04_admission 10, gv06_signed 16, gv09_log_bound 3, gv10_caps 2, gv11_transfer 18, gv11_rules 2, gv19_gate 44, all ok.
#  9 st28, st27, st26 and gv16: ST.28's sends, copies, store and nodes, ST.27's rows, store and nodes, ST.26's history
#    and nodes, GV.16's version and capture, by their own gates.
# 10 gv14 and gv11, 11 gv08, 12 gv07, 13 g0 (full run only): as tests/st28/gate.sh reads them, their code
#    copied from there. G0's http has one re-ruling, NW.39's. G0's names part is the workspace suite
#    (log: $OUT/g0/names/workspace.log).
# The target is shared with other lanes: every cargo call touches the in-scope sources inside the lock, and a
# test binary of another lane in the target is a set-up error. Run the full gate while no other lane builds.
# --subset runs 0 to 9 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The full run
# exits 0 with GATE PASS only when 0 to 13 pass. Exit 1 when a check fails or is not run, 2 on a set-up error.
# GV17_ONLY (comma list of check names) runs those only and never passes (arms). Takes cargo.lock and nodes.lock
# itself, and the gates it runs take them too: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=5408063
FIRST=a59fa86
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV17_OUT:-$LOCKS/GV.17/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
ONLY=${GV17_ONLY:-}
NODES=${GV17_NODES:-}
touched() { find moirai-protocol moirai-governance adapters moirai-interp tools -name '*.rs' -not -path '*/target/*' -exec touch {} + 2>/dev/null; }
export -f touched
cargo_() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" bash -c 'touched; exec timeout 2400 nice -n 10 cargo "$@"' cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: GV17_ONLY=$ONLY"; fail=1; return 1; }; }
case "$ONLY$NODES" in "") ;; *) [ $SUBSET = 1 ] || { echo "SETUP: GV17_ONLY and GV17_NODES go with --subset"; exit 2; } ;; esac
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
other=$(grep -lE 'moirai-lanes/' "$CARGO_TARGET_DIR"/debug/deps/*.d 2>/dev/null | xargs -r grep -hoE '/[^ :]*moirai-lanes/[^ /]+/moirai-model-plane' | grep -vxF "$ROOT" | sort -u | head -n 3)
[ -z "$other" ] || { echo "SETUP: $CARGO_TARGET_DIR holds builds of $other: cargo clean -p those crates first"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT" || exit 2
git rev-parse HEAD > "$OUT/head.txt"
SPEC=${GV17_SPEC:-$(git log -1 --format=%H --grep='^GV\.17 oracle')}
changes() { { git diff --name-only "$BASE" -- "$@"; git ls-files --others --exclude-standard -- "$@"; } | sort -u; }

# A sub-gate passes on exit 3 with SUBSET PASS, or exit 1 with every named check PASS and no
# FAIL, SETUP or NOT RUN line but the allowed FAIL names and "NOT RUN ...: subset ..." or
# "NOT RUN ...: GV.._ONLY=..." or ST.._ONLY.
sub() { # name log code allowed-fail-regex check...
  local name=$1 log=$2 code=$3 allow=$4 held=1 c others; shift 4
  for c in "$@"; do grep -qE "^PASS $c( |$)" "$log" || held=0; done
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | grep -vE "^FAIL ($allow)(:|$)|^NOT RUN [^:]*: (subset|(GV|ST)[0-9]+_ONLY=)")
  if { [ "$code" = 3 ] && grep -qx 'SUBSET PASS' "$log"; } || { [ "$code" = 1 ] && [ $held = 1 ] && [ -z "$others" ]; }; then
    echo "PASS $name ($(grep -E '^PASS' "$log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad "$name" "exit $code; $(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
}

# A Rust test run (cargo arguments): every name ok. names check arguments name...
names() {
  local name=$1 target=$2 notok="" n code; shift 2
  # shellcheck disable=SC2086
  cargo_ test -j 2 --locked --no-fail-fast $target -- --test-threads=1 --show-output > "$OUT/$name.log" 2>&1; code=$?
  for n in "$@"; do grep -qx "test $n ... ok" "$OUT/$name.log" || notok="$notok $n"; done
  if [ $code = 0 ] && [ -z "$notok" ]; then echo "PASS $name ($# tests)"
  else bad "$name" "exit $code; not ok:$notok; $(grep -E '^error(\[|:)|panicked at' -A1 "$OUT/$name.log" | grep -vE '^--$' | head -n 8 | cut -c1-400 | tr '\n' ' ')"; fi
}

# 0
if on oracle_unchanged; then
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no GV.17 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git diff --name-only "$FIRST" -- tests '*/tests/*' ':(exclude)tests/gv17/nodes.py' ':(exclude)tests/gv17/gate.sh'
      git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$FIRST" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  stray=$(changes . | grep -vE '^(adapters/(audit|store|interp|governed)/(src/.+\.rs|Cargo\.toml)|moirai-governance/src/(model|lib)\.rs|moirai-interp/(Cargo\.toml|examples/model_node\.rs)|Cargo\.lock|adapters/audit/tests/gv17_history\.rs|tests/gv17/(gate\.sh|nodes\.py|dt28_vectors\.py|vectors\.json))$')
  fns=$(git diff "$BASE" -- moirai-governance | grep -cE '^\+\s*pub (const )?fn ')
  if [ -z "$stray" ] && [ "$fns" -le 1 ]; then echo "PASS change_set ($(changes . | grep -c .) files since $BASE)"
  else bad change_set "outside the registered paths: $(echo $stray | head -c 600); $fns pub fn in moirai-governance"; fi
fi

# 2
if on deps; then
  pkgs() { grep -E '^(name|version) = ' | paste - - | sort; }
  lock=$(diff <(git show "$BASE:Cargo.lock" | pkgs) <(pkgs < Cargo.lock) | head -n 3)
  added=$(git diff "$BASE" -- '*Cargo.toml' | grep -E '^\+[a-z]' | grep -vE '^\+(moirai-[a-z-]+ = \{ path = "|base64 = )')
  tree=$(cargo tree --locked -p moirai-audit -e normal --prefix none 2> "$OUT/tree.err"); code=$?
  far=$(grep -E '^(moirai-(network|netstack|interp)|rusqlite|libsqlite3)' <<<"$tree" | sort -u | head -n 3)
  if [ $code = 0 ] && [ -z "$lock$added$far" ]; then echo "PASS deps"
  else bad deps "cargo tree exit $code $(head -n 2 "$OUT/tree.err" | tr '\n' ' '); lock: $lock; added: $added; moirai-audit reaches: $far"; fi
fi

# 3
if on fixtures; then
  if (cd tests/gv17 && printf '%s\n' '5305196e6929b36c0abfda91344c7fcbfbaf259467544e939d77d89fea50fac3  dt28_vectors.py' \
    'a683ce0c25ee3ef5e87bcdfebf4f945a5ed63c2b139af6aec17fdb1b87de0f78  vectors.json' | sha256sum --quiet -c -) > "$OUT/fixtures.log" 2>&1 \
    && python3 -I -B tests/gv17/dt28_vectors.py --json "$OUT/vectors.json" >> "$OUT/fixtures.log" 2>&1 && cmp "$OUT/vectors.json" tests/gv17/vectors.json >> "$OUT/fixtures.log" 2>&1; then echo "PASS fixtures"
  else bad fixtures "$(tail -n 3 "$OUT/fixtures.log" | tr '\n' ' ')"; fi
fi

# 4
if on fmt; then
  files=$(changes . | grep -E '\.rs$' | grep -vE '(^|/)tests/' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
  # shellcheck disable=SC2086
  out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
  if [ $code = 0 ]; then echo "PASS fmt ($(echo $files | wc -w) files)"; else bad fmt "$(head -n 3 <<<"$out")"; fi
fi

# 5
on history && names history "-p moirai-audit --test gv17_history" gv17_vectors gv17_a_survivor_is_fence_admit gv17_capture_mismatch gv17_no_checkpoint_covers_a_record_that_is_not_written

# 6
PLAIN=run,survived,held,kill,full,readonly,term_off,term_signed,term_busy,term_full_off,term_full_signed,drain,audit_only,refused,modes,nothing
TRACED=pair_kill,loop
pick() { echo "$1" | tr , '\n' | grep -xF -f <(echo "${NODES:-$1}" | tr , '\n') | paste -sd,; }
in_ns() { # name list wrapper...
  local name=$1 list=$2; shift 2
  [ -n "$list" ] || return 0
  mkdir -p "$OUT/small"
  SMALL="$OUT/small" flock "$LOCKS/nodes.lock" timeout 2400 unshare -rnm sh -c 'ip link set lo up && mount -t tmpfs -o size=2m,mode=0700 tmpfs "$SMALL" && exec "$0" "$@"' "$@" \
    python3 -I -B tests/gv17/nodes.py --node "$T/model_node" --out "$OUT/nodes-$name" --ops tests/gv00/model-ops.json \
    --descriptor moirai-interp/tests/fixtures/json.metamodel.json --bootstrap "$T/gov_bootstrap" --small "$OUT/small" --only "$list" >> "$OUT/nodes.log" 2>&1
  local code=$?
  [ $code = 124 ] && echo "GV17 nodes all FAIL: $name not over in 2400 s" >> "$OUT/nodes.log"
  return $code
}
if on nodes; then
  why=""
  { cargo_ build -j 2 --locked -p moirai-interp --features moirai-interp/network --example model_node \
    && cargo_ build -j 2 --locked -p moirai-governance --example gov_bootstrap; } > "$OUT/build.log" 2>&1 \
    || why="model_node or gov_bootstrap does not build: $(grep -E '^error' "$OUT/build.log" | head -n 2 | tr '\n' ' ')"
  T=$CARGO_TARGET_DIR/debug/examples
  if [ -n "$why" ]; then bad nodes "$why"
  else
    sha256sum "$T/model_node" > "$OUT/binaries.sha256"
    in_ns plain "$(pick $PLAIN)" unshare --user --map-user="$(id -u)" --map-group="$(id -g)"; code=$?
    in_ns traced "$(pick $TRACED)" env; code2=$?
    { [ $code = 2 ] || [ $code2 = 2 ]; } && { echo "SETUP: nodes: $(grep SETUP "$OUT/nodes.log" | head -n 3 | cut -c1-600 | tr '\n' ' ')"; exit 2; }
    grep -E '^GV17 nodes [a-z_]+ (PASS|FAIL)' "$OUT/nodes.log" | cut -c1-300 | sed 's/^/  /'
    n=$(grep -cE '^GV17 nodes [a-z_]+ PASS$' "$OUT/nodes.log")
    if [ $code = 0 ] && [ $code2 = 0 ] && [ "$n" = 18 ]; then echo "PASS nodes (18 checks, model_node $(cut -c1-12 < "$OUT/binaries.sha256"))"
    else bad nodes "exits $code $code2; $n of 18 pass"; fi
  fi
fi

# 7
if on interp; then
  (unset MOIRAI_GOVERNANCE; cargo_ test -j 2 --locked --no-fail-fast -p moirai-netstack-interp) > "$OUT/interp.log" 2>&1; code=$?
  MOIRAI_GOVERNANCE=off cargo_ test -j 2 --locked -p moirai-netstack-interp --test gv00_port_bytes > "$OUT/port-bytes-off.log" 2>&1; off=$?
  n=$(grep -cE '^test .* \.\.\. ok$' "$OUT/interp.log")
  if [ $code = 0 ] && [ $off = 0 ] && [ "$n" = 112 ] && grep -q 'test result: ok. 1 passed' "$OUT/port-bytes-off.log"; then echo "PASS interp ($n tests, port bytes under off too)"
  else bad interp "exits $code $off; $n ok; $(grep -hE '^error|FAILED|panicked' "$OUT/interp.log" "$OUT/port-bytes-off.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 8
if on ports; then
  cargo_ test -j 2 --locked --no-fail-fast -p moirai-interp --features network --test gv04_admission --test gv06_signed --test gv09_log_bound --test gv10_caps --test gv11_transfer --test gv11_rules --test gv19_gate -- --test-threads=1 > "$OUT/ports.log" 2>&1; code=$?
  got=$(grep -E '^test result: ' "$OUT/ports.log" | grep -oE 'ok\. [0-9]+ passed; 0 failed; 0 ignored' | cut -d' ' -f2 | sort -n | tr '\n' ' ')
  if [ $code = 0 ] && [ "$got" = "2 2 3 10 16 18 44 " ]; then echo "PASS ports (gv04 10, gv06 16, gv09 3, gv10 2, gv11 18 and 2, gv19 44)"
  else bad ports "exit $code; passed $got; $(grep -E '^error|FAILED|panicked' "$OUT/ports.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 9
if on st28; then
  touched
  ST28_ONLY=sends,copies,store,nodes ST28_OUT="$OUT/st28" bash tests/st28/gate.sh --subset > "$OUT/st28.log" 2>&1; code=$?
  sub st28 "$OUT/st28.log" $code none sends copies store nodes
fi
if on st27; then
  touched
  ST27_ONLY=rows,store,nodes ST27_OUT="$OUT/st27" bash tests/st27/gate.sh --subset > "$OUT/st27.log" 2>&1; code=$?
  sub st27 "$OUT/st27.log" $code none rows store nodes
fi
if on st26; then
  touched
  ST26_ONLY=history,nodes ST26_OUT="$OUT/st26" bash tests/st26/gate.sh --subset > "$OUT/st26.log" 2>&1; code=$?
  sub st26 "$OUT/st26.log" $code none history nodes
fi

if on gv16; then
  touched
  GV16_ONLY=version,capture GV16_OUT="$OUT/gv16" bash tests/gv16/gate.sh --subset > "$OUT/gv16.log" 2>&1; code=$?
  sub gv16 "$OUT/gv16.log" $code none version capture
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN gv14, gv11, gv08, gv07, g0: subset (the full run's)"
  echo "GV17_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 10
if on gv14; then
  touched
  GV15_ONLY=gv14 GV15_OUT="$OUT/gv15" bash tests/gv15/gate.sh --subset > "$OUT/gv14.log" 2>&1; code=$?
  sub gv14 "$OUT/gv14.log" $code none gv14_mint gv14_door
fi
if on gv11; then
  touched
  GV11_ONLY=nodes GV11_OUT="$OUT/gv11" bash tests/gv11/gate.sh --subset > "$OUT/gv11.log" 2>&1; code=$?
  sub gv11 "$OUT/gv11.log" $code none nodes
fi

# 11
lite() { # why GV.08's lite, failed on GV.04's pinned oracle alone, does not count as passed
  local d=$OUT/gv08/gv04 l=$OUT/gv08/gv04.log c x
  for c in admission nodes; do grep -q "^PASS $c " "$l" || echo "no PASS $c"; done
  grep -E '^(FAIL|SETUP|NOT RUN)' "$l" | grep -vE '^FAIL (oracle_unchanged|change_set|gv02_nodes): |^NOT RUN g0: subset'
  if grep -q '^FAIL gv02_nodes: ' "$l"; then
    [ "$(grep -cE '^GV02 .* PASS$' "$d/gv02.log")" = 10 ] && [ "$(grep -cE '^GV02 [a-z]+ [a-z_]+ FAIL' "$d/gv02.log")" = 1 ] \
      && grep -q '^GV02 config signed_without_gov_crypto FAIL: ' "$d/gv02.log" || echo "gv02_nodes fails otherwise than retired"
  else grep -q '^PASS gv02_nodes ' "$l" || echo "no PASS gv02_nodes"; fi
  for x in examples/model_node examples/gov_bootstrap; do
    [ -n "$(grep "/$x\$" "$d/binaries.sha256")" ] && [ "$(grep "/$x\$" "$d/binaries.sha256" | cut -c1-64)" = "$(grep "/$x\$" "$OUT/gv08/binaries.sha256" | cut -c1-64)" ] || echo "another $x"
  done
  [ "$(git diff --name-only 188e5b8 -- tests/gv04 moirai-interp/tests/gv04_admission.rs)" = moirai-interp/tests/gv04_admission.rs ] || echo "GV.04's oracle moved beyond the re-ruled file"
}
if on gv08; then
  touched
  GV08_SPEC=$SPEC GV08_OUT="$OUT/gv08" bash tests/gv08/gate.sh --subset > "$OUT/gv08.log" 2>&1; code=$?
  why=$(lite)
  if [ -n "$why" ]; then bad gv08 "lite: $(head -c 400 <<<"$why" | tr '\n' ';')"
  else sub gv08 "$OUT/gv08.log" $code 'change_set|lite' oracle_unchanged one_binary signed modes fail_closed governance_lib; fi
fi

# 12
if on gv07; then
  touched
  GV07_SPEC=44e963c GV07_OUT="$OUT/gv07" bash tests/gv07/gate.sh --subset > "$OUT/gv07.log" 2>&1; code=$?
  sub gv07 "$OUT/gv07.log" $code change_set oracle_unchanged second_genesis nodes readout editor_lite
fi

# 13
if on g0; then
  touched
  GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
  held=1; for c in oracle_unchanged port_bytes names cluster editor; do grep -qE "^PASS $c( |$)" "$OUT/g0.log" || held=0; done
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/g0.log" | grep -vE '^FAIL http:|^NOT RUN cost:')
  python3 -I -B tests/nw39/g0_reread.py "$OUT/g0" > "$OUT/g0_reread.log" 2>&1; rc=$?
  sed 's/^/  /' "$OUT/g0_reread.log"
  node() { grep -E '/examples/model_node$| model_node$' "$1" 2>/dev/null | cut -c1-64; }
  a=$(node "$OUT/g0/binaries.sha256" | tail -n 1); b=$(node "$OUT/gv07/binaries.sha256" | tr '\n' ' ')
  if [ -z "$a" ] || [[ "$b" != *"$a"* ]]; then bad g0 "its model_node is not the one gv07 ran: another lane built meanwhile"
  elif [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  elif [ $code = 1 ] && [ $held = 1 ] && [ -z "$others" ] && [ $rc = 0 ]; then
    echo "PASS g0 (re-ruled by NW.39: http differs only by join refusals; $(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad g0 "exit $code; reread exit $rc; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
fi

echo "GV17_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
