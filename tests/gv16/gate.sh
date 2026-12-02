#!/usr/bin/env bash
# GV.16 gate (vault spec/items/GV.16.md): signed v1 capture on the model store. Checks, each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject
#    starts "GV.16 oracle" (GV16_SPEC overrides), and no #[test] or #[cfg(test)] line added or
#    removed in any other .rs file since then.
#  1 change_set since bb786ba: only adapters/audit/{Cargo.toml,src/**.rs}, Cargo.toml, Cargo.lock, moirai-interp/
#    {Cargo.toml,examples/model_node.rs} and this item's oracle files.
#  2 fmt: rustfmt --check on the changed .rs files outside tests/.
#  3 corpus: tests/gv16/corpus is the Detune line's tests/dt16/corpus: 272 files under its pinned manifest.
#  4 placement: the package moirai-audit reaches no moirai-network, moirai-netstack* or moirai-interp, and Cargo.lock
#    gains that package and no other.
#  5 version: adapters/audit/tests/gv16_version.rs, 3 passed (corpus verdicts, producer vectors, governance trust).
#  6 capture: tests/gv16/capture.py's 17 cases PASS.
#  7 live: gv16_version's gv16_live on the version directories check 6 wrote.
#  8 ecr1a: ecr1a_describe_fixtures passes (it lists every descriptor in the repository; the corpus is pinned apart).
#  9 gv15: tests/gv15/admin.py's 20 cases PASS on the same binaries.
# 10 gv14: tests/gv14/mint.py's 6 and door.py's 14 cases PASS on the same binaries.
# 11 gv13: tests/gv13/version.py's 15 checks PASS on the same binaries.
# 12 ports: gv04_admission 10, gv06_signed 16, gv09_log_bound 3, gv10_caps 2, gv11_transfer 18, gv11_rules 2
#    (network feature), gv09_vector 1, gv11_vector 2, all ok.
# 13 gv12: moirai-interp's gv12_seed_file, 12 passed.
# 14 gv08, 15 gv07, 16 g0 (full run only): read as tests/gv15/gate.sh's checks 8 to 10 read them: gv08 and gv07 may
#    fail change_set alone (their allowlists predate this item), and g0's http by NW.39's re-ruling alone.
# The target is shared with other lanes and cargo tells their artifacts from ours by file times alone, so
# every cargo call here touches the in-scope sources inside the lock, and binaries are hard linked into
# $OUT/bin there. 14 to 16 build by themselves: run the full gate while no other lane builds.
# --subset runs 0 to 13 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The full run
# exits 0 with GATE PASS only when 0 to 16 pass. Exit 1 when a check fails or is not run, 2 on a set-up
# error. GV16_ONLY (comma list of check names) runs those only and never passes (arms). Takes cargo.lock
# and nodes.lock itself, and the gates it runs take them too: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=bb786ba
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV16_OUT:-$LOCKS/GV.16/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
T=$CARGO_TARGET_DIR/debug
ONLY=${GV16_ONLY:-}
OPS=tests/gv00/model-ops.json
OPS_SHA=05b2656365c69ce12f5d7071920709a3585fe42dedc0fe014a48bc1e6050b516
CORPUS_SUMS=9c9f0a3f8a7076fe9687646e72382082a641428a72b661b825de1cdebe3c53cf
CAPTURE_CASES=(up envelope export payload attest equal heads held released stream offline unhosted other_id unbound bundles lite off)
ADMIN_CASES=(keys body invite admit revoke offline roles alias secret wrong_key own_key held lite off start_mode start_file start_perm
  start_bind start_ok wipe)
MINT_CASES=(keygen starts detune_hash bootstrap_hash chain refusals)
DOOR_CASES=(refused body inserted broadcast known parked roles export lookup offline refold unjoined lite off)
touched() { find moirai-governance adapters moirai-interp tools -name '*.rs' -not -path '*/target/*' -exec touch {} + 2>/dev/null; }
export -f touched
cargo_() { flock "$LOCKS/cargo.lock" bash -c 'touched; exec nice -n 10 cargo "$@"' cargo "$@"; }
ns() { flock "$LOCKS/nodes.lock" timeout "$1" unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' "${@:2}"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: GV16_ONLY=$ONLY"; fail=1; return 1; }; }
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
[ "$(sha256sum < "$OPS" | cut -c1-64)" = "$OPS_SHA" ] || { echo "SETUP: $OPS is not GV.00's pinned op script"; exit 2; }
rm -rf "$OUT"; mkdir -p "$OUT/bin" || exit 2
git rev-parse HEAD > "$OUT/head.txt"
changes() { { git diff --name-only "$BASE" -- "$@"; git ls-files --others --exclude-standard -- "$@"; } | sort -u; }

# A sub-gate passes on exit 3 with SUBSET PASS, or exit 1 with every named check PASS and no
# FAIL, SETUP or NOT RUN line but the allowed FAIL names and "NOT RUN ...: subset ..." or
# "NOT RUN ...: GV.._ONLY=...".
sub() { # name log code allowed-fail-regex check...
  local name=$1 log=$2 code=$3 allow=$4 held=1 c others; shift 4
  for c in "$@"; do grep -qE "^PASS $c( |$)" "$log" || held=0; done
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | grep -vE "^FAIL ($allow)(:|$)|^NOT RUN [^:]*: (subset|GV[0-9]+_ONLY=)")
  if { [ "$code" = 3 ] && grep -qx 'SUBSET PASS' "$log"; } || { [ "$code" = 1 ] && [ $held = 1 ] && [ -z "$others" ]; }; then
    echo "PASS $name ($(grep -E '^PASS' "$log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad "$name" "exit $code; $(grep -E '^(FAIL|SETUP|NOT RUN)' "$log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
}

# 0
if on oracle_unchanged; then
  SPEC=${GV16_SPEC:-$(git log -1 --format=%H --grep='^GV\.16 oracle')}
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no GV.16 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  stray=$(changes . | grep -vE '^(adapters/audit/(Cargo\.toml|src/.+\.rs|tests/gv16_version\.rs)|Cargo\.(toml|lock)|moirai-interp/(Cargo\.toml|examples/model_node\.rs|tests/ecr1a_describe_fixtures\.rs)|tests/gv16/.+)$')
  if [ -z "$stray" ]; then echo "PASS change_set ($(changes . | grep -c .) files since $BASE)"
  else bad change_set "outside the registered paths: $(echo $stray | head -c 600)"; fi
fi

# 2
if on fmt; then
  files=$(changes . | grep -E '\.rs$' | grep -vE '(^|/)tests/' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
  # shellcheck disable=SC2086
  out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
  if [ $code = 0 ]; then echo "PASS fmt ($(echo $files | wc -w) files)"; else bad fmt "$(head -n 3 <<<"$out")"; fi
fi

# 3
if on corpus; then
  n=$(find tests/gv16/corpus -type f | wc -l)
  got=$(sha256sum < tests/gv16/corpus/SHA256SUMS | cut -c1-64)
  if [ "$n" = 272 ] && [ "$got" = "$CORPUS_SUMS" ] && (cd tests/gv16/corpus && sha256sum --quiet -c SHA256SUMS) > "$OUT/corpus.log" 2>&1; then echo "PASS corpus ($n files)"
  else bad corpus "$n files, manifest $got; $(head -n 3 "$OUT/corpus.log" 2>/dev/null | tr '\n' ' ')"; fi
fi

# 4
if on placement; then
  tree=$(cargo tree --locked -p moirai-audit -e normal --prefix none 2> "$OUT/tree.err"); code=$?
  far=$(grep -E '^moirai-(network|netstack|interp)' <<<"$tree" | sort -u | head -n 3)
  new=$(git diff "$BASE" -- Cargo.lock | grep -E '^[+-]name = ' | tr '\n' ' ')
  if [ $code = 0 ] && [ -z "$far" ] && [ "$new" = '+name = "moirai-audit" ' ]; then echo "PASS placement"
  else bad placement "cargo tree exit $code $(head -n 2 "$OUT/tree.err" | tr '\n' ' '); reaches: $far; Cargo.lock: $new"; fi
fi

# 5
if on version; then
  cargo_ test -j 2 --locked -p moirai-audit --test gv16_version > "$OUT/version-rs.log" 2>&1; code=$?
  if [ $code = 0 ] && grep -q 'test result: ok. 3 passed; 0 failed; 1 ignored' "$OUT/version-rs.log"; then echo "PASS version (3 tests)"
  else bad version "exit $code; $(grep -E '^error|FAILED|^GV16: ' "$OUT/version-rs.log" | head -n 6 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# binaries: built and hard linked inside one hold of the lock
if [ -z "$ONLY" ] || [[ ",$ONLY," =~ ,(capture|live|gv15|gv14|gv13), ]]; then
  flock "$LOCKS/cargo.lock" bash -c 'touched; c() { nice -n 10 cargo build -j 2 --locked "$@"; }
    c -p moirai-interp --features network --example model_node && c -p moirai-bootnode --bin moirai-bootnode \
      && c -p moirai-governance --example gov_bootstrap && c -p gov-mint \
      && ln -f "$1/examples/model_node" "$1/moirai-bootnode" "$1/examples/gov_bootstrap" "$1/gov-mint" "$2/"' build "$T" "$OUT/bin" > "$OUT/build.log" 2>&1 \
    || { echo "SETUP: a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
  (cd "$OUT/bin" && sha256sum -- *) > "$OUT/binaries.sha256"
fi
mkdir -p "$OUT/metamodels" && cp moirai-interp/tests/fixtures/json.metamodel.json "$OUT/metamodels/json.json" || exit 2
held() { (cd "$OUT/bin" && sha256sum --quiet -c ../binaries.sha256) || { echo "SETUP: a binary changed under $1"; exit 2; }; }
judge() { # name log code ok-line prefix cases...
  local name=$1 log=$2 code=$3 last=$4 prefix=$5 c missing=""; shift 5
  [ "$code" = 2 ] && { echo "SETUP: $name: $(grep -E 'SETUP|Error' "$log" | head -n 3 | cut -c1-600)"; exit 2; }
  for c in "$@"; do grep -qx "$prefix $c PASS" "$log" || missing="$missing $c"; done
  if [ "$code" = 0 ] && [ -z "$missing" ] && grep -qx "$last" "$log"; then echo "PASS $name ($# cases)"
  else bad "$name" "exit $code; not passed:$missing; $(grep -E "^$prefix .* FAIL" "$log" | cut -c1-220 | tr '\n' ' ')"; fi
}

BIN=(--node "$OUT/bin/model_node" --boot "$OUT/bin/moirai-bootnode" --bootstrap "$OUT/bin/gov_bootstrap" --mm "$OUT/metamodels" --ops "$OPS")

# 6
if on capture; then
  ns 1200 python3 -I -B tests/gv16/capture.py --out "$OUT/capture" "${BIN[@]}" --mint "$OUT/bin/gov-mint" > "$OUT/capture.log" 2>&1; code=$?
  held capture
  judge capture "$OUT/capture.log" $code 'GV16 CAPTURE OK' 'GV16 capture' "${CAPTURE_CASES[@]}"
fi

# 7
if on live; then
  GV16_LIVE="$OUT/capture/live" cargo_ test -j 2 --locked -p moirai-audit --test gv16_version -- --ignored --nocapture > "$OUT/live.log" 2>&1; code=$?
  n=$(grep -cE 'GV16 case .* PASS$' "$OUT/live.log")
  if [ $code = 0 ] && [ "$n" = 11 ] && grep -q 'test result: ok. 1 passed; 0 failed; 0 ignored' "$OUT/live.log"; then echo "PASS live ($n bundles)"
  else bad live "exit $code; $n of 11 bundles; $(grep -E '^error|FAIL|^GV16: ' "$OUT/live.log" | head -n 6 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 8
if on ecr1a; then
  cargo_ test -j 2 --locked -p moirai-interp --test ecr1a_describe_fixtures > "$OUT/ecr1a.log" 2>&1; code=$?
  if [ $code = 0 ]; then echo "PASS ecr1a"; else bad ecr1a "exit $code; $(grep -E '^error|FAILED|ECR1A' "$OUT/ecr1a.log" | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 9
if on gv15; then
  ns 1800 python3 -I -B tests/gv15/admin.py --out "$OUT/admin" "${BIN[@]}" --mint "$OUT/bin/gov-mint" > "$OUT/admin.log" 2>&1; code=$?
  held gv15
  judge gv15 "$OUT/admin.log" $code 'GV15 ADMIN OK' 'GV15 admin' "${ADMIN_CASES[@]}"
fi

# 10
if on gv14; then
  ns 300 python3 -I -B tests/gv14/mint.py --out "$OUT/mint" --node "$OUT/bin/model_node" --bootstrap "$OUT/bin/gov_bootstrap" --mint "$OUT/bin/gov-mint" > "$OUT/mint.log" 2>&1; code=$?
  judge gv14_mint "$OUT/mint.log" $code 'GV14 MINT OK' 'GV14 mint' "${MINT_CASES[@]}"
  ns 1500 python3 -I -B tests/gv14/door.py --out "$OUT/door" "${BIN[@]}" > "$OUT/door.log" 2>&1; code=$?
  held gv14
  judge gv14_door "$OUT/door.log" $code 'GV14 DOOR OK' 'GV14 door' "${DOOR_CASES[@]}"
fi

# 11
if on gv13; then
  ns 900 python3 -I -B tests/gv13/version.py --out "$OUT/version" "${BIN[@]}" > "$OUT/version.log" 2>&1; code=$?
  held gv13
  [ $code = 2 ] && { echo "SETUP: gv13: $(grep -E 'SETUP|Error' "$OUT/version.log" | head -n 3 | cut -c1-600)"; exit 2; }
  if [ $code = 0 ] && [ "$(grep -cE '^GV13 CHECK .* PASS' "$OUT/version.log")" = 15 ] && grep -qx 'GV13 VERSION OK' "$OUT/version.log"; then echo "PASS gv13 (15 checks)"
  else bad gv13 "exit $code; $(grep -E ' FAIL ' "$OUT/version.log" | cut -c1-220 | tr '\n' ' ')"; fi
fi

# 12
if on ports; then
  cargo_ test -j 2 --locked -p moirai-interp --features network --test gv04_admission --test gv06_signed --test gv09_log_bound --test gv10_caps \
    --test gv11_transfer --test gv11_rules -- --test-threads=1 > "$OUT/ports.log" 2>&1; code=$?
  cargo_ test -j 2 --locked -p moirai-governance --test gv09_vector --test gv11_vector -- --test-threads=1 > "$OUT/ports-vector.log" 2>&1; vec=$?
  got=$(grep -hE '^test result: ' "$OUT/ports.log" "$OUT/ports-vector.log" | grep -oE 'ok\. [0-9]+ passed; 0 failed; 0 ignored' | cut -d' ' -f2 | sort -n | tr '\n' ' ')
  if [ $code = 0 ] && [ $vec = 0 ] && [ "$got" = "1 2 2 2 3 10 16 18 " ]; then echo "PASS ports (gv04 10, gv06 16, gv09 3 and 1, gv10 2, gv11 18, 2 and 2)"
  else bad ports "exits $code $vec; passed $got; $(grep -hE '^error|FAILED|panicked' "$OUT/ports.log" "$OUT/ports-vector.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 13
if on gv12; then
  flock "$LOCKS/nodes.lock" flock "$LOCKS/cargo.lock" bash -c 'touched; nice -n 10 cargo build -j 2 --locked -p moirai-interp --features network --example model_node \
    && exec nice -n 10 cargo test -j 2 --locked -p moirai-interp --features network --test gv12_seed_file -- --test-threads=1' > "$OUT/gv12.log" 2>&1; code=$?
  if [ $code = 0 ] && grep -q 'test result: ok. 12 passed; 0 failed; 0 ignored' "$OUT/gv12.log"; then echo "PASS gv12 (12 tests)"
  else bad gv12 "exit $code; $(grep -E '^error|FAILED|panicked' "$OUT/gv12.log" | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN gv08, gv07, g0: subset (the full run's)"
  echo "GV16_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

same() { [ "$(grep -F "$(grep -E ' model_node$' "$OUT/binaries.sha256" 2>/dev/null | cut -c1-64)" "$1" | grep -cE '/examples/model_node$')" -gt 0 ]; }

# 14
if on gv08; then
  touched
  GV08_SPEC=21bb517 GV08_OUT="$OUT/gv08" bash tests/gv08/gate.sh --subset > "$OUT/gv08.log" 2>&1; code=$?
  sub gv08 "$OUT/gv08.log" $code change_set oracle_unchanged one_binary signed modes fail_closed governance_lib lite
fi

# 15
if on gv07; then
  touched
  GV07_SPEC=44e963c GV07_OUT="$OUT/gv07" bash tests/gv07/gate.sh --subset > "$OUT/gv07.log" 2>&1; code=$?
  ok=1; for c in oracle_unchanged second_genesis nodes readout editor_lite; do grep -qE "^PASS $c( |$)" "$OUT/gv07.log" || ok=0; done
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/gv07.log" | grep -vE '^FAIL change_set(:|$)|^NOT RUN [^:]*: subset')
  if ! same "$OUT/gv07/binaries.sha256"; then bad gv07 "its model_node is not the one checks 6 to 11 ran: another lane built meanwhile"
  elif { [ $code = 3 ] && grep -qx 'SUBSET PASS' "$OUT/gv07.log"; } || { [ $code = 1 ] && [ $ok = 1 ] && [ -z "$others" ]; }; then
    echo "PASS gv07 ($(grep -E '^PASS' "$OUT/gv07.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad gv07 "exit $code; $(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/gv07.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

# 16
if on g0; then
  touched
  GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
  held=1; for c in oracle_unchanged port_bytes names cluster editor; do grep -qE "^PASS $c( |$)" "$OUT/g0.log" || held=0; done
  others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/g0.log" | grep -vE '^FAIL http:|^NOT RUN cost:')
  python3 -I -B tests/nw39/g0_reread.py "$OUT/g0" > "$OUT/g0_reread.log" 2>&1; rc=$?
  sed 's/^/  /' "$OUT/g0_reread.log"
  if ! same "$OUT/g0/binaries.sha256"; then bad g0 "its model_node is not the one checks 6 to 11 ran: another lane built meanwhile"
  elif [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  elif [ $code = 1 ] && [ $held = 1 ] && [ -z "$others" ] && [ $rc = 0 ]; then
    echo "PASS g0 (re-ruled by NW.39: http differs only by join refusals; $(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else bad g0 "exit $code; reread exit $rc; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
fi

echo "GV16_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
