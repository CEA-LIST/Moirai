#!/usr/bin/env bash
# GV.11 gate (vault spec/items/GV.11.md): governed state-transfer checks on the model store. Checks,
# each PASS, FAIL or NOT RUN:
#  0 oracle_unchanged: nothing under a tests/ folder changed since the newest commit whose subject
#    starts "GV.11 oracle" (GV11_SPEC overrides), and no #[test] or #[cfg(test)] line added or
#    removed in any other .rs file since then.
#  1 change_set since d0114ba: only adapters/governed/{src/**,Cargo.toml}, adapters/interp/{src/**,
#    Cargo.toml}, moirai-governance/src/model.rs, moirai-interp/{Cargo.toml,examples/model_node.rs},
#    Cargo.lock and this item's oracle files.
#  2 fmt: rustfmt --check on the changed .rs files outside tests/.
#  3 lock: Cargo.lock holds the same packages as at d0114ba (name, version, source, checksum): no
#    package added, removed or moved; a package's dependency list may change.
#  4 transfer: moirai-interp/tests/gv11_transfer.rs (network feature), its 18 names ok.
#  5 rules: moirai-interp/tests/gv11_rules.rs (network feature), its 2 names ok.
#  6 vector: moirai-governance/tests/gv11_vector.rs, its 2 names ok.
#  7 nodes: tests/gv11/nodes.py on the default model_node, its 6 cases PASS.
#  8 ports: the earlier in-process oracles on this port: gv04_admission 10, gv06_signed 16,
#    gv09_log_bound 3, gv10_caps 2 (network feature), and gv09_vector 1, all ok.
#  9 gv08 (full run only): GV08_SPEC=21bb517 bash tests/gv08/gate.sh --subset: SUBSET PASS, or exit 1
#    with PASS oracle_unchanged, one_binary, signed, modes, fail_closed, governance_lib, lite and its
#    only FAIL change_set (its allowlist predates this item). Holds GV.06's signed nodes and GV.04's.
# 10 gv07 (full run only): GV07_SPEC=44e963c bash tests/gv07/gate.sh --subset: SUBSET PASS, or exit 1
#    with PASS oracle_unchanged, second_genesis, nodes, readout, editor_lite, only FAIL change_set.
# 11 g0 (full run only): GV00_SPEC=4146aec bash tests/gv00/gate.sh: exit 0 with GATE PASS, or exit 1
#    whose only FAIL is http, with PASS oracle_unchanged, port_bytes, names, cluster, editor, and
#    tests/nw39/g0_reread.py on its transcripts exiting 0 (NW.39's re-ruling, unchanged).
# The target is shared with other lanes and cargo tells their artifacts from ours by file times alone, so
# every cargo call here touches the in-scope sources inside the lock, and the binaries check 7 runs are
# hard linked into $OUT/bin there. 9 to 11 build by themselves: run the full gate while no other lane builds.
# --subset runs 0 to 8 and ends "SUBSET PASS", exit 3, when they pass (the executor's proof). The
# full run exits 0 with GATE PASS only when 0 to 11 pass. Exit 1 when a check fails or is not run, 2
# on a set-up error. GV11_ONLY (comma list of check names) runs those only and never passes (red
# proofs and arms). Takes cargo.lock and nodes.lock itself, and the gates it runs take them too:
# never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-line-tables-only}
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
SUBSET=0
case "${1:-}" in --subset) SUBSET=1 ;; "") ;; *) echo "SETUP: unknown argument $1"; exit 2 ;; esac
BASE=d0114ba
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${GV11_OUT:-$LOCKS/GV.11/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/targets/model-store}
ONLY=${GV11_ONLY:-}
TRANSFER=(gv11_lite_a_non_member_donor_is_refused_then_a_member_is_adopted
  gv11_signed_a_non_member_donor_is_refused_then_a_member_is_adopted
  gv11_signed_a_revoked_donor_is_refused_then_a_member_is_adopted
  gv11_signed_an_altered_log_from_a_member_is_refused
  gv11_signed_an_altered_snapshot_from_a_member_is_refused
  gv11_signed_a_transfer_without_a_statement_is_refused
  gv11_signed_a_statement_by_another_member_is_refused
  gv11_signed_a_statement_for_another_requester_is_refused
  gv11_signed_a_statement_for_another_log_is_refused
  gv11_signed_a_statement_of_another_session_is_refused
  gv11_signed_a_signature_of_another_domain_or_key_is_refused
  gv11_signed_a_frontier_the_snapshot_does_not_have_is_refused
  gv11_lite_a_carried_cut_the_fold_refutes_is_refused
  gv11_signed_a_forged_event_the_donor_signed_for_is_refused
  gv11_lite_a_transfer_without_cuts_is_refused_and_counted
  gv11_an_honest_member_transfer_is_adopted_in_both_modes
  gv11_an_honest_transfer_with_unresolved_or_compacted_cuts_is_adopted
  gv11_signed_the_statement_is_the_registered_bytes_and_crosses_the_wire)
RULES=(gv11_a_log_under_other_rules_is_refused_in_both_modes_and_off_is_unchanged
  gv11_lite_a_descriptor_the_header_does_not_name_is_refused)
VECTOR=(gv11_the_statement_is_the_detune_vector gv11_the_signer_signs_its_own_statements_only)
OPS=tests/gv00/model-ops.json
OPS_SHA=05b2656365c69ce12f5d7071920709a3585fe42dedc0fe014a48bc1e6050b516
touched() { find moirai-governance adapters moirai-interp -name '*.rs' -not -path '*/target/*' -exec touch {} + 2>/dev/null; }
export -f touched
cargo_() { flock "$LOCKS/cargo.lock" bash -c 'touched; exec nice -n 10 cargo "$@"' cargo "$@"; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
on() { [ -z "$ONLY" ] || [[ ",$ONLY," == *",$1,"* ]] || { echo "NOT RUN $1: GV11_ONLY=$ONLY"; fail=1; return 1; }; }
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

# A Rust test target (cargo arguments): every name ok. name target names...
names() {
  local name=$1 target=$2 notok="" n code; shift 2
  # shellcheck disable=SC2086
  cargo_ test -j 2 --locked $target -- --test-threads=1 > "$OUT/$name.log" 2>&1; code=$?
  for n in "$@"; do grep -qx "test $n ... ok" "$OUT/$name.log" || notok="$notok $n"; done
  if [ $code = 0 ] && [ -z "$notok" ]; then echo "PASS $name ($# tests)"
  else bad "$name" "exit $code; not ok:$notok; $(grep -E '^error(\[|:)|panicked at' -A1 "$OUT/$name.log" | grep -vE '^--$' | head -n 8 | cut -c1-400 | tr '\n' ' ')"; fi
}

# 0
if on oracle_unchanged; then
  SPEC=${GV11_SPEC:-$(git log -1 --format=%H --grep='^GV\.11 oracle')}
  if [ -z "$SPEC" ]; then bad oracle_unchanged "no GV.11 oracle commit"
  else
    t=$({ git diff --name-only "$SPEC" -- tests '*/tests/*'; git ls-files --others --exclude-standard -- tests '*/tests/*'; } | sort -u)
    inline=$(git diff "$SPEC" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
    if [ -z "$t" ] && [ -z "$inline" ]; then echo "PASS oracle_unchanged ($SPEC)"
    else bad oracle_unchanged "since $SPEC: $(echo $t | head -c 400) $inline"; fi
  fi
fi

# 1
if on change_set; then
  stray=$(changes . | grep -vE '^(adapters/(governed|interp)/(src/.+|Cargo\.toml)|moirai-governance/src/model\.rs|moirai-interp/(Cargo\.toml|examples/model_node\.rs)|Cargo\.lock|moirai-interp/tests/gv11_(transfer|rules)\.rs|moirai-interp/tests/gv11/.+|moirai-governance/tests/gv11_vector\.rs|tests/gv11/.+)$')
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
if on lock; then
  out=$(git show "$BASE:Cargo.lock" | python3 -I -c '
import sys, tomllib, pathlib
key = lambda t: {(p["name"], p["version"], p.get("source"), p.get("checksum")) for p in tomllib.loads(t).get("package", [])}
old, new = key(sys.stdin.read()), key(pathlib.Path("Cargo.lock").read_text())
for p in sorted(old - new, key=str): print("GONE", *p[:2])
for p in sorted(new - old, key=str): print("NEW", *p[:2])
' 2>&1); code=$?
  if [ $code = 0 ] && [ -z "$out" ]; then echo "PASS lock (packages as at $BASE)"; else bad lock "exit $code; $(echo $out | head -c 400)"; fi
fi

# 4
on transfer && names transfer "-p moirai-interp --features network --test gv11_transfer" "${TRANSFER[@]}"
# 5
on rules && names rules "-p moirai-interp --features network --test gv11_rules" "${RULES[@]}"
# 6
on vector && names vector "-p moirai-governance --test gv11_vector" "${VECTOR[@]}"

# 7
if on nodes; then
  flock "$LOCKS/cargo.lock" bash -c 'touched; c() { nice -n 10 cargo build -j 2 --locked "$@"; }
    c -p moirai-interp --features network --example model_node && c -p moirai-bootnode --bin moirai-bootnode \
      && c -p moirai-governance --example gov_bootstrap \
      && ln -f "$1/examples/model_node" "$1/moirai-bootnode" "$1/examples/gov_bootstrap" "$2/"' build "$CARGO_TARGET_DIR/debug" "$OUT/bin" > "$OUT/build.log" 2>&1 \
    || { echo "SETUP: a binary does not build: $(grep -E '^error' -A3 "$OUT/build.log" | head -n 6)"; exit 2; }
  (cd "$OUT/bin" && sha256sum -- *) > "$OUT/binaries.sha256"
  mkdir -p "$OUT/metamodels" && cp moirai-interp/tests/fixtures/json.metamodel.json "$OUT/metamodels/json.json" || exit 2
  flock "$LOCKS/nodes.lock" timeout 900 unshare -rn sh -c 'ip link set lo up && exec "$0" "$@"' python3 -I -B tests/gv11/nodes.py --out "$OUT/nodes" \
    --node "$OUT/bin/model_node" --boot "$OUT/bin/moirai-bootnode" --bootstrap "$OUT/bin/gov_bootstrap" --mm "$OUT/metamodels" --ops "$OPS" > "$OUT/nodes.log" 2>&1; code=$?
  (cd "$OUT/bin" && sha256sum --quiet -c ../binaries.sha256) || { echo "SETUP: a binary changed under nodes"; exit 2; }
  [ $code = 2 ] && { echo "SETUP: nodes: $(grep -E 'SETUP|Error' "$OUT/nodes.log" | head -n 3 | cut -c1-600)"; exit 2; }
  if [ $code = 0 ] && [ "$(grep -cE '^GV11 nodes (lite|signed) (named|same|bare) PASS$' "$OUT/nodes.log")" = 6 ] && grep -qx 'GV11 NODES OK' "$OUT/nodes.log"; then echo "PASS nodes (6 cases)"
  else bad nodes "exit $code; $(grep -E ' FAIL' "$OUT/nodes.log" | cut -c1-260 | tr '\n' ' ')"; fi
fi

# 8
if on ports; then
  cargo_ test -j 2 --locked -p moirai-interp --features network --test gv04_admission --test gv06_signed --test gv09_log_bound --test gv10_caps -- --test-threads=1 > "$OUT/ports.log" 2>&1; code=$?
  cargo_ test -j 2 --locked -p moirai-governance --test gv09_vector -- --test-threads=1 > "$OUT/ports-vector.log" 2>&1; vec=$?
  got=$(grep -hE '^test result: ' "$OUT/ports.log" "$OUT/ports-vector.log" | grep -oE 'ok\. [0-9]+ passed; 0 failed; 0 ignored' | cut -d' ' -f2 | sort -n | tr '\n' ' ')
  if [ $code = 0 ] && [ $vec = 0 ] && [ "$got" = "1 2 3 10 16 " ]; then echo "PASS ports (gv04 10, gv06 16, gv09 3 and 1, gv10 2)"
  else bad ports "exits $code $vec; passed $got; $(grep -hE '^error|FAILED|panicked' "$OUT/ports.log" "$OUT/ports-vector.log" | head -n 5 | cut -c1-300 | tr '\n' ' ')"; fi
fi

if [ $SUBSET = 1 ]; then
  echo "NOT RUN gv08, gv07, g0: subset (the full run's)"
  echo "GV11_GATE subset fail=$fail"
  [ $fail = 0 ] && { echo "SUBSET PASS"; exit 3; }
  echo "SUBSET FAIL"; exit 1
fi

# 9
if on gv08; then
  touched
  GV08_SPEC=21bb517 GV08_OUT="$OUT/gv08" bash tests/gv08/gate.sh --subset > "$OUT/gv08.log" 2>&1; code=$?
  sub gv08 "$OUT/gv08.log" $code change_set oracle_unchanged one_binary signed modes fail_closed governance_lib lite
fi

# 10
if on gv07; then
  touched
  GV07_SPEC=44e963c GV07_OUT="$OUT/gv07" bash tests/gv07/gate.sh --subset > "$OUT/gv07.log" 2>&1; code=$?
  sub gv07 "$OUT/gv07.log" $code change_set oracle_unchanged second_genesis nodes readout editor_lite
fi

# 11
if on g0; then
  touched
  GV00_SPEC=4146aec GV00_OUT="$OUT/g0" bash tests/gv00/gate.sh > "$OUT/g0.log" 2>&1; code=$?
  if [ $code = 0 ] && grep -qx 'GATE PASS' "$OUT/g0.log"; then echo "PASS g0 ($(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
  else
    held=1; for c in oracle_unchanged port_bytes names cluster editor; do grep -qE "^PASS $c( |$)" "$OUT/g0.log" || held=0; done
    others=$(grep -E '^(FAIL|SETUP|NOT RUN)' "$OUT/g0.log" | grep -vE '^FAIL http:|^NOT RUN cost:')
    python3 -I -B tests/nw39/g0_reread.py "$OUT/g0" > "$OUT/g0_reread.log" 2>&1; rc=$?
    sed 's/^/  /' "$OUT/g0_reread.log"
    if [ $code = 1 ] && [ $held = 1 ] && [ -z "$others" ] && [ $rc = 0 ]; then
      echo "PASS g0 (re-ruled by NW.39: http differs only by join refusals; $(grep -E '^PASS' "$OUT/g0.log" | cut -d' ' -f2 | tr '\n' ' '))"
    else bad g0 "exit $code; reread exit $rc; $(grep -E '^(FAIL|NOT RUN|SETUP)' "$OUT/g0.log" | grep -v '^NOT RUN cost' | head -n 4 | cut -c1-300 | tr '\n' ' ')"; fi
  fi
fi

echo "GV11_GATE full fail=$fail"
[ $fail = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1