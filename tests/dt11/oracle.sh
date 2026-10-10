#!/usr/bin/env bash
# DT.11 oracle: governance vocabulary and host adapters ported onto akira/detune-component.
# Spec: cea-cdrt-knowledge/spec/items/DT.11.md. Exit 0 only if every check passes.
#
#   tests/dt11/oracle.sh            all checks (static, then cargo)
#   tests/dt11/oracle.sh static     T1 and S1-S2 only, no cargo (the MUT arms use this on a scratch copy)
#
# DT11_ROOT     tree under test (default: the workspace holding this script)
# DT11_GITREPO  a git repository that holds eab1c73 (default: DT11_ROOT)
# DT11_LOGDIR   where each cargo command's full output goes (default: $TMPDIR/dt11-oracle)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT11_ROOT:-$(cd "$HERE/../.." && pwd)}"
GITREPO="${DT11_GITREPO:-$ROOT}"
EXPECTED="$HERE/expected"
REF=eab1c73
LOGDIR="${DT11_LOGDIR:-${TMPDIR:-/tmp}/dt11-oracle}"
MODE="${1:-all}"
mkdir -p "$LOGDIR"

CARGO=(nice -n 10 cargo)
fails=0
pass() { printf 'PASS %s\n' "$1"; }
fail() { printf 'FAIL %s: %s\n' "$1" "$2"; fails=$((fails + 1)); }

# cargo test output -> one line per test: "<binary>|<source>::<test> <ok|FAILED|ignored>"
parse_tests() {
  awk '
    /^ *Running / {
      src = $2; if (src == "unittests") src = $3
      bin = $0; sub(/.*\/deps\//, "", bin); sub(/-[0-9a-f]+(\.exe)?\)[[:space:]]*$/, "", bin)
      next
    }
    /^test .* \.\.\. (ok|FAILED|ignored)/ {
      name = $0; sub(/^test /, "", name); sub(/ \.\.\. .*/, "", name)
      st = $0; sub(/.* \.\.\. /, "", st); sub(/[, ].*/, "", st)
      print bin "|" src "::" name " " st
    }' | sort
}

# compare_lists <label> <expected file> <actual file>: same tests, same status each.
compare_lists() {
  local label="$1" want="$2" got="$3" d
  d="$(diff <(sort "$want") <(sort "$got"))"
  if [ -z "$d" ]; then
    pass "$label ($(wc -l < "$got") tests, same list and status)"
  else
    fail "$label" "differs from the registered list (< expected, > observed):"
    printf '%s\n' "$d" | head -40 | sed 's/^/    /'
  fi
}

# ---------------------------------------------------------------- T1, text identity
# Every file eab1c73 has under the ported paths is present and byte-identical, and no
# file is added there. One registered exception: in moirai-governance/src/model.rs,
# from its first `#[cfg(test)]` line to the end, `Event::new(` reads `Event::governed(`.
ported_dirs=(moirai-governance/src moirai-governance/examples moirai-protocol/src/governance)
check_text() {
  local want got missing extra f bad=0 n
  want="$(git -C "$GITREPO" ls-tree -r --name-only "$REF" -- "${ported_dirs[@]}" | sort)"
  if [ -z "$want" ]; then fail T1 "cannot list $REF in $GITREPO"; return; fi
  got="$(cd "$ROOT" && for d in "${ported_dirs[@]}"; do [ -d "$d" ] && find "$d" -type f; done | sort)"
  missing="$(comm -23 <(printf '%s\n' "$want") <(printf '%s\n' "$got"))"
  extra="$(comm -13 <(printf '%s\n' "$want") <(printf '%s\n' "$got") | sed '/^$/d')"
  [ -n "$missing" ] && { fail T1 "missing ported files: $(printf '%s ' $missing | head -c 600)"; bad=1; }
  [ -n "$extra" ] && { fail T1 "files not in $REF under the ported paths: $(printf '%s ' $extra)"; bad=1; }
  for f in $want; do
    [ -f "$ROOT/$f" ] || continue
    if [ "$f" = moirai-governance/src/model.rs ]; then
      n="$(git -C "$GITREPO" show "$REF:$f" | grep -n '^#\[cfg(test)\]$' | head -1 | cut -d: -f1)"
      if ! cmp -s <(git -C "$GITREPO" show "$REF:$f" | sed "${n},\$ s/Event::new(/Event::governed(/g") "$ROOT/$f"; then
        fail T1 "$f differs from $REF beyond the registered Event::governed substitution"; bad=1
      fi
    elif ! cmp -s <(git -C "$GITREPO" show "$REF:$f") "$ROOT/$f"; then
      fail T1 "$f differs from $REF"; bad=1
    fi
  done
  [ "$bad" = 0 ] && pass "T1 $(printf '%s\n' "$want" | wc -l) ported files identical to $REF (model.rs: registered substitution only)"
}

# ---------------------------------------------------------------- S1, no gate wired
# No admission machinery in the model plane's own code: protocol outside its governance
# module, crdt, interp, network. Comment lines are not code.
check_no_gate() {
  local hits
  hits="$(cd "$ROOT" && grep -rnE --include='*.rs' \
    '\b(AdmissionOracle|AdmissionRequest|set_oracle|drain_held|refresh_denominator|PlaneOracle|SharedPlane|PlaneHost|GovSubscriber|GovPlane|moirai_governance)\b' \
    moirai-protocol/src moirai-crdt/src moirai-interp/src moirai-network/src 2>/dev/null \
    | grep -v '^moirai-protocol/src/governance/' | grep -vE '^[^:]+:[0-9]+:[[:space:]]*//')"
  if [ -z "$hits" ]; then pass "S1 no admission machinery in the model plane's code"
  else fail S1 "admission machinery outside the governance code:"; printf '%s\n' "$hits" | head -20 | sed 's/^/    /'; fi
}

# ---------------------------------------------------------------- S2, no new admission bypass
# Exactly two implementations of AdmissionOracle in the workspace's code: AlwaysAdmit (the
# existing default) and the governance plane's PlaneOracle.
check_no_bypass() {
  local hits want
  hits="$(cd "$ROOT" && grep -rnE --include='*.rs' --exclude-dir=target --exclude-dir=.git 'impl(<[^>]*>)?[[:space:]]+([A-Za-z_]+::)*AdmissionOracle[[:space:]]+for[[:space:]]' . 2>/dev/null \
    | grep -v '/tests/' | grep -vE '^[^:]+:[0-9]+:[[:space:]]*//' \
    | sed -E 's/^\.\/([^:]+):[0-9]+:.*AdmissionOracle[[:space:]]+for[[:space:]]+([A-Za-z_]+).*/\1 \2/' | sort)"
  want="$(printf '%s\n' 'moirai-governance/src/plane.rs PlaneOracle' 'moirai-protocol/src/governance/admission.rs AlwaysAdmit')"
  if [ "$hits" = "$want" ]; then pass "S2 AdmissionOracle implemented by AlwaysAdmit and PlaneOracle only"
  else fail S2 "AdmissionOracle implementations are not exactly AlwaysAdmit and PlaneOracle:"; printf '%s\n' "$hits" | sed 's/^/    /'; fi
}

# ---------------------------------------------------------------- cargo checks
run() { # run <label> <log> <cmd...>; returns cargo's exit code
  local label="$1" log="$LOGDIR/$2"; shift 2
  (cd "$ROOT" && "$@") > "$log" 2>&1
}

check_tree() {
  local out
  # S3: nothing in the workspace depends on the governance crate yet (that is DT.12's wiring).
  if out="$(cd "$ROOT" && cargo tree --locked --workspace -i moirai-governance -e normal,build --prefix none 2>&1)"; then
    if [ "$(printf '%s\n' "$out" | grep -c '^moirai-')" = 1 ]; then pass "S3 no workspace crate depends on moirai-governance"
    else fail S3 "workspace crates depend on moirai-governance:"; printf '%s\n' "$out" | sed 's/^/    /'; fi
  else fail S3 "cargo tree -i moirai-governance failed: $(printf '%s' "$out" | tail -2)"; fi
  # S4: the lite build carries no curve crate and no entropy source; the default build is the signed one;
  # the protocol crate gains no cryptography and no arrow to the governance crate.
  if out="$(cd "$ROOT" && cargo tree --locked -p moirai-governance --no-default-features -e normal --prefix none 2>&1)"; then
    if printf '%s\n' "$out" | grep -qE '^(ed25519-dalek|curve25519-dalek|getrandom) '; then fail S4 "lite build pulls a crypto crate"
    else pass "S4a lite moirai-governance has no ed25519-dalek, curve25519-dalek or getrandom"; fi
  else fail S4 "cargo tree (lite) failed: $(printf '%s' "$out" | tail -2)"; fi
  if out="$(cd "$ROOT" && cargo tree --locked -p moirai-governance -e normal --prefix none 2>&1)" \
     && printf '%s\n' "$out" | grep -q '^ed25519-dalek '; then pass "S4b default moirai-governance is the signed build"
  else fail S4 "default moirai-governance does not pull ed25519-dalek"; fi
  if out="$(cd "$ROOT" && cargo tree --locked -p moirai-protocol --features serde,test_utils -e normal --prefix none 2>&1)"; then
    if printf '%s\n' "$out" | grep -qE '^(moirai-governance|ed25519-dalek|curve25519-dalek|sha2) '; then fail S4 "moirai-protocol depends on the governance crate or on a crypto crate"
    else pass "S4c moirai-protocol depends on no governance or crypto crate"; fi
  else fail S4 "cargo tree (protocol) failed: $(printf '%s' "$out" | tail -2)"; fi
}

check_cargo() {
  local got
  # C1: the whole workspace, every target, crypto on (the default).
  if run C1 c1_check_workspace.log "${CARGO[@]}" check -j 2 --locked --workspace --all-targets; then pass "C1 cargo check --workspace --all-targets"
  else fail C1 "workspace does not check: $(grep -m3 -E '^error' "$LOGDIR/c1_check_workspace.log" | tr '\n' ' ')"; fi
  # C2: the governance crate, every target, crypto off.
  if run C2 c2_check_lite.log "${CARGO[@]}" check -j 2 --locked -p moirai-governance --no-default-features --all-targets; then pass "C2 cargo check -p moirai-governance --no-default-features --all-targets"
  else fail C2 "lite governance does not check: $(grep -m3 -E '^error' "$LOGDIR/c2_check_lite.log" | tr '\n' ' ')"; fi
  # G1, G2: the governance crate's own tests, in each mode, the same list and status as at eab1c73.
  run G1 g1_gov_crypto.log "${CARGO[@]}" test -j 2 --locked -p moirai-governance --lib --examples --no-fail-fast
  got="$LOGDIR/g1.list"; parse_tests < "$LOGDIR/g1_gov_crypto.log" > "$got"
  compare_lists "G1 moirai-governance tests, crypto on" "$EXPECTED/gov_crypto_eab1c73.txt" "$got"
  run G2 g2_gov_lite.log "${CARGO[@]}" test -j 2 --locked -p moirai-governance --no-default-features --lib --examples --no-fail-fast
  got="$LOGDIR/g2.list"; parse_tests < "$LOGDIR/g2_gov_lite.log" > "$got"
  compare_lists "G2 moirai-governance tests, crypto off" "$EXPECTED/gov_lite_eab1c73.txt" "$got"
  # E: the Event fields and the ungoverned wire.
  run E e_event_fields.log "${CARGO[@]}" test -j 2 --locked -p moirai-protocol --features serde --test dt11_event_fields --no-fail-fast
  got="$LOGDIR/e.list"; parse_tests < "$LOGDIR/e_event_fields.log" > "$got"
  compare_lists "E dt11_event_fields" "$EXPECTED/e_event_fields.txt" "$got"
  # R1: lib tests of the four model-plane crates, one invocation, as at 425602e, plus the
  # protocol governance module's own tests as at eab1c73 (all ok), and nothing else.
  run R1 r1_lib.log "${CARGO[@]}" test -j 2 --locked -p moirai-protocol -p moirai-crdt -p moirai-interp -p moirai-network --lib --no-fail-fast
  got="$LOGDIR/r1.list"; parse_tests < "$LOGDIR/r1_lib.log" > "$got"
  compare_lists "R1 lib tests of protocol, crdt, interp, network" <(cat "$EXPECTED/r1_lib_425602e.txt" "$EXPECTED/protocol_governance_eab1c73.txt") "$got"
  # R2: the in-process integration tests of the same crates, as at 425602e.
  local targets=() t
  while read -r t; do [ -n "$t" ] && targets+=(--test "$t"); done < "$EXPECTED/r2_targets.txt"
  run R2 r2_int.log "${CARGO[@]}" test -j 2 --locked -p moirai-protocol -p moirai-crdt -p moirai-interp -p moirai-network "${targets[@]}" --no-fail-fast
  got="$LOGDIR/r2.list"; parse_tests < "$LOGDIR/r2_int.log" > "$got"
  compare_lists "R2 in-process integration tests" "$EXPECTED/r2_int_425602e.txt" "$got"
  # L: two model_node scenarios on loopback (a joiner that writes; the JSON descriptor hosted
  # and joined), as at 425602e. The node binary is the one this tree builds.
  if run L l_build.log "${CARGO[@]}" build -j 2 --locked -p moirai-interp --features network --example model_node; then
    run L l_l3.log "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network \
      --test nw03_joiner_writes_l3 --test ed20_join_without_metamodel_l3 --no-fail-fast
    got="$LOGDIR/l.list"; parse_tests < "$LOGDIR/l_l3.log" > "$got"
    compare_lists "L model_node scenarios nw03 and ed20" "$EXPECTED/l3_425602e.txt" "$got"
  else fail L "model_node does not build: $(grep -m3 -E '^error' "$LOGDIR/l_build.log" | tr '\n' ' ')"; fi
}

check_text
check_no_gate
check_no_bypass
if [ "$MODE" != static ]; then
  check_tree
  check_cargo
fi

if [ "$fails" = 0 ]; then echo "DT.11 ORACLE: PASS"; exit 0; fi
echo "DT.11 ORACLE: FAIL ($fails failing checks; logs in $LOGDIR)"
exit 1
