#!/usr/bin/env bash
# NW.31o gate (vault spec/items/NW.31o.md): one merge commit M of
# akira/moirai-network 7661da2 into akira/moirai-modelstore (first parent: this
# oracle's commit on f1e0045). Checks, each printed PASS or FAIL. Exit 0 only
# when all pass, 2 on a set-up error. NW31O_CHECKS="a b" runs only those checks
# (red proofs); such a run never counts as green: it exits 1 on a FAIL, else 3.
set -uo pipefail
export LC_ALL=C
export CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
THEIRS=7661da2
LOCKS=${NW31O_LOCKS:-$HOME/.cache/cea-crdt-scratch}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$HOME/.cache/cea-crdt-scratch/NW.31o/target}
SCRATCH=${NW31O_SCRATCH:-$HOME/.cache/cea-crdt-scratch/NW.31o/gate}
ARACHNE=${NW31O_ARACHNE:-$ROOT/../../../arachne-model-plane}
ARACHNE_REV=f3f94bb
HERE=tests/nw31o
THEIRS_P=(-p moirai-protocol -p moirai-crdt -p moirai-fuzz -p moirai-macros -p moirai-netstack -p moirai-netstack-testkit -p moirai-netstack-transport -p moirai-netstack-crdt -p moirai-netstack-node -p moirai-netstack-http -p moirai-netstack-router -p moirai-netstack-start)
LIB=(moirai-netstack moirai-netstack-testkit moirai-netstack-transport moirai-netstack-node moirai-netstack-http moirai-netstack-router moirai-netstack-start)
# NW.31m's checks kept on M, its own and NW.31k's (nested); the others are about
# their own change sets, lock, README or upstream-alone PR form (spec, section Gate).
NW31M_KEEP=(oracle_unchanged wire_v1_unchanged_port_additive ask_back_oracle_tests existing_tests_green_by_name e2e_one_sided_pause_generated_nodes fmt)
NW31K_KEEP=(in_process_transfer log_serde_round_trip composite_transfer snapshot_refusals nw31j_http_tests nw31j_crdt_tests nw31j_start_tests nw31j_node_builds nw31j_e2e_three_generated_nodes_router_pause_resume nw31j_generated_crate_is_arachne_output nw31j_fmt e2e_late_awset_node_joins_by_state_transfer fmt)
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
cargo_nodes() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
fail=0; skipped=0
report() { if [ "$2" = 0 ]; then echo "PASS $1"; else echo "FAIL $1${3:+: $3}"; fail=1; fi; }
want() { if [ -z "${NW31O_CHECKS:-}" ] || [[ " $NW31O_CHECKS " == *" $1 "* ]]; then return 0; fi; echo "SKIP $1"; skipped=1; return 1; }
names() { bash "$HERE/names.sh"; }
# A baseline list with renamed.txt applied: a renamed test expected under its new name, a deleted one not expected.
expect() { awk -F'\t' -v l="$1" 'NR == FNR { if ($1 == l) m[$2] = $3; next } $0 in m { if (m[$0] != "-") print m[$0]; next } { print }' "$HERE/renamed.txt" "$HERE/$1" | sort -u; }
lost() { comm -23 <(expect "$1") <(echo "$2"); }
disk() { local free; free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9); [ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }; }
cd "$ROOT" || exit 2
git cat-file -e "$THEIRS^{commit}" || { echo "SETUP: $THEIRS is not in this repository"; exit 2; }
mkdir -p "$SCRATCH" "$CARGO_TARGET_DIR" || exit 2
oracle=$(git log -n 1 --format=%H -E --grep='^NW\.31o oracle' -- "$HERE/gate.sh")
[ -n "$oracle" ] || { echo "SETUP: no NW.31o oracle commit of $HERE/gate.sh"; exit 2; }

# 1. HEAD is one merge commit: first parent the oracle commit, second 7661da2; the tree is clean.
if want merge_shape; then
  parents=$(git rev-list --parents -n 1 HEAD | cut -d' ' -f2-)
  dirty=$(git status --porcelain --untracked-files=no)
  report merge_shape "$([ "$parents" = "$oracle $(git rev-parse "$THEIRS")" ] && [ -z "$dirty" ]; echo $?)" "parents: $parents; dirty: $(echo $dirty | head -c 200)"
fi

# 2. The oracle files are the oracle commit's, and every test file this oracle
# ported for the merge (ported.sha256: 25 path ports, NW.31k's two transfer tests
# on our adopt) is byte for byte as ported.
if want oracle_unchanged; then
  changed=$(git diff --name-only "$oracle" -- "$HERE"; git status --porcelain --untracked-files=all -- "$HERE")
  ported=$(sha256sum --quiet -c "$HERE/ported.sha256" 2>&1)
  report oracle_unchanged "$([ -z "$changed$ported" ]; echo $?)" "$(echo $changed $ported | head -c 400)"
fi

# 3. One state transfer survives: one StateSnapshot type and one snapshot and adopt
# pair (Tcsb's and Replica's) defined in moirai-protocol.
if want one_state_transfer; then
  n() { grep -rE "$1" moirai-protocol/src --include=*.rs | wc -l; }
  s=$(n 'struct StateSnapshot\b'); a=$(n '^\s*pub(\(crate\))? fn adopt\b'); p=$(n '^\s*pub(\(crate\))? fn snapshot\b')
  report one_state_transfer "$([ "$s" = 1 ] && [ "$a" = 2 ] && [ "$p" = 2 ]; echo $?)" "StateSnapshot $s, fn adopt $a, fn snapshot $p (want 1, 2, 2)"
fi

# 4. Builds: the workspace, all targets; moirai-interp with network; the netstack
# crates with Zenoh (default) and without.
if want builds; then
  disk; bad=""
  for args in "--workspace --all-targets" "-p moirai-interp --features network --all-targets" \
      "-p moirai-netstack-transport -p moirai-netstack-start -p moirai-netstack-http -p moirai-netstack-crdt -p moirai-netstack-testkit --all-targets" \
      "-p moirai-netstack-node --features zenoh" "-p moirai-netstack-transport -p moirai-netstack-node --no-default-features"; do
    out=$(cargo_ build -j 2 --locked $args 2>&1) || bad+=" [$args: $(echo "$out" | grep -E '^error' | head -n 2 | tr '\n' ' ')]"
  done
  report builds "$([ -z "$bad" ]; echo $?)" "$bad"
fi

# 5. Every test that passed at f1e0045 passes on M by name: EC.11's harness
# (moirai-interp/tests/ec11/regression.sh at f1e0045, run as XM.03's
# tests/xm03/regression.sh runs it, its scratch folder NW.31o/reg) on HEAD, every
# "ok" line of base-f1e0045-names.txt (XM.03's run at f1e0045); then the four
# crates that harness does not test, against names-f1e0045-A3.txt.
if want tests_f1e0045_by_name; then
  disk
  reg=$HOME/.cache/cea-crdt-scratch/NW.31o/reg; mkdir -p "$reg" || exit 2
  git show f1e0045:moirai-interp/tests/ec11/regression.sh | sed -e 's|cea-crdt-scratch/EC\.11|cea-crdt-scratch/NW.31o/reg|g' > "$reg/regression.sh"
  grep -q 'NW.31o/reg' "$reg/regression.sh" || { echo "SETUP: the harness substitution did not apply"; exit 2; }
  rm -rf "$SCRATCH/ours"
  EC11_REPO=$ROOT EC11_COMMIT=HEAD bash "$reg/regression.sh" "$SCRATCH/ours" > "$SCRATCH/ours.log" 2>&1; code=$?
  [ $code = 75 ] && { echo "SETUP: DISK (EC.11's harness)"; exit 2; }
  l1=$(comm -23 <(expect base-f1e0045-names.txt | grep ' ok$') <(grep ' ok$' "$SCRATCH/ours/names.txt" 2>/dev/null))
  cargo_ test -j 2 --locked --no-run -p moirai-router -p moirai-relay -p moirai-bootnode -p moirai-dashboard > "$SCRATCH/ours-A3-build.log" 2>&1
  out=$(cargo_nodes test -j 2 --locked --no-fail-fast -p moirai-router -p moirai-relay -p moirai-bootnode -p moirai-dashboard 2>&1); echo "$out" > "$SCRATCH/ours-A3.log"
  l2=$(lost names-f1e0045-A3.txt "$(echo "$out" | names)")
  report tests_f1e0045_by_name "$([ -z "$l1$l2" ]; echo $?)" "harness exit $code, $(printf '%s' "$l1" | grep -c .) not ok: $(echo $l1 | head -c 300) | A3: $(echo $l2 | head -c 200)"
fi

# 6. Every test that passed at 7661da2 passes on M by name (that side's packages and command).
if want tests_7661da2_by_name; then
  disk
  router="$CARGO_TARGET_DIR/debug/moirai-netstack-router"; rm -f "$router"
  cargo_ build -j 2 --locked -p moirai-netstack-router --bin moirai-netstack-router > "$SCRATCH/router.log" 2>&1
  cargo_ test -j 2 --locked --no-run "${THEIRS_P[@]}" > "$SCRATCH/theirs-B-build.log" 2>&1
  out=$(NW31I_ROUTER_BIN="$router" NW31I_DIR="$SCRATCH/start-run" cargo_nodes test -j 2 --locked --no-fail-fast "${THEIRS_P[@]}" -- --test-threads=1 2>&1)
  echo "$out" > "$SCRATCH/theirs-B.log"
  l=$(lost names-7661da2-B.txt "$(echo "$out" | names)")
  report tests_7661da2_by_name "$([ -z "$l" ]; echo $?)" "not ok: $(echo $l | head -c 400) $(echo "$out" | grep -E '^error' | head -n 2)"
fi

# 7. NW.31m's gate on M (NW.31k's and NW.31j's inside it): each kept check PASS by name.
if want nw31_gates_kept_checks; then
  disk
  if [ ! -f tests/nw31m/gate.sh ]; then
    report nw31_gates_kept_checks 1 "tests/nw31m/gate.sh is not in the tree"
  else
    out=$(NW31M_SCRATCH="$SCRATCH/nw31m" NW31M_LOCKS="$LOCKS" bash tests/nw31m/gate.sh 2>&1); code=$?
    echo "$out" > "$SCRATCH/nw31m-gate.log"
    bad=""
    # A here-string, not a pipe: grep -q stops early and pipefail would read the writer's SIGPIPE as a miss.
    for c in "${NW31M_KEEP[@]}"; do grep -qx "PASS $c" <<<"$out" || bad+=" nw31m:$c"; done
    for c in "${NW31K_KEEP[@]}"; do grep -qx "  nw31k: PASS $c" <<<"$out" || bad+=" nw31k:$c"; done
    report nw31_gates_kept_checks "$([ -z "$bad" ]; echo $?)" "exit $code; not PASS:$bad $(echo "$out" | grep -E '^SETUP' | head -n 1)"
  fi
fi

# 8. Arachne's interpreter line (f3f94bb, read only) beside M: its workspace builds
# and every test that passed beside f1e0045 passes by name.
if want arachne_interpreter_line; then
  disk
  w="$SCRATCH/arachne"; rm -rf "$w"; mkdir -p "$w/arachne-model-plane" "$w/moirai-model-plane" || exit 2
  git -C "$ARACHNE" archive "$ARACHNE_REV" | tar -x -C "$w/arachne-model-plane" || exit 2
  git archive HEAD | tar -x -C "$w/moirai-model-plane" || exit 2
  # git archive dates files at their commit: touch them so cargo never reuses another tree's artifacts.
  find "$w" -type f -exec touch {} +
  out=$(cd "$w/arachne-model-plane" && CARGO_TARGET_DIR="$SCRATCH/target-arachne" cargo_ test -j 2 --no-fail-fast --workspace 2>&1); code=$?
  echo "$out" > "$SCRATCH/arachne.log"
  l=$(lost names-arachne-f3f94bb.txt "$(echo "$out" | names)")
  report arachne_interpreter_line "$([ -z "$l" ]; echo $?)" "exit $code; not ok: $(echo $l | head -c 400) $(echo "$out" | grep -E '^error' | head -n 2)"
  rm -rf "$w"
fi

# 9. The library crates depend on no Moirai crate (normal, build and dev edges).
if want library_depends_on_no_moirai_crate; then
  bad=""
  for c in "${LIB[@]}"; do
    deps=$(cargo_ tree --locked -e normal,build,dev -p "$c" --prefix none --format '{p}' 2>&1) || { bad+=" $c: $(echo "$deps" | grep -E '^error' | head -n 1)"; continue; }
    hit=$(echo "$deps" | grep -E '^moirai-' | grep -Ev '^moirai-netstack' | cut -d' ' -f1 | sort -u)
    [ -z "$hit" ] || bad+=" $c: $(echo $hit)"
  done
  deps=$(cargo_ tree --locked -e normal,build,dev -p moirai-netstack-crdt --prefix none --format '{p}' 2>&1) || bad+=" moirai-netstack-crdt: $(echo "$deps" | grep -E '^error' | head -n 1)"
  hit=$(echo "$deps" | grep -E '^moirai-(network|interp|semantics|bootnode|relay|router|dashboard) ' | cut -d' ' -f1 | sort -u)
  [ -z "$hit" ] || bad+=" moirai-netstack-crdt: $(echo $hit)"
  report library_depends_on_no_moirai_crate "$([ -z "$bad" ]; echo $?)" "$bad"
fi

# 10. Cam's D5: moirai-crdt keeps serde among its default features (ours; Léo's 215c6df dropped it).
if want crdt_default_features_keep_serde; then
  d=$(cargo_ metadata --locked --no-deps --format-version 1 2>/dev/null | jq -c '.packages[] | select(.name == "moirai-crdt") | .features.default')
  report crdt_default_features_keep_serde "$(jq -e 'index("serde") != null' <<<"$d" >/dev/null 2>&1; echo $?)" "moirai-crdt default = $d"
fi

echo "NW31O_GATE fail=$fail skipped=$skipped"
[ $fail = 0 ] && [ $skipped = 1 ] && exit 3
exit $fail
