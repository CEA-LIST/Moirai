#!/usr/bin/env bash
# DT.166a gate (vault spec/items/DT.166a.md): one merge commit M of akira/moirai-modelstore f17980f
# into Detune's Moirai 00be01c, first parent the last DT.166a oracle commit. Each check prints
# PASS or FAIL; exit 0 only when all pass, 1 on a FAIL, 2 on a set-up error.
# DT166A_CHECKS="a b" runs only those checks (a red proof); such a run never counts as green:
# it exits 1 on a FAIL, else 3. Checks, in order: merge_shape oracle_unchanged old_paths_gone
# one_side_paths builds suite_by_name dt74_mv_strings nw31o_library_and_serde digest_tests_solo node_diff.
# Load: suite_by_name and node_diff start model_node and router processes under nodes.lock.
#   tests/dt166a/gate.sh      (from the lane root or anywhere: it cds to the repository)
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE=tests/dt166a
OURS=00be01c THEIRS=f17980f
LOCKS=/volatile/home/vp242103/.cache/cea-crdt-scratch
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/DT.166a/target}
SCRATCH=${DT166A_SCRATCH:-$LOCKS/DT.166a/gate}
C() { flock -w 3000 "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
fail=0; skipped=0
report() { if [ "$2" = 0 ]; then echo "PASS $1"; else echo "FAIL $1${3:+: $3}"; fail=1; fi; }
want() { if [ -z "${DT166A_CHECKS:-}" ] || [[ " $DT166A_CHECKS " == *" $1 "* ]]; then return 0; fi; echo "SKIP $1"; skipped=1; return 1; }
disk() { local free; free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9); [ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }; }
# A baseline's ok lines with renamed.tsv applied: a renamed test expected under its new name, a deleted one not expected.
expect() { awk -F'\t' -v l="$1" 'NR == FNR { if ($1 == l) m[$2] = $3; next } / ok$/ { if ($0 in m) { if (m[$0] != "-") print m[$0]; next } print }' "$HERE/renamed.tsv" "$HERE/$1" | sort -u; }
cd "$ROOT" || exit 2
for c in "$OURS" "$THEIRS"; do git cat-file -e "$c^{commit}" || { echo "SETUP: $c is not in this repository"; exit 2; }; done
oracle=$(git log -n 1 --format=%H -E --grep='^DT\.166a oracle' HEAD)
[ -n "$oracle" ] || { echo "SETUP: no DT.166a oracle commit"; exit 2; }
mkdir -p "$SCRATCH" "$CARGO_TARGET_DIR" || exit 2

# 1. HEAD is one merge commit: first parent the last oracle commit, second f17980f; no tracked change.
if want merge_shape; then
  parents=$(git rev-list --parents -n 1 HEAD | cut -d' ' -f2-)
  dirty=$(git status --porcelain --untracked-files=no)
  report merge_shape "$([ "$parents" = "$oracle $(git rev-parse "$THEIRS")" ] && [ -z "$dirty" ]; echo $?)" "parents: $parents; want $oracle $(git rev-parse "$THEIRS"); dirty: $(echo $dirty | head -c 200)"
  # The checks below are claims about M; on any other HEAD a full run would test the wrong commit.
  [ $fail = 0 ] || [ -n "${DT166A_CHECKS:-}" ] || { echo "SKIP the other checks: HEAD is not M"; echo "DT166A_GATE fail=1"; exit 1; }
fi

# 2. The oracle's files are the oracle commit's: this folder, and every test file it ported or added (ported.sha256).
if want oracle_unchanged; then
  changed=$(git diff --name-only "$oracle" -- "$HERE"; git status --porcelain --untracked-files=all -- "$HERE")
  ported=$(sha256sum --quiet -c "$HERE/ported.sha256" 2>&1)
  report oracle_unchanged "$([ -z "$changed$ported" ]; echo $?)" "$(echo $changed $ported | head -c 400)"
fi

# 3. No compiled Rust file names Léo's removed module paths (c6a4989: crdt -> data_type, EvalNested -> state::log).
if want old_paths_gone; then
  hits=$(git grep -n -E '(^|[^_a-z])crdt::(eval|query|policy|redundancy|replicated_data_type)\b|moirai_protocol::crdt\b|crate::crdt\b' -- '*.rs' ':!vendor' ':!*/ecm2_parked/*' ':!moirai-interp/tests/fixtures/xm02/*' ':!moirai-interp/tests/fixtures/xm03/*')
  report old_paths_gone "$([ -z "$hits" ]; echo $?)" "$(echo "$hits" | head -n 6 | tr '\n' ' ')"
fi

# 3b. Nothing one side alone changed is lost: with B the merge base of the oracle commit and
# f17980f, every path only f17980f changed since B has f17980f's blob on M (or is absent with it),
# and every path only the oracle side changed has the oracle commit's blob. The one exception is a
# path listed in ported-src.tsv (a port of Detune-only source to Léo's names, registered by the
# validator before the merge; none at the spec commit), whose inline test text (from its first
# column-0 #[cfg(test)] line to the end) must stay the oracle commit's; its diff is kept in
# $SCRATCH/one-side/ported.diff. A port the merge needs and the list lacks stops the executor.
inline_tests() { git show "$1:$2" 2>/dev/null | awk 'on { print; next } /^#\[cfg\(test\)\]/ { on = 1; print }'; }
if want one_side_paths; then
  base=$(git merge-base "$oracle" "$THEIRS"); os=$SCRATCH/one-side; rm -rf "$os"; mkdir -p "$os"
  git diff --name-only --no-renames "$base" "$oracle" | sort > "$os/ours"
  git diff --name-only --no-renames "$base" "$THEIRS" | sort > "$os/theirs"
  grep -v '^#' "$HERE/ported-src.tsv" | cut -f1 | sort > "$os/allowed"
  blob() { git rev-parse -q --verify "$1:$2" 2>/dev/null || echo none; }
  bad=""; nport=0
  while read -r p; do [ "$(blob HEAD "$p")" = "$(blob "$THEIRS" "$p")" ] || bad+=" theirs:$p"; done < <(comm -13 "$os/ours" "$os/theirs")
  while read -r p; do
    [ "$(blob HEAD "$p")" = "$(blob "$oracle" "$p")" ] && continue
    if grep -qxF -- "$p" "$os/allowed" && [ "$(blob HEAD "$p")" != none ] && [ "$(inline_tests HEAD "$p")" = "$(inline_tests "$oracle" "$p")" ]; then
      nport=$((nport + 1)); git diff "$oracle" HEAD -- "$p" >> "$os/ported.diff"
    else bad+=" ours:$p"; fi
  done < <(comm -23 "$os/ours" "$os/theirs")
  report one_side_paths "$([ -z "$bad" ]; echo $?)" "$(comm -13 "$os/ours" "$os/theirs" | wc -l) f17980f-only and $(comm -23 "$os/ours" "$os/theirs" | wc -l) oracle-side-only paths; listed ports changed $nport; lost or changed:$(echo $bad | head -c 400)"
fi

# 4. Builds: the workspace, all targets; moirai-interp with network, all targets; the launcher's two release lines
# (repos/ledgera-detune run/participant_images.py, as DT.164b's B), target/release deleted after.
if want builds; then
  disk; bad=""
  for args in "--workspace --all-targets" "-p moirai-interp --features network --all-targets"; do
    out=$(C build -j 2 --locked $args 2>&1) || bad+=" [$args: $(echo "$out" | grep -E '^error' | head -n 2 | tr '\n' ' ')]"
  done
  for args in "-p moirai-interp --features network --example model_node --example audit_replay" "-p moirai-router -p gov-mint"; do
    out=$(RUSTUP_TOOLCHAIN=stable C build --release -j 2 --offline --locked $args 2>&1) || bad+=" [release $args: $(echo "$out" | grep -E '^error' | head -n 2 | tr '\n' ' ')]"
  done
  rm -rf "$CARGO_TARGET_DIR/release"
  report builds "$([ -z "$bad" ]; echo $?)" "$bad"
fi

# 5. Every test ok at 00be01c and every test ok at f17980f is ok on M by name (suite.sh, the same
# commands as the baselines), renamed.tsv applied; and the suite's builds exit 0.
if want suite_by_name; then
  disk
  bash "$HERE/suite.sh" "$ROOT" "$SCRATCH/suite" > "$SCRATCH/suite.out" 2>&1
  got=$(grep ' ok$' "$SCRATCH/suite/names.txt" 2>/dev/null | sort -u)
  l1=$(comm -23 <(expect names-$OURS.txt) <(echo "$got")); l2=$(comm -23 <(expect names-$THEIRS.txt) <(echo "$got"))
  builds=$(grep -E '^B[12] ' "$SCRATCH/suite/exit.txt" 2>/dev/null | grep -vc ' 0$')
  report suite_by_name "$([ -z "$l1$l2" ] && [ "$builds" = 0 ] && [ -s "$SCRATCH/suite/names.txt" ]; echo $?)" \
    "$(tail -n 1 "$SCRATCH/suite.out"); not ok from $OURS: $(printf '%s' "$l1" | grep -c .) [$(echo $l1 | head -c 300)]; from $THEIRS: $(printf '%s' "$l2" | grep -c .) [$(echo $l2 | head -c 300)]"
fi

# 6. DT.74's multi-value strings on the merged model_node: the oracle's node test, run alone with
# --nocapture (libtest hides a passing test's lines), exits 0, its five checks PASS and libtest's result line reads 1 passed.
if want dt74_mv_strings; then
  disk
  { C build -j 2 --locked -p moirai-interp --features network --example model_node &&
    MOIRAI_E2E_INTERP_NODE_BIN=$CARGO_TARGET_DIR/debug/examples/model_node DT14_SCRATCH=$SCRATCH/dt74 \
      flock -w 3000 "$LOCKS/cargo.lock" flock -w 3600 "$LOCKS/nodes.lock" nice -n 10 cargo test -j 2 --locked \
      -p moirai-interp --features network --test dt166a_mv_strings_l3 -- --test-threads=1 --nocapture; } > "$SCRATCH/dt74.log" 2>&1; code=$?
  t=$(grep -c '^test result: ok\. 1 passed' "$SCRATCH/dt74.log")  # with --nocapture the test's lines split its ok line
  n=$(grep -cE '^DT\.14 CHECK DT166A-MV MV-(UP|SERVED|ADD|CONFLICT|RESOLVED) PASS' "$SCRATCH/dt74.log")
  report dt74_mv_strings "$([ $code = 0 ] && [ "$t" = 1 ] && [ "$n" = 5 ]; echo $?)" "exit $code, ok line $t, PASS checks $n of 5; $(grep -E '^DT\.14 CHECK DT166A-MV .* FAIL' "$SCRATCH/dt74.log" | head -n 2 | tr '\n' ' ' | head -c 400)"
fi

# 7. NW.31o's gate, the two checks Cam's gate names: the seven library crates depend on no Moirai crate;
# moirai-crdt's default features keep serde (D5). Run as NW.31q runs it: exit 3 and both PASS.
if want nw31o_library_and_serde; then
  keep=(library_depends_on_no_moirai_crate crdt_default_features_keep_serde)
  if [ ! -f tests/nw31o/gate.sh ]; then report nw31o_library_and_serde 1 "tests/nw31o/gate.sh is not in the tree"; else
    out=$(NW31O_CHECKS="${keep[*]}" NW31O_SCRATCH="$SCRATCH/nw31o" NW31O_LOCKS="$LOCKS" bash tests/nw31o/gate.sh 2>&1); code=$?
    echo "$out" > "$SCRATCH/nw31o-gate.log"
    bad=""; for c in "${keep[@]}"; do grep -qx "PASS $c" <<<"$out" || bad+=" $c"; done
    report nw31o_library_and_serde "$([ $code = 3 ] && [ -z "$bad" ]; echo $?)" "exit $code (3 = all selected passed); not PASS:$bad"
  fi
fi

# 7b. The four digest tests renamed.tsv takes out of the W step pass where moirai-netstack's
# serde_json preserve_order is not unified in: moirai-semantics and moirai-network's lib tested alone.
if want digest_tests_solo; then
  disk
  { C test -j 2 --locked --no-fail-fast -p moirai-semantics --lib --test ar02_declarations_accepted -- --test-threads=1 digest ar02_m1
    C test -j 2 --locked --no-fail-fast -p moirai-network --lib -- --test-threads=1 workload::tests::digests; } > "$SCRATCH/solo.log" 2>&1
  n=$(grep -cE '^test (ar02_m1_the_described_declarations_are_read_and_the_table_is_the_one_without_them|workload::tests::digests_agree_across_key_ordering|digest::tests::the_digest_ignores_whitespace_and_key_order|digest::tests::the_digest_is_over_the_compact_key_sorted_form_and_moves_when_it_changes) \.\.\. ok$' "$SCRATCH/solo.log")
  report digest_tests_solo "$([ "$n" = 4 ]; echo $?)" "$n of 4 ok ($SCRATCH/solo.log)"
fi

# 8. DT.164a7's node differential at M: 388715b's model_node and M's give equal normalized
# observables on its 13 governed scenarios and the registered names (tests/dt164/node_diff.sh, exit 0).
# This is where the governance gating of tcsb, replica and event, the DT.53 refusals and the Zenoh
# tag filter show as node behavior. A 388715b reference already built by DT.164a7 is reused if present.
if want node_diff; then
  disk; nd=$SCRATCH/nd; mkdir -p "$nd"
  for d in ref ref-target; do [ -e "$nd/$d" ] || [ ! -d "$LOCKS/DT.164a7/$d" ] || ln -s "$LOCKS/DT.164a7/$d" "$nd/$d"; done
  DT164A7_SCRATCH=$nd DT164A7_TARGET=$CARGO_TARGET_DIR bash tests/dt164/node_diff.sh > "$SCRATCH/node_diff.log" 2>&1; code=$?
  report node_diff "$code" "exit $code; $(grep -E '^(S1|S2|C|N) (PASS|FAIL)|^D FAIL|^node_diff' "$SCRATCH/node_diff.log" | head -n 8 | tr '\n' ' ' | head -c 500)"
fi

echo "DT166A_GATE fail=$fail"
[ $fail = 0 ] || exit 1
[ $skipped = 0 ] || exit 3
exit 0
