#!/usr/bin/env bash
# DT.166b gate (vault spec/items/DT.166b.md): one merge commit M of akira/moirai-modelstore 66a19fb
# (NW.31v's state-transfer refusals) into Detune's Moirai ba31c3f, first parent the last DT.166b
# oracle commit. Each check prints PASS or FAIL; exit 0 only when all pass, 1 on a FAIL, 2 on a set-up error.
# DT166B_CHECKS="a b" runs only those checks (a red proof, or an arm); such a run never counts as green:
# it exits 1 on a FAIL, else 3. Checks, in order: merge_shape oracle_unchanged one_side_paths
# both_side_lines nw31v_refusals dt166a_kept suite_by_name node_diff_transfer.
# Load: dt166a_kept, suite_by_name and node_diff_transfer start model_node processes under nodes.lock.
# Do not wrap this script in cargo.lock or nodes.lock: each step takes them itself.
#   tests/dt166b/gate.sh      (from anywhere: it cds to the repository)
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE=tests/dt166b
BASEC=ba31c3f THEIRS=66a19fb
LOCKS=/volatile/home/vp242103/.cache/cea-crdt-scratch
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/DT.166b/target}
SCRATCH=${DT166B_SCRATCH:-$LOCKS/DT.166b/gate}
C() { flock -w 3000 "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
fail=0; skipped=0
report() { if [ "$2" = 0 ]; then echo "PASS $1"; else echo "FAIL $1${3:+: $3}"; fail=1; fi; }
want() { if [ -z "${DT166B_CHECKS:-}" ] || [[ " $DT166B_CHECKS " == *" $1 "* ]]; then return 0; fi; echo "SKIP $1"; skipped=1; return 1; }
disk() { local free; free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9); [ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }; }
cd "$ROOT" || exit 2
for c in "$BASEC" "$THEIRS"; do git cat-file -e "$c^{commit}" || { echo "SETUP: $c is not in this repository"; exit 2; }; done
oracle=$(git log -n 1 --format=%H -E --grep='^DT\.166b oracle' HEAD)
[ -n "$oracle" ] || { echo "SETUP: no DT.166b oracle commit"; exit 2; }
base=$(git merge-base "$oracle" "$THEIRS")
mkdir -p "$SCRATCH" "$CARGO_TARGET_DIR" || exit 2

# 1. HEAD is one merge commit: first parent the last oracle commit, second 66a19fb; no tracked change.
if want merge_shape; then
  parents=$(git rev-list --parents -n 1 HEAD | cut -d' ' -f2-)
  dirty=$(git status --porcelain --untracked-files=no)
  report merge_shape "$([ "$parents" = "$oracle $(git rev-parse "$THEIRS")" ] && [ -z "$dirty" ]; echo $?)" "parents: $parents; want $oracle $(git rev-parse "$THEIRS"); dirty: $(echo $dirty | head -c 200)"
  [ $fail = 0 ] || [ -n "${DT166B_CHECKS:-}" ] || { echo "SKIP the other checks: HEAD is not M"; echo "DT166B_GATE fail=1"; exit 1; }
fi

# 2. This folder is the oracle commit's.
if want oracle_unchanged; then
  changed=$(git diff --name-only "$oracle" -- "$HERE"; git status --porcelain --untracked-files=all -- "$HERE")
  report oracle_unchanged "$([ -z "$changed" ]; echo $?)" "$(echo $changed | head -c 400)"
fi

# 3. Nothing one side alone changed since B (the merge base, f17980f) is lost or altered: each path
# only 66a19fb changed has 66a19fb's blob on M, each path only the oracle side changed has the oracle
# commit's blob (Detune's governance, its moirai-network transfer code, DT.166a's resolution). No port is registered.
if want one_side_paths; then
  os=$SCRATCH/one-side; rm -rf "$os"; mkdir -p "$os"
  git diff --name-only --no-renames "$base" "$oracle" | sort > "$os/ours"
  git diff --name-only --no-renames "$base" "$THEIRS" | sort > "$os/theirs"
  blob() { git rev-parse -q --verify "$1:$2" 2>/dev/null || echo none; }
  bad=""
  while read -r p; do [ "$(blob HEAD "$p")" = "$(blob "$THEIRS" "$p")" ] || bad+=" theirs:$p"; done < <(comm -13 "$os/ours" "$os/theirs")
  while read -r p; do [ "$(blob HEAD "$p")" = "$(blob "$oracle" "$p")" ] || bad+=" ours:$p"; done < <(comm -23 "$os/ours" "$os/theirs")
  report one_side_paths "$([ -z "$bad" ]; echo $?)" "$(comm -13 "$os/ours" "$os/theirs" | wc -l) 66a19fb-only and $(comm -23 "$os/ours" "$os/theirs" | wc -l) oracle-side-only paths; lost or changed:$(echo $bad | head -c 400)"
fi

# 4. In every path both sides changed since B (tcsb.rs at the spec commit), every non-blank line
# either side added (git diff -U0 B..side) is a line of M's file, byte for byte: Detune's governance
# lines and DT.166a's admitted mask on one side, NW.31v's snapshot checks on the other.
if want both_side_lines; then
  bs=$SCRATCH/both-side; rm -rf "$bs"; mkdir -p "$bs"; bad=""; n=0
  both=$(comm -12 <(git diff --name-only --no-renames "$base" "$oracle" | sort) <(git diff --name-only --no-renames "$base" "$THEIRS" | sort))
  for p in $both; do
    git show "HEAD:$p" > "$bs/m" 2>/dev/null || { bad+=" gone:$p"; continue; }
    for side in "$oracle" "$THEIRS"; do
      tag=ours; [ "$side" = "$THEIRS" ] && tag=theirs
      git diff -U0 --no-renames "$base" "$side" -- "$p" | grep '^+' | grep -v '^+++ ' | cut -c2- | grep -v '^[[:space:]]*$' | sort -u > "$bs/add"
      n=$((n + $(wc -l < "$bs/add")))
      miss=$(grep -vxF -f "$bs/m" "$bs/add" | wc -l)
      [ "$miss" = 0 ] || { bad+=" $tag:$p:$miss"; grep -vxF -f "$bs/m" "$bs/add" | sed "s|^|$tag $p: |" >> "$bs/missing.txt"; }
    done
  done
  report both_side_lines "$([ -n "$both" ] && [ -z "$bad" ]; echo $?)" "paths: $(echo $both); added lines checked $n; missing (side:path:count):$bad; first: $(head -n 2 "$bs/missing.txt" 2>/dev/null | tr '\n' ' ' | head -c 300)"
fi

# 5. NW.31v's oracle, its registered command: the 32 tests (nw31v_protocol_* and nw31v_adapter_*,
# fifteen refusal cases and one sound transfer per path) ok by name, exit 0.
if want nw31v_refusals; then
  disk
  C test -j 2 --locked -p moirai-crdt -p moirai-netstack-crdt --test nw31v_snapshot_refusals --no-fail-fast -- --test-threads=1 > "$SCRATCH/nw31v.log" 2>&1; code=$?
  ok=$(grep -E '^test nw31v_(protocol|adapter)_[a-z0-9_]+ \.\.\. ok$' "$SCRATCH/nw31v.log" | sort -u | wc -l)
  report nw31v_refusals "$([ $code = 0 ] && [ "$ok" = 32 ]; echo $?)" "exit $code, $ok of 32 ok; $(grep -E '^test .* FAILED$|^error' "$SCRATCH/nw31v.log" | head -n 4 | tr '\n' ' ' | head -c 400)"
fi

# 6. DT.166a's kept checks on M, through its own gate: builds (workspace and moirai-interp with network,
# all targets; the launcher's release lines), DT.74's multi-value strings on two model_nodes, NW.31o's
# library and serde checks, the four digest tests alone. Exit 3 (all selected passed) and four PASS.
if want dt166a_kept; then
  keep=(builds dt74_mv_strings nw31o_library_and_serde digest_tests_solo)
  out=$(DT166A_CHECKS="${keep[*]}" DT166A_SCRATCH="$SCRATCH/dt166a" bash tests/dt166a/gate.sh 2>&1); code=$?
  echo "$out" > "$SCRATCH/dt166a-gate.log"
  bad=""; for c in "${keep[@]}"; do grep -q "^PASS $c\$" <<<"$out" || bad+=" $c"; done
  report dt166a_kept "$([ $code = 3 ] && [ -z "$bad" ]; echo $?)" "exit $code (3 = all selected passed); not PASS:$bad; $(grep '^FAIL' <<<"$out" | head -n 2 | tr '\n' ' ' | head -c 400)"
fi

# 7. Every test ok at ba31c3f is ok on M by name, under DT.166a's suite (names-ba31c3f.txt is DT.166a
# round 6's run of the same suite on ba31c3f), and the suite's builds exit 0.
if want suite_by_name; then
  disk
  bash tests/dt166a/suite.sh "$ROOT" "$SCRATCH/suite" > "$SCRATCH/suite.out" 2>&1
  got=$(grep ' ok$' "$SCRATCH/suite/names.txt" 2>/dev/null | sort -u)
  lost=$(comm -23 <(grep ' ok$' "$HERE/names-ba31c3f.txt" | sort -u) <(echo "$got"))
  builds=$(grep -E '^B[12] ' "$SCRATCH/suite/exit.txt" 2>/dev/null | grep -vc ' 0$')
  report suite_by_name "$([ -z "$lost" ] && [ "$builds" = 0 ] && [ -s "$SCRATCH/suite/names.txt" ]; echo $?)" \
    "$(tail -n 1 "$SCRATCH/suite.out"); ok at ba31c3f and not ok on M: $(printf '%s' "$lost" | grep -c .) [$(echo $lost | head -c 300)]"
fi

# 8. DT.164a7's node differential on the two transfer scenarios: 388715b's model_node and M's give
# equal normalized observables on nw18_tcp_transfer_l3 and nw18_zenoh_transfer_l3 (adopt_state and the
# governed admitted mask through a node), names as registered (tests/dt164/node_diff.sh, exit 0).
# A 388715b reference already built by DT.164a7 is reused if present. DT164A7_CAND_NODE passes through.
if want node_diff_transfer; then
  disk; nd=$SCRATCH/nd; mkdir -p "$nd"
  for d in ref ref-target; do [ -e "$nd/$d" ] || [ ! -d "$LOCKS/DT.164a7/$d" ] || ln -s "$LOCKS/DT.164a7/$d" "$nd/$d"; done
  DT164A7_SCRATCH=$nd DT164A7_TARGET=$CARGO_TARGET_DIR bash tests/dt164/node_diff.sh nw18_tcp_transfer_l3 nw18_zenoh_transfer_l3 > "$SCRATCH/node_diff.log" 2>&1; code=$?
  report node_diff_transfer "$code" "exit $code; $(grep -E '^(S1|S2|C|D|N) (PASS|FAIL)|^node_diff' "$SCRATCH/node_diff.log" | head -n 8 | tr '\n' ' ' | head -c 500)"
fi

echo "DT166B_GATE fail=$fail"
[ $fail = 0 ] || exit 1
[ $skipped = 0 ] || exit 3
exit 0
