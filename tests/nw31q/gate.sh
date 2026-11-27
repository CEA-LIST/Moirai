#!/usr/bin/env bash
# NW.31q gate (vault spec/items/NW.31q.md): one merge commit M of
# akira/moirai-network a0165bd (NW.31n's Zenoh tag filter) into
# akira/moirai-modelstore. Checks, each printed PASS or FAIL. Exit 0 only when
# all pass, 2 on a set-up error.
set -uo pipefail
export LC_ALL=C
export CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
THEIRS=a0165bd
LOCKS=${NW31Q_LOCKS:-$HOME/.cache/cea-crdt-scratch}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$HOME/.cache/cea-crdt-scratch/NW.31q/target}
SCRATCH=${NW31Q_SCRATCH:-$HOME/.cache/cea-crdt-scratch/NW.31q/gate}
NEW_TESTS=(nw31n_dialled_nodes_hand_on_each_frame_once nw31n_every_put_carries_a_tag_and_the_payload_is_wire_v1
  nw31n_a_repeated_tag_is_dropped_and_the_memory_is_bounded nw31n_equal_tags_of_two_senders_are_both_handed_on
  nw31n_untagged_frames_are_always_handed_on)
NW31O_KEEP=(builds tests_7661da2_by_name library_depends_on_no_moirai_crate crdt_default_features_keep_serde)
cargo_nodes() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
fail=0
report() { if [ "$2" = 0 ]; then echo "PASS $1"; else echo "FAIL $1${3:+: $3}"; fail=1; fi; }
disk() { local free; free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9); [ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }; }
cd "$ROOT" || exit 2
git cat-file -e "$THEIRS^{commit}" || { echo "SETUP: $THEIRS is not in this repository"; exit 2; }
oracle=$(git log -n 1 --format=%H -E --grep='^NW\.31q oracle' -- tests/nw31q/gate.sh)
[ -n "$oracle" ] || { echo "SETUP: no NW.31q oracle commit of tests/nw31q/gate.sh"; exit 2; }
mkdir -p "$SCRATCH" "$CARGO_TARGET_DIR" || exit 2

# 1. HEAD is one merge commit, parents the oracle commit and a0165bd, its tree
# git's conflict-free merge of the two (no hand edit), and the worktree clean.
parents=$(git rev-list --parents -n 1 HEAD | cut -d' ' -f2-)
merged=$(git merge-tree --write-tree "$oracle" "$THEIRS" 2>&1); mt=$?
dirty=$(git status --porcelain --untracked-files=no)
report merge_shape "$([ "$parents" = "$oracle $(git rev-parse "$THEIRS")" ] && [ $mt = 0 ] && [ "$merged" = "$(git rev-parse 'HEAD^{tree}')" ] && [ -z "$dirty" ]; echo $?)" \
  "parents: $parents; merge-tree exit $mt; tree $(git rev-parse 'HEAD^{tree}') vs $(echo $merged | head -c 120); dirty: $(echo $dirty | head -c 200)"
# The checks below are claims about M; on any other HEAD they would test the wrong commit.
[ $fail = 0 ] || { echo "SKIP the other checks: HEAD is not M"; echo "NW31Q_GATE fail=1"; exit 1; }

# 2. The transport crate's tests in one run: NW.31n's 5 by name, every test of
# a0165bd:tests/nw31n/baseline-transport-tests.txt (the 52 ok at 7661da2) still ok.
disk
out=$(cargo_nodes test -j 2 --locked --no-fail-fast -p moirai-netstack-transport -- --test-threads=1 2>&1); code=$?
echo "$out" > "$SCRATCH/transport-tests.log"
oks=$(echo "$out" | awk '/^ *Running / {f=$2} /^ *Doc-tests / {f="doc:"$2} /^test .* \.\.\. ok$/ {print f, $2}' | sort -u)
missing=""; for t in "${NEW_TESTS[@]}"; do grep -qxF "tests/nw31n_dedup.rs $t" <<<"$oks" || missing+=" $t"; done
report dedup_oracle_tests "$([ -z "$missing" ]; echo $?)" "not ok:$missing $(echo "$out" | grep -E '^error|panicked|NW31N' | head -n 4)"
lost=$(comm -23 <(git show "$THEIRS:tests/nw31n/baseline-transport-tests.txt" | sort -u) <(echo "$oks"))
report transport_tests_green_by_name "$([ $code = 0 ] && [ -z "$lost" ]; echo $?)" "exit $code; not ok: $(echo $lost | head -c 400)"

# 3. NW.31n's fmt check: every Rust file of moirai-netstack-transport that M changes is rustfmt-clean.
unclean=""
for f in $(git diff --name-only 'HEAD^1' HEAD -- moirai-netstack-transport | grep '\.rs$'); do
  rustfmt --check --edition 2024 "$f" >/dev/null 2>&1 || unclean+=" $f"
done
report fmt "$([ -z "$unclean" ]; echo $?)" "$unclean"

# 4. NW.31o's gate, the checks that apply on M (spec): each PASS by name, no FAIL.
disk
out=$(NW31O_CHECKS="${NW31O_KEEP[*]}" NW31O_SCRATCH="$SCRATCH/nw31o" NW31O_LOCKS="$LOCKS" bash tests/nw31o/gate.sh 2>&1); code=$?
echo "$out" > "$SCRATCH/nw31o-gate.log"
echo "$out" | grep -E '^(PASS|FAIL|SETUP)' | sed 's/^/  nw31o: /'
bad=""; for c in "${NW31O_KEEP[@]}"; do grep -qx "PASS $c" <<<"$out" || bad+=" $c"; done
report nw31o_gate_kept_checks "$([ $code = 3 ] && [ -z "$bad" ]; echo $?)" "exit $code (3 = all selected passed); not PASS:$bad"

echo "NW31Q_GATE fail=$fail"
exit $fail
