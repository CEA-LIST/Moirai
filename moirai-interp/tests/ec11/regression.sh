#!/bin/bash
# EC.11's regression (spec: cea-cdrt-knowledge/spec/items/EC.11.md): every model-store test keeps its
# name and outcome. EC.R1a's three steps, in EC.11's own scratch folder and cargo target:
#   R1 EC.M2's in-process check, moirai-interp/tests/ecm2/check.sh (S1..S7, B1..B3, L1, L2);
#   R2 EC.03c2c's node-cluster check, moirai-interp/tests/ec03c2c/check.sh (release model_node);
#   R3 the network targets of moirai-interp/tests/ecr1a/regression.sh's R3 list (copied below),
#      run under cargo.lock and then nodes.lock, nw11_b skipped as there (the loopback shim).
# Writes <out>/names.txt: `<step> <target> :: <test> <outcome>` and `<step> exit <code>` lines, sorted.
# Given a baseline <out>, compares: exit 1 when a baseline line is missing or changed, or a new
# line names a target whose name does not start with ec11_. Exit 75 when /volatile is at 31 GB free.
# The steps run on a commit (HEAD of this checkout, or EC11_COMMIT), in a throwaway worktree at
# $S/tree/moirai-model-plane beside a model-editor link: md03a_semantics includes
# ../../../model-editor/..., which resolves only at the depth of repos/moirai-model-plane.
#
#   [EC11_REPO=<checkout>] [EC11_COMMIT=<commit>] moirai-interp/tests/ec11/regression.sh <out> [<baseline out>]
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0

HERE=$(cd "$(dirname "$0")" && pwd)
SOURCE=${EC11_REPO:-$(cd "$HERE/../../.." && pwd)}
COMMIT=$(git -C "$SOURCE" rev-parse "${EC11_COMMIT:-HEAD}") || exit 1
OUT=${1:?the output folder}
BASE=${2:-}
S=/volatile/home/vp242103/.cache/cea-crdt-scratch/EC.11
TARGET=$S/target
LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
NODES_LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/nodes.lock
R3="ec03b_host md03_common md03_replica_ids md03_semantics md03a_common md03a_semantics
si05_references_by_identity si05_round3_be10455 si07_h1_harness_read si07_i1_intake si07_p1_dead_source
si08_r2_nested_targets si08_target_side si13_migration_l3
nw03_joiner_writes_l3 nw07_named_model_ids_l3 nw11_http_origin_policy_l2"

disk() { # step
    [ "$(df --output=avail -BG /volatile | tail -1 | tr -dc 0-9)" -gt 31 ] && return 0
    echo "DISK: 31 GB or less free on /volatile, stopped before $1"; exit 75
}
names_of() { # step log, the parser of ecm2/check.sh
    awk -v s="$1" '/^ *Running .*\(.*\/deps\/[^)]*\)$/{b=$NF; sub(/^\(.*\/deps\//,"",b); sub(/\)$/,"",b); sub(/-[0-9a-f]+$/,"",b); t=b}
        /^test .* \.\.\. /{o=$NF; if ($0 ~ /\.\.\. ignored/) o="ignored"; print s" "t" :: "$2" "o}' "$2"
}

rm -rf "$OUT" && mkdir -p "$OUT/tmp" "$S/tree"
REPO=$S/tree/moirai-model-plane
git -C "$SOURCE" worktree remove --force "$REPO" 2>/dev/null
git -C "$SOURCE" worktree add --detach "$REPO" "$COMMIT" >"$OUT/worktree.log" 2>&1 || { cat "$OUT/worktree.log"; exit 1; }
trap 'git -C "$SOURCE" worktree remove --force "$REPO" >/dev/null 2>&1' EXIT
ln -sfn /volatile/home/vp242103/Documents/Projects/cea-crdt/repos/model-editor "$S/tree/model-editor"
git -C "$REPO" rev-parse HEAD >"$OUT/head.txt"; git -C "$REPO" status --porcelain >"$OUT/status.txt"

disk R1
ECM2_SCRATCH=$S "$REPO/moirai-interp/tests/ecm2/check.sh" >"$OUT/R1.stdout" 2>&1
grep -E '^[SBL][0-9] exit [0-9]+$' "$OUT/R1.stdout" | sed 's/^/R1 /' >"$OUT/lines.txt"
sed 's/^/R1 /' "$S/ecm2-check/names.txt" >>"$OUT/lines.txt"
cp -r "$S/ecm2-check" "$OUT/R1"

disk R2
EC03_SCRATCH=$S "$REPO/moirai-interp/tests/ec03c2c/check.sh" >"$OUT/R2.stdout" 2>&1
echo "R2 exit $?" >>"$OUT/lines.txt"
sed 's/^/R2 /' "$S/ec03c2c-check/names.txt" >>"$OUT/lines.txt"
cp -r "$S/ec03c2c-check" "$OUT/R2"

disk R3
args=(--lib); for t in $R3; do args+=(--test "$t"); done
cc -shared -fPIC -O2 -o "$OUT/loopback_bind.so" "$REPO/moirai-interp/tests/ec03c2/loopback_bind.c" -ldl
(cd "$REPO" && CARGO_TARGET_DIR=$TARGET flock "$LOCK" nice -n 10 cargo build -j 2 --offline \
    -p moirai-relay -p moirai-bootnode && CARGO_TARGET_DIR=$TARGET flock "$LOCK" nice -n 10 \
    cargo test -j 2 --offline -p moirai-interp --features network "${args[@]}" --no-run) >"$OUT/R3.build.log" 2>&1
(cd "$REPO" && env -u MOIRAI_TRANSPORT -u ZENOH_SCOUTING -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG \
    -u BOOTNODE_URL -u PEERS -u RUST_LOG TMPDIR="$OUT/tmp" CARGO_TARGET_DIR=$TARGET \
    MOIRAI_E2E_INTERP_NODE_BIN="$TARGET/release/examples/model_node" \
    MOIRAI_E2E_RELAY_BIN="$TARGET/debug/moirai-relay" MOIRAI_E2E_BOOTNODE_BIN="$TARGET/debug/moirai-bootnode" \
    LD_PRELOAD="$OUT/loopback_bind.so" EC03C2_BIND_LOG="$OUT/binds.log" \
    flock "$LOCK" flock "$NODES_LOCK" nice -n 10 cargo test -j 2 --offline --no-fail-fast -p moirai-interp \
    --features network "${args[@]}" -- --test-threads=1 \
    --skip nw11_b_the_http_listener_binds_the_configured_address_and_only_it) >"$OUT/R3.log" 2>&1
echo "R3 exit $?" >>"$OUT/lines.txt"
names_of R3 "$OUT/R3.log" >>"$OUT/lines.txt"
sort "$OUT/lines.txt" >"$OUT/names.txt"
echo "names: $(wc -l <"$OUT/names.txt") lines in $OUT/names.txt"
awk '($2 !~ /^127\./ && $2 != "::1") || $3 == 7446 || $3 == 7447 || $3 == 7450' "$OUT/binds.log" 2>/dev/null \
    | grep -q . && echo "R3 note: a bind beyond loopback or on a scouting port (binds.log)"

[ -n "$BASE" ] || exit 0
missing=$(comm -23 "$BASE/names.txt" "$OUT/names.txt")
added=$(comm -13 "$BASE/names.txt" "$OUT/names.txt")
echo "against $BASE: $(printf '%s' "$missing" | grep -c .) baseline lines missing or changed, $(printf '%s' "$added" | grep -c .) new"
printf '%s\n' "$missing" | grep . | sed 's/^/  - /'
printf '%s\n' "$added" | grep . | sed 's/^/  + /'
bad_new=$(printf '%s\n' "$added" | grep . | grep -vE '^R[0-9] (S[0-9] )?ec11_[a-z0-9_]* :: ')
[ -z "$missing" ] && [ -z "$bad_new" ] && echo PASS && exit 0
echo FAIL
exit 1
