#!/bin/bash
# EC.R2a's regression (spec: cea-cdrt-knowledge/spec/items/EC.R2a.md): every test that reads one of the
# ten descriptor fixtures EC.R2a regenerates keeps, by name, the outcome it had at 356242b. Each step once:
#   G1 EC.M2's S3 (moirai-interp/tests/ecm2/check.sh): every test of moirai-semantics and moirai-interp
#      under default features, the readers ecm1l_a_enum_key_by_name, ecr1a_describe_fixtures, ec03b_host
#      and si07_i1_intake among them;
#   G2 G3 the three moirai-interp readers that build without network, under --features fuzz, then sink;
#   G4 those three and the thirteen network readers, --features network, debug tests against a release
#      model_node, loopback shim (ec03c2/loopback_bind.c), nodes.lock inside cargo.lock, one test at a time.
# ARACHNE_BIN is unset in every step: describe_writes_every_fixture is the oracle and runs on its own.
# Writes <out>/names.txt: `<step> <target> :: <test> <outcome>` and `<step> exit <code>` lines, sorted.
# Given a baseline <out>: exit 1 when a line differs either way. Exit 3 when /volatile has under 31 GB free.
#
#   ECR2A_SCRATCH=<dir> moirai-interp/tests/ecr2a/regression.sh <out> [<baseline out>]
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0
unset ARACHNE_BIN

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
OUT=${1:?the output folder}
BASE=${2:-}
TARGET=${ECR2A_SCRATCH:?ECR2A_SCRATCH names the work folder}/target
LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
NODES_LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/nodes.lock
READERS="ec03b_host si07_i1_intake ecr1a_describe_fixtures"
NET_READERS="si12_fixtures si12_copy_migration si12_copy_migration_l3 si12_scale_l3
si13_concurrent_migrations si13_copy_in_progress si13_migration_l3 si13_scale_l3
si14_fixtures si14_rebase si14_rebase_l3 si16_rebased_joiner si16_rebased_joiner_l3"
NODE=$TARGET/release/examples/model_node

disk() {
    local free
    free=$(df --output=avail -BG /volatile | tail -1 | tr -dc 0-9)
    [ "$free" -ge 31 ] || { echo "disk: ${free}G free on /volatile, under 31G: stopped"; exit 3; }
}
C() { disk; (cd "$REPO" && CARGO_TARGET_DIR=$TARGET flock "$LOCK" nice -n 10 cargo "$@"); }
names_of() { # step log: check.sh's parser
    awk -v s="$1" '/^ *Running .*\(.*\/deps\/[^)]*\)$/{b=$NF; sub(/^\(.*\/deps\//,"",b); sub(/\)$/,"",b); sub(/-[0-9a-f]+$/,"",b); t=b}
        /^test .* \.\.\. /{o=$NF; if ($0 ~ /\.\.\. ignored/) o="ignored"; print s" "t" :: "$2" "o}' "$2"
}

rm -rf "$OUT" && mkdir -p "$OUT/tmp"
T="test -j 2 --offline --no-fail-fast"
r=(); for t in $READERS; do r+=(--test "$t"); done
n=("${r[@]}"); for t in $NET_READERS; do n+=(--test "$t"); done

C $T -p moirai-semantics -p moirai-interp >"$OUT/G1.log" 2>&1
echo "G1 exit $?" >>"$OUT/lines.txt"
C $T -p moirai-interp --features fuzz "${r[@]}" >"$OUT/G2.log" 2>&1
echo "G2 exit $?" >>"$OUT/lines.txt"
C $T -p moirai-interp --features sink "${r[@]}" >"$OUT/G3.log" 2>&1
echo "G3 exit $?" >>"$OUT/lines.txt"

cc -shared -fPIC -O2 -o "$OUT/loopback_bind.so" "$REPO/moirai-interp/tests/ec03c2/loopback_bind.c" -ldl
C build -j 2 --offline -p moirai-relay -p moirai-bootnode >"$OUT/G4.build.log" 2>&1 \
    && C build -j 2 --offline --release -p moirai-interp --features network --example model_node \
        >>"$OUT/G4.build.log" 2>&1 \
    && C $T -p moirai-interp --features network "${n[@]}" --no-run >>"$OUT/G4.build.log" 2>&1
echo "G4 build exit $?" >>"$OUT/lines.txt"
sha256sum "$NODE" >"$OUT/model_node.sha256"
disk
(cd "$REPO" && env -u MOIRAI_TRANSPORT -u ZENOH_SCOUTING -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG \
    -u BOOTNODE_URL -u PEERS -u RUST_LOG TMPDIR="$OUT/tmp" CARGO_TARGET_DIR=$TARGET \
    MOIRAI_E2E_INTERP_NODE_BIN="$NODE" \
    MOIRAI_E2E_RELAY_BIN="$TARGET/debug/moirai-relay" MOIRAI_E2E_BOOTNODE_BIN="$TARGET/debug/moirai-bootnode" \
    LD_PRELOAD="$OUT/loopback_bind.so" EC03C2_BIND_LOG="$OUT/binds.log" \
    flock "$LOCK" flock "$NODES_LOCK" nice -n 10 cargo $T -p moirai-interp --features network "${n[@]}" \
    -- --test-threads=1) >"$OUT/G4.log" 2>&1
echo "G4 exit $?" >>"$OUT/lines.txt"

for s in G1 G2 G3 G4; do names_of "$s" "$OUT/$s.log"; done >>"$OUT/lines.txt"
sort "$OUT/lines.txt" >"$OUT/names.txt"
echo "names: $(wc -l <"$OUT/names.txt") lines in $OUT/names.txt"
grep -l 'E2E-SKIP' "$OUT"/G4.log >/dev/null && echo "G4 note: a scenario wrote E2E-SKIP"
awk '($2 !~ /^127\./ && $2 != "::1") || $3 == 7446 || $3 == 7447 || $3 == 7450' "$OUT/binds.log" 2>/dev/null \
    | grep -q . && echo "G4 note: a bind beyond loopback or on a scouting port (binds.log)"

[ -n "$BASE" ] || exit 0
missing=$(comm -23 "$BASE/names.txt" "$OUT/names.txt")
added=$(comm -13 "$BASE/names.txt" "$OUT/names.txt")
echo "against $BASE: $(printf '%s' "$missing" | grep -c .) baseline lines missing or changed, $(printf '%s' "$added" | grep -c .) new"
printf '%s\n' "$missing" | grep . | sed 's/^/  - /'
printf '%s\n' "$added" | grep . | sed 's/^/  + /'
[ -z "$missing" ] && [ -z "$added" ] && echo PASS && exit 0
echo FAIL
exit 1
