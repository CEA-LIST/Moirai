#!/bin/bash
# DT.164a7's oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a7.md), piece P7 of the DT.164a
# port (vault spec/items/DT.164a-port-design.md, section 3.4 "L3, nodes" and section 4 row P7):
# 388715b's model_node and A's give equal normalized observables on the section 3.4
# scenarios. The same test sources (A's, this tree) run with the node under test named by
# DT164_NODE_BIN behind tests/dt164/a7/node_wrap.sh; every other program (gov-mint behind
# its keygen fixtures, gov-submit, moirai-router, verify-version, audit_replay) is A's on
# both sides. Runs: ref1 (388715b) on every target, ref2 (388715b) on the 13 scenarios,
# cand (A) on every target, each process under EC.03c2's loopback_bind.so and a7/exit_code.so.
#   S1  388715b's model_node builds (git archive 388715b of repos/moirai-detune);
#   S2  ref1 and ref2 give the same normalized lines on every scenario (the instrument
#       compares nothing 388715b does not reproduce), ref1's names and outcomes equal
#       a7/names.txt, and every bind of every run is on loopback;
#   C   A builds (model_node, tools, test targets);
#   D   per scenario, cand's normalized lines equal ref1's (a7/observe.py);
#   N   cand's names and outcomes over every target equal a7/names.txt (the 13 scenarios'
#       and the 20 names DT.164a6 deferred to P7).
# Exit 0: S, C, D and N all hold. 1: C, D or N fails. 2: S fails (nothing is compared).
#
#   [DT164A7_SCRATCH=<dir>] [DT164A7_TARGET=<dir>] [DT164A7_CAND_NODE=<model_node>] \
#       tests/dt164/node_diff.sh [target...]
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
LK=/volatile/home/vp242103/.cache/cea-crdt-scratch
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)
A7=$HERE/a7
SCRATCH=${DT164A7_SCRATCH:-$LK/DT.164a7}
TGT=${DT164A7_TARGET:-$LK/DT.164a6/target}
REFREPO=${DT164_REF_REPO:-$(cd "$REPO/../../.." && pwd)/moirai-detune}
REFSRC=$SCRATCH/ref REFTGT=$SCRATCH/ref-target OUT=$SCRATCH/nd
SCEN="dt14_governed_nodes_l3 dt03_frontier_l3 dt16_capture_l3 dt35_history_capture_l2 dt36_audit_replay_l2 dt64_governance_export_l2 dt75_resume_two_way_l3 dt53_seed_l2 dt57_admin_seed_start_l2 nw18_tcp_gov_l3 nw18_zenoh_gov_l3 nw18_tcp_transfer_l3 nw18_zenoh_transfer_l3"
P7="dt13_model_node_discovery_l2 nw18_tcp_dt53_l2 nw18_zenoh_dt53_l2 nw20_default_dt53_l2 nw18_bridge_controls_l3 nw18_witness_watch nw20_default_node_l2 nw20_default_p5a_l3"
ONLY=" $* "
pick() { local t out=""; for t in "$@"; do [ "$ONLY" = "  " ] || [[ "$ONLY" == *" $t "* ]] && out="$out $t"; done; echo $out; }
SCEN=$(pick $SCEN); P7=$(pick $P7)

# cargo.lock, then nodes.lock, for the whole run: its builds and its node processes.
if [ -z "${DT164A7_LOCKED:-}" ]; then
    exec env DT164A7_LOCKED=1 flock -w 3000 "$LK/cargo.lock" flock -w 3600 "$LK/nodes.lock" bash "$0" "$@"
fi
free=$(df --output=avail -BG /volatile | tail -1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "DISK: ${free}G free on /volatile, under the 31G stop"; exit 2; }
rm -rf "$OUT" && mkdir -p "$OUT"
cc -shared -fPIC -O2 -o "$OUT/loopback_bind.so" "$REPO/moirai-interp/tests/ec03c2/loopback_bind.c" -ldl \
    && cc -shared -fPIC -O2 -o "$OUT/exit_code.so" "$A7/exit_code.c" -ldl || { echo "S1 FAIL: shims"; exit 2; }
nc() { nice -n 10 cargo "$@"; }

# S1: the reference.
if [ ! -f "$REFSRC/.dt164a7-388715b" ]; then
    rm -rf "$REFSRC" && mkdir -p "$REFSRC"
    git -C "$REFREPO" archive 388715b | tar -x -C "$REFSRC" && touch "$REFSRC/.dt164a7-388715b" || { echo "S1 FAIL: archive"; exit 2; }
fi
(cd "$REFSRC" && CARGO_TARGET_DIR=$REFTGT nc build -j 2 --offline --locked -p moirai-interp --features network \
    --example model_node) >"$OUT/ref-build.log" 2>&1 || { echo "S1 FAIL: 388715b's model_node"; tail -5 "$OUT/ref-build.log"; exit 2; }
echo "S1 PASS 388715b model_node built"

# C: the candidate, and A's test executables.
targets=(); for t in $SCEN $P7; do targets+=(--test "$t"); done
(cd "$REPO" && export CARGO_TARGET_DIR=$TGT \
    && nc build -j 2 --offline --locked -p moirai-interp --features network --example model_node --example audit_replay \
    && nc build -j 2 --offline --locked -p gov-mint -p gov-submit -p moirai-router -p moirai-network \
        --bin gov-mint --bin gov-submit --bin moirai-router --bin verify-version \
    && nc test -j 2 --offline --locked --no-run --message-format=json -p moirai-interp --features network "${targets[@]}" \
        >"$OUT/cand-tests.json") >"$OUT/cand-build.log" 2>&1
cb=$?
if [ "$cb" != 0 ]; then echo "C FAIL: A did not build (exit $cb)"; grep -m 8 -E '^error(\[|:)|^ *--> ' "$OUT/cand-build.log"; exit 1; fi
jq -r 'select(.reason=="compiler-artifact" and .profile.test==true and .executable!=null) | .target.name+" "+.executable' \
    "$OUT/cand-tests.json" | sort -u >"$OUT/executables"
echo "C PASS A built at $(git -C "$REPO" rev-parse --short HEAD)"

names_of() { # label log
    awk -v t="$1" '/^test .* \.\.\. /{o=$NF; if ($0 ~ /\.\.\. ignored/) o="ignored"; print t" :: "$2" "o}' "$2"; }

run() { # side node-binary target
    local side=$1 bin=$2 t=$3 dir=$OUT/$1/$3 exe
    exe=$(awk -v t="$t" '$1==t{print $2}' "$OUT/executables")
    rm -rf "$dir" && mkdir -p "$dir/obs" "$dir/scratch" "$dir/tmp" "$dir/bin"
    # Some tests start the node with env_clear(): the launchers carry their own settings.
    # A preload the test gives its node (nw16a's p5 witness) stays first.
    printf '#!/bin/bash\nexport DT164_NODE_BIN=%q DT164_OBS=%q EC03C2_BIND_LOG=%q PATH="${PATH:-/usr/local/bin:/usr/bin:/bin}"\nexport LD_PRELOAD="${LD_PRELOAD:+$LD_PRELOAD }"%q\nexec %q "$@"\n' \
        "$bin" "$dir/obs" "$dir/binds.log" "$OUT/loopback_bind.so $OUT/exit_code.so" "$A7/node_wrap.sh" >"$dir/bin/model_node"
    printf '#!/bin/bash\nexport DT164_GOV_MINT=%q\nexec %q "$@"\n' "$TGT/debug/gov-mint" "$A7/gov_mint_wrap.sh" >"$dir/bin/gov-mint"
    chmod +x "$dir/bin/model_node" "$dir/bin/gov-mint"
    (cd "$REPO/moirai-interp" && env CARGO_TARGET_DIR="$TGT" TMPDIR="$dir/tmp" DT164_HTTP_LOG="$dir/obs/http.log" \
        MOIRAI_E2E_INTERP_NODE_BIN="$dir/bin/model_node" MOIRAI_E2E_ROUTER_BIN="$TGT/debug/moirai-router" \
        DT14_GOV_MINT="$dir/bin/gov-mint" DT64_GOV_MINT="$dir/bin/gov-mint" \
        DT14_GOV_SUBMIT="$TGT/debug/gov-submit" DT16_VERIFY_BIN="$TGT/debug/verify-version" \
        DT64_AUDIT_REPLAY="$TGT/debug/examples/audit_replay" \
        DT16_TS_REPO="${DT16_TS_REPO:-$(cd "$REPO/../../.." && pwd)/json-editor-detune}" DT16_EVIDENCE="$dir/scratch/dt16-evidence" \
        DT13_SCRATCH="$dir/scratch" DT14_SCRATCH="$dir/scratch" DT16_SCRATCH="$dir/scratch" DT35_SCRATCH="$dir/scratch" \
        DT36_SCRATCH="$dir/scratch" DT57_SCRATCH="$dir/scratch" DT64_SCRATCH="$dir/scratch" \
        LD_PRELOAD="$OUT/loopback_bind.so $OUT/exit_code.so" EC03C2_BIND_LOG="$dir/binds.log" \
        "$exe" --test-threads=1) >"$dir/test.log" 2>&1
    echo "$side $t exit $?: $(grep -m1 '^test result' "$dir/test.log")"
    names_of "$t" "$dir/test.log" >"$dir/names.txt"
}
for t in $SCEN $P7; do run ref1 "$REFTGT/debug/examples/model_node" "$t"; done
for t in $SCEN; do run ref2 "$REFTGT/debug/examples/model_node" "$t"; done
# DT164A7_CAND_NODE: a control arm's model_node, run against A's own tests and tools.
for t in $SCEN $P7; do run cand "${DT164A7_CAND_NODE:-$TGT/debug/examples/model_node}" "$t"; done

# S2: the instrument on the reference.
inst=0
for t in $SCEN; do
    python3 -I "$A7/observe.py" tokens "$OUT/ref1/$t" >"$OUT/ref1/$t/tokens"
    python3 -I "$A7/observe.py" tokens "$OUT/ref2/$t" >"$OUT/ref2/$t/tokens"
    comm -12 "$OUT/ref1/$t/tokens" "$OUT/ref2/$t/tokens" >"$OUT/ref1/$t/fixed"
    for s in ref1 ref2 cand; do python3 -I "$A7/observe.py" lines "$OUT/$s/$t" "$OUT/ref1/$t/fixed" >"$OUT/$s/$t/lines"; done
    if ! cmp -s "$OUT/ref1/$t/lines" "$OUT/ref2/$t/lines"; then
        inst=1; echo "S2 FAIL $t: two 388715b runs differ in $(diff "$OUT/ref1/$t/lines" "$OUT/ref2/$t/lines" | grep -c '^[<>]') lines:"
        diff "$OUT/ref1/$t/lines" "$OUT/ref2/$t/lines" | grep '^[<>]' | cut -c1-300 | head -8
    fi
done
sort "$OUT"/ref1/*/names.txt >"$OUT/ref1-names.txt"
want=$A7/names.txt; [ $# = 0 ] || { grep -E "^($(echo $SCEN $P7 | tr ' ' '|')) " "$A7/names.txt" >"$OUT/want-names.txt"; want=$OUT/want-names.txt; }
diff "$want" "$OUT/ref1-names.txt" >"$OUT/ref1-names.diff" || { inst=1; echo "S2 FAIL 388715b's names and outcomes differ from a7/names.txt:"; grep '^[<>]' "$OUT/ref1-names.diff" | head -10; }
for f in "$OUT"/*/*/binds.log; do
    [ -s "$f" ] || continue
    awk '$2 !~ /^127\./ && $2 != "::1"' "$f" | grep -q . && { inst=1; echo "S2 FAIL a bind beyond loopback in $f"; }
done
[ "$inst" = 0 ] || { echo "node_diff: INSTRUMENT FAILED (exit 2)"; exit 2; }
echo "S2 PASS two 388715b runs equal on $(echo $SCEN | wc -w) scenarios; names as registered; loopback only"

status=0
for t in $SCEN; do
    if cmp -s "$OUT/ref1/$t/lines" "$OUT/cand/$t/lines"; then
        echo "D PASS $t: $(wc -l <"$OUT/ref1/$t/lines") lines equal"
    else
        status=1; diff "$OUT/ref1/$t/lines" "$OUT/cand/$t/lines" >"$OUT/cand/$t/lines.diff"
        echo "D FAIL $t: $(grep -c '^<' "$OUT/cand/$t/lines.diff") 388715b lines missing or changed, $(grep -c '^>' "$OUT/cand/$t/lines.diff") A lines not in 388715b's"
        grep '^[<>]' "$OUT/cand/$t/lines.diff" | cut -c1-300 | head -6
    fi
done
sort "$OUT"/cand/*/names.txt >"$OUT/cand-names.txt"
if diff "$want" "$OUT/cand-names.txt" >"$OUT/cand-names.diff"; then echo "N PASS $(wc -l <"$want") names and outcomes as 388715b"
else status=1; echo "N FAIL $(grep -c '^<' "$OUT/cand-names.diff") registered lines missing or changed, $(grep -c '^>' "$OUT/cand-names.diff") not registered:"; grep '^[<>]' "$OUT/cand-names.diff" | head -12; fi
[ "$status" = 0 ] && echo "node_diff: PASS" || echo "node_diff: FAIL"
exit $status
