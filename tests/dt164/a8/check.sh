#!/bin/bash
# DT.164a8's oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a8.md), piece P8 of the DT.164a
# port (vault spec/items/DT.164a-port-design.md, section 4 row P8, ruling 4 of section 6): the
# governed stack and 388715b's ("R") top-level harnesses run on A's layout. Every step once:
#   DRY-P     with no governance, `stack_interpreter.sh config up alice` and `config infra` on A
#             print exactly what they print at 356242b ("P", git archive), under Zenoh and TCP,
#             and docker/compose/infra.yml is byte-identical to P's (ruling 4: P's layout);
#   DRY-GOV   for each governed form (genesis and ops; genesis, ops and --seed-file; genesis and
#             --seed-file), under Zenoh and TCP, A's `config up` exits 0 and changes the
#             ungoverned configuration exactly as R's does (tests/dt164/a8/dry_delta.py on each
#             side, R from git archive 388715b); R's change must be non-empty (instrument);
#   DRY-NONE  every docker call of the dry runs goes through a logging shim that passes only
#             info, version, `image|network|container inspect` and `compose ... config`, and
#             (and `compose version`), and refuses the rest: no image is built and no container or network is made;
#   PROG      the four P8 programs (dt15_xavier_writer, nw20_xavier_writer_zenoh, nw20_iplus,
#             nw20_router_witness) build on A as harness-less test targets and, run as
#             `cargo test` runs them (none of their variables set), give the exit code and
#             output line count of R's run of the same sources (a8/names.txt);
#   DEF       dt15_governed_stack and nw20_dt15_router_twin (two names) stay registered in
#             tests/dt164/a6/deferred.txt and are defined nowhere in moirai-interp/tests or
#             moirai-network/tests; the four programs are no longer listed there;
#   NW18 NW20 tests/nw18/static.sh and tests/nw20/static.sh (R's, ported) exit 0.
# Exit 0 when all hold, 1 otherwise, 2 when the instrument fails (R's dry run).
#
# Mode dry runs DRY-P, DRY-GOV and DRY-NONE only (no cargo; the control arms' mode).
#
#   [DT164A8_SCRATCH=<dir>] [DT164A8_TARGET=<dir>] [DT164_REF_REPO=<R's repo>] tests/dt164/a8/check.sh [all|dry]
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
LK=/volatile/home/vp242103/.cache/cea-crdt-scratch
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
SCRATCH=${DT164A8_SCRATCH:-$LK/DT.164a8}
TGT=${DT164A8_TARGET:-$LK/DT.164a6/target}
REFREPO=${DT164_REF_REPO:-$(cd "$REPO/../../.." && pwd)/moirai-detune}
OUT=$SCRATCH/c8
MODE=${1:-all}
case "$MODE" in all|dry) ;; *) echo "usage: $0 [all|dry]"; exit 2 ;; esac
free=$(df --output=avail -BG /volatile | tail -1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "DISK: ${free}G free on /volatile, under the 31G stop"; exit 2; }
rm -rf "$OUT" && mkdir -p "$OUT/fx" "$OUT/shim" "$OUT/dry"
status=0
report() { echo "$1 $([ "$2" = 0 ] && echo PASS || echo FAIL)${3:+ $3}"; [ "$2" = 0 ] || status=1; }

# ---------------------------------------------------------------- the dry runs
git -C "$REPO" archive 356242b docker | tar -x -C "$OUT" --one-top-level=P \
    && git -C "$REFREPO" archive 388715b docker | tar -x -C "$OUT" --one-top-level=R \
    || { echo "DRY FAIL: archives"; exit 2; }
printf '{"invented":"a dry-run genesis"}\n' >"$OUT/fx/genesis.json"
printf '[]\n' >"$OUT/fx/ops.json"
printf '%063d1\n' 0 >"$OUT/fx/alice.seed"
REAL=$(command -v docker) || { echo "DRY FAIL: no docker"; exit 2; }
cat >"$OUT/shim/docker" <<EOF
#!/bin/bash
echo "\$*" >>"$OUT/docker-calls.log"
case "\$1 \$2" in info*|version*|"compose version"|"image inspect"|"network inspect"|"container inspect") exec "$REAL" "\$@" ;; esac
if [ "\$1" = compose ]; then
    for a in "\$@"; do case "\$a" in up|build|run|create|start|pull|push|down|rm|stop|kill|restart|exec) echo "REFUSED \$*" >>"$OUT/docker-calls.log"; exit 97 ;; esac; done
    for a in "\$@"; do [ "\$a" = config ] && exec "$REAL" "\$@"; done
fi
echo "REFUSED \$*" >>"$OUT/docker-calls.log"; exit 97
EOF
chmod +x "$OUT/shim/docker"
cfg() { # side transport form what -> $OUT/dry/<side>-<transport>-<form>.json, its exit code
    local side=$1 tr=$2 form=$3 what=$4 dir gv=() args=()
    case "$side" in A) dir=$REPO/docker/compose ;; *) dir=$OUT/$side/docker/compose ;; esac
    case "$form" in
        g) gv=(GOV_GENESIS_FILE="$OUT/fx/genesis.json" GOV_OPS_FILE="$OUT/fx/ops.json") ;;
        gs) gv=(GOV_GENESIS_FILE="$OUT/fx/genesis.json" GOV_OPS_FILE="$OUT/fx/ops.json"); args=(--seed-file "$OUT/fx/alice.seed") ;;
        g0s) gv=(GOV_GENESIS_FILE="$OUT/fx/genesis.json"); args=(--seed-file "$OUT/fx/alice.seed") ;;
    esac
    if [ "$what" = infra ]; then set -- config infra; else set -- config up alice --port 127.0.0.1:18381 "${args[@]}"; fi
    (cd "$dir" && env -i PATH="$OUT/shim:$PATH" HOME="$HOME" ${DOCKER_HOST:+DOCKER_HOST="$DOCKER_HOST"} \
        MOIRAI_IMAGE=dt164a8-dry:none MOIRAI_TRANSPORT="$tr" "${gv[@]}" ./stack_interpreter.sh "$@") \
        >"$OUT/dry/$side-$tr-$form-$what.json" 2>"$OUT/dry/$side-$tr-$form-$what.err"
}
inst=0; dp=0; dg=0
for tr in zenoh tcp; do
    for side in P A; do cfg $side $tr u up; cfg $side $tr u infra; done
    for what in up infra; do
        cmp -s "$OUT/dry/P-$tr-u-$what.json" "$OUT/dry/A-$tr-u-$what.json" && [ -s "$OUT/dry/P-$tr-u-$what.json" ] \
            || { dp=1; echo "  DRY-P $tr $what: A differs from 356242b: $(diff "$OUT/dry/P-$tr-u-$what.json" "$OUT/dry/A-$tr-u-$what.json" | grep '^[<>]' | head -4 | tr '\n' ' ') $(head -c 300 "$OUT/dry/A-$tr-u-$what.err")"; }
    done
    cfg R $tr u up || { inst=1; echo "  DRY-GOV R $tr u exit nonzero: $(head -c 300 "$OUT/dry/R-$tr-u-up.err")"; }
    for form in g gs g0s; do
        cfg R $tr $form up || inst=1
        r=$(python3 -I "$HERE/dry_delta.py" "$OUT/dry/R-$tr-u-up.json" "$OUT/dry/R-$tr-$form-up.json" 2>/dev/null)
        [ -n "$r" ] && [ "$r" != '{"added": {}, "changed": {}, "removed": {}}' ] || { inst=1; echo "  DRY-GOV R $tr $form: R's governed form changes nothing"; }
        cfg A $tr $form up; e=$?
        a=$(python3 -I "$HERE/dry_delta.py" "$OUT/dry/A-$tr-u-up.json" "$OUT/dry/A-$tr-$form-up.json" 2>/dev/null)
        if [ "$e" = 0 ] && [ "$a" = "$r" ]; then echo "  DRY-GOV $tr $form: A's change equals R's"
        else dg=1; echo "  DRY-GOV $tr $form: A exit $e; R's change $r; A's ${a:-none} $(head -c 200 "$OUT/dry/A-$tr-$form-up.err" | tr '\n' ' ')"; fi
    done
done
[ "$inst" = 0 ] || { echo "DRY INSTRUMENT FAILED: R's dry run (exit 2)"; exit 2; }
git -C "$REPO" diff --quiet 356242b HEAD -- docker/compose/infra.yml && git -C "$REPO" diff --quiet -- docker/compose/infra.yml || dp=1
report DRY-P $dp "ungoverned up and infra under zenoh and tcp as 356242b; infra.yml as 356242b"
report DRY-GOV $dg "three governed forms under zenoh and tcp change A's configuration as R's"
refused=$(grep -c '^REFUSED' "$OUT/docker-calls.log" 2>/dev/null); refused=${refused:-0}
report DRY-NONE $([ "$refused" = 0 ] && [ -s "$OUT/docker-calls.log" ] && echo 0 || echo 1) "$(wc -l <"$OUT/docker-calls.log") docker calls, $refused refused"

if [ "$MODE" = dry ]; then [ "$status" = 0 ] && echo "DT.164a8 check dry: PASS" || echo "DT.164a8 check dry: FAIL"; exit $status; fi

# ---------------------------------------------------------------- the programs
PROGS="dt15_xavier_writer nw20_xavier_writer_zenoh nw20_iplus nw20_router_witness"
targets=(); for t in $PROGS; do targets+=(--test "$t"); done
(cd "$REPO" && CARGO_TARGET_DIR=$TGT flock -w 3000 "$LK/cargo.lock" nice -n 10 cargo test -j 2 --offline --locked --no-run \
    --message-format=json -p moirai-interp --features network "${targets[@]}" >"$OUT/prog.json" 2>"$OUT/prog-build.log"); pb=$?
: >"$OUT/prog-names.txt"
if [ "$pb" = 0 ]; then
    for t in $PROGS; do
        exe=$(jq -r --arg t "$t" 'select(.reason=="compiler-artifact" and .target.name==$t and .executable!=null) | .executable' "$OUT/prog.json" | head -1)
        [ -n "$exe" ] || { echo "$t missing" >>"$OUT/prog-names.txt"; continue; }
        (cd "$REPO/moirai-interp" && env -u DT15_XAVIER_WRITER -u NW20_XAVIER_WRITER -u NW20_IPLUS_OUT -u NW20_RW_ROUTER \
            timeout 60 "$exe") >"$OUT/prog-$t.log" 2>&1
        echo "$t exit $? lines $(wc -l <"$OUT/prog-$t.log")" >>"$OUT/prog-names.txt"
    done
else
    echo "  PROG build exit $pb: $(grep -m 6 -E '^error(\[|:)|^ *--> ' "$OUT/prog-build.log" | tr '\n' ' ')"
fi
diff "$HERE/names.txt" "$OUT/prog-names.txt" >"$OUT/prog-names.diff"; pd=$?
[ "$pd" = 0 ] || grep '^[<>]' "$OUT/prog-names.diff" | sed 's/^/  /'
report PROG $([ "$pb" = 0 ] && [ "$pd" = 0 ] && echo 0 || echo 1) "the four P8 programs: names, exit codes and output lines as R (names.txt)"

# ---------------------------------------------------------------- the deferred container scenario
D=$REPO/tests/dt164/a6/deferred.txt
want=$'P8 dt15_governed_stack dt15_governed_stack\nP8 nw20_dt15_router_twin nw20_dt15_router_twin\nP8 nw20_dt15_router_twin nw20_twin_instruments_rehearsal'
got=$(grep -E '^P8 ' "$D")
defined=$(ls "$REPO"/moirai-interp/tests/dt15_governed_stack.rs "$REPO"/moirai-interp/tests/nw20_dt15_router_twin.rs 2>/dev/null; \
    grep -rlE 'fn (dt15_governed_stack|nw20_dt15_router_twin|nw20_twin_instruments_rehearsal)\b' "$REPO/moirai-interp/tests" "$REPO/moirai-network/tests" 2>/dev/null)
report DEF $([ "$got" = "$want" ] && [ -z "$defined" ] && echo 0 || echo 1) "P8 rows of a6/deferred.txt: $(echo "$got" | grep -c .) (the container scenario's three); defined on A: ${defined:-none}"

# ---------------------------------------------------------------- R's top-level harnesses, ported
for s in nw18 nw20; do
    (cd "$REPO" && env -u MOIRAI_TRANSPORT -u ZENOH_ROUTER -u ZENOH_MODE -u ZENOH_CONFIG -u MOIRAI_E2E_INTERP_NODE_BIN \
        CARGO_TARGET_DIR="$TGT" bash "tests/$s/static.sh" HEAD "$OUT/$s") >"$OUT/$s.log" 2>&1; e=$?
    grep -E '^FAIL' "$OUT/$s.log" | cut -c1-400 | sed 's/^/  /'
    report "$(echo $s | tr a-z A-Z)" "$e" "tests/$s/static.sh exit $e: $(tail -1 "$OUT/$s.log")"
done

[ "$status" = 0 ] && echo "DT.164a8 check: PASS" || echo "DT.164a8 check: FAIL"
exit $status
