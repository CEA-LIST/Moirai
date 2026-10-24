#!/usr/bin/env bash
# NW.20, spec-time rehearsal of the router twin's instruments (vault spec/items/NW.20.md,
# section 10): a router layout made by hand from binaries the tree already has, never by the
# stack script, then the twin's own `nw20_twin_instruments_rehearsal` against it.
#
#   tests/nw20/rehearse_router.sh <out-dir> <image>
#
# <image> is any image with /bin/sh, cat and a glibc of 2.34 or more (the binaries are the
# host's, bind-mounted read-only). Networks detune_stack and detune_island; containers
# dt-router (moirai-router, LISTEN_PORT=7447, alias router on both networks), dt-alice and dt-bob
# (model_node, MOIRAI_TRANSPORT=zenoh, ZENOH_ROUTER=tcp/router:7447, PEERS empty, on
# detune_stack), dt-carol (the same with ZENOH_MODE=client, alone on detune_island); nothing
# published. Refuses when any of those names exists; removes everything it made, also on failure.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
OUT="${1:?out dir}"; IMG="${2:?image}"
LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
T="${CARGO_TARGET_DIR:-$ROOT/target}"
for c in dt-router dt-alice dt-bob dt-carol; do docker container inspect "$c" >/dev/null 2>&1 && { echo "refused: $c exists"; exit 2; }; done
for n in detune_stack detune_island; do docker network inspect "$n" >/dev/null 2>&1 && { echo "refused: network $n exists"; exit 2; }; done
mkdir -p "$OUT/evidence"
cleanup() {
    for c in dt-carol dt-bob dt-alice dt-router; do docker rm -f "$c" >/dev/null 2>&1; done
    docker ps -a --format '{{.Names}}' | grep -E '^nw20-rw-' | xargs -r docker rm -f >/dev/null 2>&1
    for n in detune_island detune_stack; do docker network rm "$n" >/dev/null 2>&1; done
}
trap cleanup EXIT
blog="$OUT/build.json"
(cd "$ROOT" && flock "$LOCK" nice -n 10 cargo build -j 2 --locked -p moirai-interp --features network --example model_node \
  && flock "$LOCK" nice -n 10 cargo build -j 2 --locked -p moirai-router \
  && flock "$LOCK" nice -n 10 cargo test -j 2 --locked -p moirai-interp --features network --test nw20_dt15_router_twin \
     --test nw20_router_witness --no-run --message-format=json > "$blog") > "$OUT/build.log" 2>&1 || { echo "build failed"; exit 1; }
exe_of() { jq -r --arg t "$1" 'select(.reason == "compiler-artifact" and .target.name == $t and .executable != null) | .executable' "$blog" | tail -1; }
TWIN="$(exe_of nw20_dt15_router_twin)"; WIT="$(exe_of nw20_router_witness)"
docker network create detune_stack >/dev/null && docker network create detune_island >/dev/null
docker run -d --name dt-router --network detune_stack --network-alias router -v "$T/debug/moirai-router:/opt/nw20/moirai-router:ro" \
    -e LISTEN_PORT=7447 --entrypoint /opt/nw20/moirai-router "$IMG" >/dev/null
docker network connect --alias router detune_island dt-router
node() { # name network extra-env...
    local name=$1 net=$2; shift 2
    local envs=(); for e in "$@"; do envs+=(-e "$e"); done
    docker run -d --name "$name" --hostname "$name" --network "$net" --network-alias "$name" \
        -v "$T/debug/examples/model_node:/opt/nw20/model_node:ro" -e REPLICA_ID="$name" -e LISTEN_PORT=9001 -e HTTP_PORT=8081 \
        -e LOG_ID=20202020202020202020202020202020 -e PEERS= -e MOIRAI_TRANSPORT=zenoh -e ZENOH_ROUTER=tcp/router:7447 -e SESSION_ID=detune \
        "${envs[@]}" --entrypoint /opt/nw20/model_node "$IMG" >/dev/null
}
node dt-alice detune_stack; node dt-bob detune_stack; node dt-carol detune_island ZENOH_MODE=client
sleep 3
env DT15_STACK=/dev/null DT15_ENV_FILE=/dev/null DT15_OPDIR=/nonexistent DT15_KEYDIR=/nonexistent DT15_EVIDENCE="$OUT/evidence" \
    DT15_GOV_MINT=/dev/null DT15_GOV_SUBMIT=/dev/null DT15_WRITER_BIN=/dev/null DT15_IMAGE_REF="$IMG" \
    NW20_WITNESS_BIN="$WIT" NW20_REHEARSE=1 "$TWIN" --ignored --exact nw20_twin_instruments_rehearsal --nocapture --test-threads=1 \
    > "$OUT/rehearsal.out" 2>&1
rc=$?
for c in dt-router dt-alice dt-bob dt-carol; do docker logs "$c" > "$OUT/evidence/log-$c.txt" 2>&1; done
grep -E '^NW20 REHEARSE' "$OUT/rehearsal.out"
echo "NW.20 REHEARSE ROUTER: exit $rc"
exit $rc
