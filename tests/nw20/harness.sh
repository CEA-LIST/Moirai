#!/usr/bin/env bash
# NW.20, P6: the governed stack on the image built from this tree as
# moirai-json-crdt-detune:nw20, in an isolated harness of its own (vault spec/items/NW.20.md,
# section 6). NW.18's harness (tests/nw18/harness.sh) adapted: never tests/dt15/oracle.sh, which
# fixes the protected tag; its own tag, pin, env file (written from tests/nw20/detune-nw20.env.in,
# never from json-editor-detune's demo env files, which it neither reads nor hashes), operator
# directories and keys; every protected tag, pin, demo file and the editor lanes as it found them.
#
#   tests/nw20/harness.sh <out-dir>            NW20_RUNS=TZ (default): run T then run Z
#   NW20_RUNS=T tests/nw20/harness.sh <out>    run T alone
#   NW20_FORCE_Z=1                             the red proof at the TCP-default parent only: start
#                                              the twin although the preflight refused the stack
#
# A LOAD STEP: one Docker image build and up to seven containers at a time. Run it alone: no
# cargo, rustc or Docker build anywhere on the machine (checked before, and sampled every 2 s
# through the build).
#
# Phases (each check prints PASS or FAIL; exit 0 only when none fails; exit 2 when the
# precondition is not met, nothing created, nothing touched):
#   P  precondition: tools; every fixed demo name absent (containers dt-bootnode, dt-relay,
#      dt-router, dt-alice, dt-bob, dt-carol, dt-jo, dt-xavier, any dt-* or nw20-rw-*; networks
#      detune_stack, detune_island; projects detune-infra and moirai-replica-dt-*); the demo ports
#      free; the tag :nw20 absent; both build trees clean on akira/detune-component; the run's
#      paths absent. Then the snapshot of every protected artifact.
#   B  host builds: DT.15's scenario and writer, the twin, its writer and the router witness,
#      gov-mint and gov-submit; the three binaries run in containers need glibc 2.36 at most.
#   I  the image (stack_interpreter.sh build --rebuild, MOIRAI_IMAGE=...:nw20, the run's pin),
#      provenance against git and the pin; the image ships and hashes six binaries, moirai-router
#      among them (I6).
#   Z  the image's binaries: model_node with MOIRAI_TRANSPORT unset and BOOTNODE_URL set refuses
#      at start naming MOIRAI_TRANSPORT=tcp, before any session (Z2); moirai-router's own start
#      line (Z3, recorded).
#   S  the env file (S1); the NW.20 preflight, Zenoh mode, accepts the five replicas (S2) and
#      refuses a bare port, dt-carol on detune_stack, a TCP infrastructure and the historical pin,
#      each for its own reason (S3a to S3d); TCP mode accepts (S4); the unchanged demo pre-start
#      check on a TCP copy of the env file is recorded (S5).
#   RUN-T DT.15's scenario, pinned to TCP (NW.20 P-04, P-05): KEYS 5, R1 18, MAIN 68, END 2.
#   RUN-Z the twin, nw20_dt15_router_twin, on the default: KEYS 5, R1 20, MAIN 71, END 2.
#   T  after the runs: no demo or witness container and no demo network left, the editor lanes as
#      before, no image built or removed during the runs, the seed files private, no seed in any
#      output, the three repositories or the vault.
#   C  cleanup by the ownership record (also on failure), then every protected artifact compared
#      with the snapshot.
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
REPOS="$(cd "$ROOT/.." && pwd)"
ARACHNE="$REPOS/arachne-detune"
TSREPO="$REPOS/json-editor-detune"
VAULT=/volatile/home/vp242103/Documents/Projects/cea-crdt/cea-cdrt-knowledge
TS_REV=9f424290d87ae9406a4f8c20ae4eea716eeebb28
OUT="${1:?out dir}"
RUNS="${NW20_RUNS:-TZ}"
LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
TAG=moirai-json-crdt-detune:nw20
PROTECTED_TAGS=(moirai-json-crdt-model-plane:test moirai-json-crdt-model-plane:si10 moirai-json-crdt-model-plane:guide moirai-json-crdt-detune-demo:dt01a moirai-json-crdt-detune:test)
HISTORICAL_PIN="$HOME/.local/state/detune-demo/image.pin"
OPERATOR_DIR="$HOME/.local/share/detune-operator"
DT_CONTAINERS=(dt-bootnode dt-relay dt-router dt-alice dt-bob dt-carol dt-jo dt-xavier)
DT_NETWORKS=(detune_stack detune_island)
DEMO_PORTS=(7200 8181 8182 8183 8184 8185 18183)
EDITOR_FOUR=(alice bob bootnode relay)
EDITOR_PORTS=(8081 8082 7000)
GOOD_TRIPLETS=(dt-alice 127.0.0.1:8181 detune_stack dt-bob 127.0.0.1:8182 detune_stack dt-carol 127.0.0.1:8183 detune_island dt-jo 127.0.0.1:8184 detune_stack dt-xavier 127.0.0.1:8185 detune_stack)
declare -A T_CHECKS=([KEYS]=5 [R1]=18 [MAIN]=68 [END]=2)
declare -A Z_CHECKS=([KEYS]=5 [R1]=20 [MAIN]=71 [END]=2)
COMPOSE_DIR="$ROOT/docker/compose"
STACK="$COMPOSE_DIR/stack_interpreter.sh"
CHECK="$TSREPO/demo/prestart-check.sh"
PREFLIGHT="$HERE/preflight.sh"
DEMO_ENVS=("$TSREPO/demo/detune-governed.env" "$TSREPO/demo/detune.env")
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
export CARGO_BUILD_JOBS=2
FAILS=0; CHECKS=0
pass() { CHECKS=$((CHECKS + 1)); printf 'PASS %s\n' "$*"; }
fail() { CHECKS=$((CHECKS + 1)); FAILS=$((FAILS + 1)); printf 'FAIL %s\n' "$*"; }
note() { printf 'RECORD %s\n' "$*"; }
precondition() { printf 'PRECONDITION NOT MET: %s\n' "$*"; echo "NW.20 HARNESS: not judged (exit 2); nothing was created"; exit 2; }
now_ms() { local t=${EPOCHREALTIME/[.,]/}; echo $(( t / 1000 )); }
listeners_on() { ss -ltnH "( sport = :$1 )" | awk '{print $4}' | sort -u; }
tag_map() { docker images --format '{{.Repository}}:{{.Tag}} {{.ID}}' --no-trunc | grep -v '^<none>' | sort; }
image_ids() { docker images -q --no-trunc | sort -u; }
host_build_busy() {
    local pid comm cg
    while read -r pid comm; do
        cg="$(cat "/proc/$pid/cgroup" 2>/dev/null | tr '\n' ' ')"
        [ -n "$cg" ] || continue
        case "$cg" in *docker*|*buildkit*|*containerd*) continue ;; esac
        printf '%s %s\n' "$pid" "$comm"
    done < <(ps -eo pid=,comm= 2>/dev/null | awk '$2 ~ /^(cargo|rustc|cargo-.*)$/ {print $1, $2}')
}
# A file's metadata only: never its contents (the brief's rule for env files and the operator
# directory).
stat_only() { [ -e "$1" ] && stat -c '%a %u %s %Y' "$1" || echo absent; }

# ------------------------------------------------------------------ P
for tool in docker jq curl ss git sha256sum tar find objdump flock; do
    command -v "$tool" >/dev/null 2>&1 || precondition "$tool is not on PATH"
done
docker info >/dev/null 2>&1 || precondition "the Docker daemon is not reachable"
[ -e "$OUT" ] && precondition "the run directory $OUT already exists"
case "$RUNS" in T|Z|TZ) ;; *) precondition "NW20_RUNS must be T, Z or TZ" ;; esac
for c in "${DT_CONTAINERS[@]}"; do docker container inspect "$c" >/dev/null 2>&1 && precondition "a container named $c exists"; done
others="$(docker ps -a --format '{{.Names}}' | grep -E '^(dt-|nw20-rw-)' | tr '\n' ' ')"
[ -z "$others" ] || precondition "containers named dt-* or nw20-rw-* exist: $others"
for n in "${DT_NETWORKS[@]}"; do docker network inspect "$n" >/dev/null 2>&1 && precondition "the network $n exists"; done
projects="$(docker compose ls -a --format json 2>/dev/null | jq -r '.[].Name' | grep -E '^(detune-infra|moirai-replica-dt-.*)$' | tr '\n' ' ')"
[ -z "$projects" ] || precondition "Compose projects exist: $projects"
for p in "${DEMO_PORTS[@]}"; do [ -z "$(listeners_on "$p")" ] || precondition "port $p is listening"; done
docker image inspect "$TAG" >/dev/null 2>&1 && precondition "the tag $TAG exists"
busy="$(host_build_busy)"; [ -z "$busy" ] || precondition "a host cargo or rustc process runs: $(printf '%s' "$busy" | head -3 | tr '\n' ';')"
pgrep -af 'docker( buildx)? build|buildkitd' >/dev/null && precondition "a docker build runs"
for t in "$ROOT:akira/detune-component" "$ARACHNE:akira/detune-component"; do
    repo="${t%%:*}" br="${t#*:}"
    [ "$(git -C "$repo" branch --show-current)" = "$br" ] && [ -z "$(git -C "$repo" status --porcelain)" ] \
        || precondition "$repo is not clean on $br"
done
[ "$(git -C "$TSREPO" rev-parse "$TS_REV:demo/prestart-check.sh" 2>/dev/null)" = "$(git -C "$TSREPO" hash-object "$CHECK" 2>/dev/null)" ] \
    || precondition "json-editor-detune's demo/prestart-check.sh is not as at $TS_REV"

mkdir -p "$OUT"
RUN_ID="$(date +%Y%m%dT%H%M%S)-$$"
EVIDENCE="$OUT/evidence"; WORK="$OUT/work"; PIN="$OUT/pin/image.pin"
OPDIR_T="$HOME/.cache/nw20-operator-T-$RUN_ID"; OPDIR_Z="$HOME/.cache/nw20-operator-Z-$RUN_ID"
ENV_FILE="$OUT/config/detune-nw20.env"
mkdir -p "$EVIDENCE" "$WORK" "$EVIDENCE/T" "$EVIDENCE/Z"
for p in "$PIN" "$OPDIR_T" "$OPDIR_Z" "$ENV_FILE"; do [ -e "$p" ] && precondition "$p exists"; done
for p in "$PIN" "$OPDIR_T" "$OPDIR_Z" "$ENV_FILE"; do
    case "$(realpath -m "$p")" in
        "$HISTORICAL_PIN"|"$OPERATOR_DIR"*|"$TSREPO"/*|"$ROOT"/*|"$ARACHNE"/*|"$VAULT"/*) precondition "$p resolves into a protected place" ;;
    esac
done
for p in "$OPDIR_T" "$OPDIR_Z"; do
    case "$(realpath -m "$p")" in /volatile/home/vp242103/Documents/Projects/cea-crdt/*|/volatile/home/vp242103/.cache/cea-crdt-scratch/*|/tmp/*) precondition "$p is inside the project, the scratch root or /tmp, which DT.15's scenario refuses" ;; esac
done
OWNED="$OUT/owned.txt"
own() { printf '%s\n' "$*" >> "$OWNED"; }
own "dir $OUT"
own "operator-dir $OPDIR_T"
own "operator-dir $OPDIR_Z"
for c in "${DT_CONTAINERS[@]}"; do own "reserved-container $c"; done
for n in "${DT_NETWORKS[@]}"; do own "reserved-network $n"; done
own "reserved-project detune-infra"
own "reserved-container-prefix nw20-rw-"

snapshot() { # -> stdout
    local t f
    for t in "${PROTECTED_TAGS[@]}"; do printf 'tag %s %s\n' "$t" "$(docker image inspect -f '{{.Id}}' "$t" 2>/dev/null || echo absent)"; done
    printf 'tags-except-nw20 %s\n' "$(tag_map | grep -v "^$TAG " | sha256sum | cut -c1-64)"
    printf 'historical-pin %s\n' "$( [ -f "$HISTORICAL_PIN" ] && { sha256sum < "$HISTORICAL_PIN" | cut -c1-64; stat -c '%Y' "$HISTORICAL_PIN"; } | tr '\n' ' ' || echo absent)"
    printf 'demo demo/prestart-check.sh %s\n' "$(git -C "$TSREPO" hash-object "$CHECK")"
    for f in "${DEMO_ENVS[@]}"; do printf 'demo-env-stat %s %s\n' "${f#$TSREPO/}" "$(stat_only "$f")"; done
    printf 'operator-dir %s entries %s\n' "$( [ -d "$OPERATOR_DIR" ] && stat -c '%a %u %Y' "$OPERATOR_DIR" || echo absent)" \
        "$( [ -d "$OPERATOR_DIR" ] && ls -A "$OPERATOR_DIR" 2>/dev/null | wc -l || echo -)"
    for c in "${EDITOR_FOUR[@]}"; do printf 'editor %s %s\n' "$c" "$(docker inspect -f '{{.State.StartedAt}} {{.State.Status}}' "$c" 2>/dev/null || echo absent)"; done
    for p in "${EDITOR_PORTS[@]}"; do printf 'editor-port %s %s\n' "$p" "$(listeners_on "$p" | tr '\n' ' ' | sed 's/^$/free/')"; done
}
SNAP_BEFORE="$(snapshot)"
printf '%s\n' "$SNAP_BEFORE" > "$EVIDENCE/protected-before.txt"
note "protected artifacts before: $(printf '%s' "$SNAP_BEFORE" | tr '\n' ';' | head -c 900)"
EDITOR_ABSENT=1
for c in "${EDITOR_FOUR[@]}"; do docker container inspect "$c" >/dev/null 2>&1 && EDITOR_ABSENT=0; done
note "editor lanes $([ $EDITOR_ABSENT = 1 ] && echo 'absent: checked as staying absent, their ports free' || echo 'present: sampled through the runs')"

IMAGE_ID=""
GUARD() {
    for c in "${DT_CONTAINERS[@]}"; do docker container inspect "$c" >/dev/null 2>&1 && echo "container $c"; done
    docker ps -a --format '{{.Names}}' | grep -E '^nw20-rw-' | sed 's/^/container /'
    for n in "${DT_NETWORKS[@]}"; do docker network inspect "$n" >/dev/null 2>&1 && echo "network $n"; done
}
cleanup() {
    local c n
    for c in dt-xavier dt-jo dt-carol dt-bob dt-alice dt-relay dt-bootnode dt-router; do
        grep -qxF "reserved-container $c" "$OWNED" 2>/dev/null && docker rm -f "$c" >/dev/null 2>&1 && printf 'CLEANUP removed container %s\n' "$c"
    done
    for c in $(docker ps -a --format '{{.Names}}' | grep -E '^nw20-rw-'); do docker rm -f "$c" >/dev/null 2>&1 && printf 'CLEANUP removed container %s\n' "$c"; done
    if docker compose ls -a --format json 2>/dev/null | jq -r '.[].Name' | grep -qx detune-infra; then
        docker compose -p detune-infra down --remove-orphans >/dev/null 2>&1 && printf 'CLEANUP compose project detune-infra down\n'
    fi
    for n in detune_island detune_stack; do
        grep -qxF "reserved-network $n" "$OWNED" 2>/dev/null && docker network rm "$n" >/dev/null 2>&1 && printf 'CLEANUP removed network %s\n' "$n"
    done
    if [ -n "$IMAGE_ID" ] && [ "$(docker image inspect -f '{{.Id}}' "$TAG" 2>/dev/null)" = "$IMAGE_ID" ]; then
        docker rmi "$TAG" >/dev/null 2>&1 && printf 'CLEANUP removed %s (%s)\n' "$TAG" "$IMAGE_ID"
    fi
    for d in "$OPDIR_T" "$OPDIR_Z"; do
        grep -qxF "operator-dir $d" "$OWNED" 2>/dev/null && [ -d "$d" ] && rm -rf "$d" && printf 'CLEANUP removed this run'"'"'s operator directory %s\n' "$d"
    done
    [ -n "${SAMPLER_PID:-}" ] && kill "$SAMPLER_PID" 2>/dev/null
    return 0
}
trap 'cleanup' EXIT
trap 'exit 130' INT TERM

# ------------------------------------------------------------------ B
HEAD_M="$(git -C "$ROOT" rev-parse HEAD)"; HEAD_A="$(git -C "$ARACHNE" rev-parse HEAD)"
note "moirai-detune $HEAD_M, arachne-detune $HEAD_A, json-editor-detune's prestart-check.sh at $TS_REV; runs $RUNS"
blog="$OUT/build_scenario.log"
(cd "$ROOT" && flock "$LOCK" nice -n 10 cargo test -j 2 --locked -p moirai-interp --features network \
    --test dt15_governed_stack --test dt15_xavier_writer --test nw20_dt15_router_twin --test nw20_xavier_writer_zenoh \
    --test nw20_router_witness --no-run --message-format=json) > "$blog" 2> "$blog.stderr"
exe_of() { jq -r --arg t "$1" 'select(.reason == "compiler-artifact" and .target.name == $t and .executable != null) | .executable' "$blog" 2>/dev/null | tail -1; }
TESTBIN_T="$(exe_of dt15_governed_stack)"; WRITER_T="$(exe_of dt15_xavier_writer)"
TESTBIN_Z="$(exe_of nw20_dt15_router_twin)"; WRITER_Z="$(exe_of nw20_xavier_writer_zenoh)"; WITNESS="$(exe_of nw20_router_witness)"
glibc_ok=1; glibc_detail=""
for b in "$WRITER_T" "$WRITER_Z" "$WITNESS"; do
    newest="$(objdump -T "$b" 2>/dev/null | grep -o 'GLIBC_[0-9.]*' | sort -uV | tail -1)"
    glibc_detail="$glibc_detail $(basename "${b:-none}")=${newest:-?}"
    { [ -x "$b" ] && printf '%s\n%s\n' "$newest" GLIBC_2.36 | sort -V | tail -1 | grep -qx GLIBC_2.36; } || glibc_ok=0
done
if [ -x "$TESTBIN_T" ] && [ -x "$TESTBIN_Z" ] && [ "$glibc_ok" = 1 ]; then
    pass "B1 the scenario, the twin, the two writers and the router witness build; the container binaries need at most glibc 2.36:$glibc_detail"
else fail "B1 builds: '$TESTBIN_T' '$TESTBIN_Z'; glibc:$glibc_detail; $(grep -m3 '^error' "$blog.stderr" | tr '\n' ' ')"; fi
(cd "$ROOT" && flock "$LOCK" nice -n 10 cargo build -j 2 --locked --bin gov-mint --bin gov-submit) > "$OUT/build_tools.log" 2>&1
if [ -x "$TARGET/debug/gov-mint" ] && [ -x "$TARGET/debug/gov-submit" ]; then pass "B2 gov-mint and gov-submit build"
else fail "B2 gov-mint and gov-submit"; fi

# ------------------------------------------------------------------ I
clean_tree() { [ "$(git -C "$1" branch --show-current)" = akira/detune-component ] && [ -z "$(git -C "$1" status --porcelain)" ]; }
pre_clean=0; clean_tree "$ROOT" && clean_tree "$ARACHNE" && pre_clean=1
TAGS_BEFORE="$(tag_map)"
own "tag $TAG"
own "pin $PIN"
mkdir -p "$(dirname "$PIN")"
glog="$EVIDENCE/build-guard.txt"
printf '# before %s\n%s\n' "$(date --iso-8601=ns)" "$(host_build_busy)" > "$glog"
BUILD_START="$(now_ms)"
( env -i PATH="$PATH" HOME="$HOME" MOIRAI_IMAGE="$TAG" DETUNE_IMAGE_PIN_FILE="$PIN" "$STACK" build --rebuild ) > "$OUT/image_build.log" 2>&1 &
bpid=$!
samples=0 offending=""
while kill -0 "$bpid" 2>/dev/null; do
    sleep 2; samples=$((samples + 1))
    b="$(host_build_busy)"; printf '# sample %d %s\n%s\n' "$samples" "$(date --iso-8601=ns)" "$b" >> "$glog"
    [ -n "$b" ] && offending="$offending$b"$'\n'
done
wait "$bpid"; brc=$?
BUILD_S=$(( ($(now_ms) - BUILD_START) / 1000 ))
b="$(host_build_busy)"; [ -n "$b" ] && offending="$offending$b"
if [ -z "$offending" ]; then pass "I1 no host cargo or rustc process before, during ($samples samples, 2 s apart) or after the image build"
else fail "I1 a host cargo or rustc ran beside the build: $(printf '%s' "$offending" | head -3 | tr '\n' ';')"; fi
IMAGE_ID="$(docker image inspect -f '{{.Id}}' "$TAG" 2>/dev/null)"
note "image $TAG id ${IMAGE_ID:-none}, built in $BUILD_S s"
if [ "$brc" -eq 0 ] && [ -n "$IMAGE_ID" ]; then pass "I2 stack_interpreter.sh build --rebuild exits 0 and tags $TAG ($IMAGE_ID, $BUILD_S s)"
else fail "I2 the image build exits $brc: $(tail -5 "$OUT/image_build.log" | tr '\n' ' ' | head -c 400)"; fi
post_clean=0; clean_tree "$ROOT" && clean_tree "$ARACHNE" && post_clean=1
if [ "$pre_clean" = 1 ] && [ "$post_clean" = 1 ] && [ "$(git -C "$ROOT" rev-parse HEAD)" = "$HEAD_M" ] && [ "$(git -C "$ARACHNE" rev-parse HEAD)" = "$HEAD_A" ]; then
    pass "I3 moirai-detune ($HEAD_M) and arachne-detune ($HEAD_A) clean on their branches before and after the build"
else fail "I3 the build trees are not clean or moved around the build"; fi
LAB_M="$(docker image inspect -f '{{index .Config.Labels "org.cea-crdt.moirai.commit"}}' "$TAG" 2>/dev/null)"
LAB_A="$(docker image inspect -f '{{index .Config.Labels "org.cea-crdt.arachne.commit"}}' "$TAG" 2>/dev/null)"
if [ "$LAB_M" = "$HEAD_M" ] && [ "$LAB_A" = "$HEAD_A" ]; then pass "I4 $TAG names moirai-detune $LAB_M and arachne-detune $LAB_A, the two HEADs"
else fail "I4 labels '$LAB_M' '$LAB_A'; HEADs $HEAD_M $HEAD_A"; fi
ctx="$WORK/context"; mkdir -p "$ctx/moirai-detune" "$ctx/arachne-detune"
git -C "$ROOT" archive "$LAB_M" 2>/dev/null | tar -x -C "$ctx/moirai-detune"
git -C "$ARACHNE" archive "$LAB_A" generated/json_crdt examples 2>/dev/null | tar -x -C "$ctx/arachne-detune"
(cd "$ctx" && find moirai-detune arachne-detune -type f -not -path '*/target/*' -not -name target -not -path '*/.git/*' -not -name .git -not -path '*/.github/*' -print0 \
    | sort -z | xargs -0 sha256sum) > "$EVIDENCE/git-sources.sha256"
rm -rf "$ctx"
docker run --rm --network none --entrypoint cat "$TAG" /usr/local/share/moirai/provenance/sources.sha256 > "$EVIDENCE/image-sources.sha256" 2>/dev/null
if [ -s "$EVIDENCE/image-sources.sha256" ] && cmp -s "$EVIDENCE/image-sources.sha256" "$EVIDENCE/git-sources.sha256"; then
    pass "I5 the image's source manifest equals git's at its two commits ($(wc -l < "$EVIDENCE/git-sources.sha256") files)"
else fail "I5 the image's source manifest differs from git's: $(diff "$EVIDENCE/git-sources.sha256" "$EVIDENCE/image-sources.sha256" 2>&1 | head -4 | tr '\n' ' ' | head -c 300)"; fi
SIX="/usr/local/bin/model_node /usr/local/bin/moirai-bootnode /usr/local/bin/moirai-dashboard /usr/local/bin/moirai-relay /usr/local/bin/moirai-router /usr/local/bin/network_node"
docker run --rm --network none --entrypoint sh "$TAG" -c \
    "cat /usr/local/share/moirai/provenance/binaries.sha256; echo '# measured'; sha256sum $SIX" > "$EVIDENCE/image-binaries.txt" 2>&1
rec="$(sed -n '1,/^# measured$/p' "$EVIDENCE/image-binaries.txt" | grep -v '^# measured$' | sort)"
mea="$(sed -n '/^# measured$/,$p' "$EVIDENCE/image-binaries.txt" | grep -v '^# measured$' | sort)"
if [ -n "$rec" ] && [ "$rec" = "$mea" ] && [ "$(printf '%s\n' "$rec" | grep -c .)" = 6 ]; then
    pass "I6 the image's six binaries, moirai-router among them, hash as its provenance records"
else fail "I6 the provenance record does not list exactly the six binaries as measured: $(printf '%s' "$rec" | awk '{print $2}' | tr '\n' ' ')"; fi
TAGS_AFTER="$(tag_map)"
tdiff="$(diff <(printf '%s\n' "$TAGS_BEFORE" | grep -v "^$TAG ") <(printf '%s\n' "$TAGS_AFTER" | grep -v "^$TAG ") | tr '\n' ' ')"
if [ -z "$tdiff" ]; then pass "I7 no tag but $TAG moved"; else fail "I7 other tags moved: $tdiff"; fi
pin_id="$(sed -n 's/^DETUNE_IMAGE_ID=//p' "$PIN" 2>/dev/null)"; pin_m="$(sed -n 's/^DETUNE_MOIRAI_COMMIT=//p' "$PIN" 2>/dev/null)"; pin_a="$(sed -n 's/^DETUNE_ARACHNE_COMMIT=//p' "$PIN" 2>/dev/null)"
if [ "$pin_id" = "$IMAGE_ID" ] && [ "$pin_m" = "$HEAD_M" ] && [ "$pin_a" = "$HEAD_A" ]; then pass "I8 this run's pin $PIN names $IMAGE_ID, $HEAD_M and $HEAD_A"
else fail "I8 the pin $PIN reads '$pin_id' '$pin_m' '$pin_a'"; fi
IMAGES_AFTER_BUILD="$(image_ids)"

# ------------------------------------------------------------------ Z
probe_image() { # name, out, env..., -- entrypoint -> exit code (124 if still running after 30 s)
    local cname="$1" out="$2"; shift 2
    local envs=() ep=""
    while [ $# -gt 0 ]; do if [ "$1" = -- ]; then ep="$2"; break; fi; envs+=(-e "$1"); shift; done
    own "container $cname"
    local zrc=124 st
    if docker run -d --name "$cname" --network none --entrypoint "$ep" "${envs[@]}" "$TAG" > /dev/null 2> "$out.err"; then
        for _ in $(seq 1 60); do
            st="$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$cname" 2>/dev/null)"
            case "$st" in exited*) zrc="${st#exited }"; break ;; esac
            sleep 0.5
        done
        docker logs "$cname" > "$out" 2>&1
    else zrc=125; cat "$out.err" > "$out"; fi
    docker rm -f "$cname" >/dev/null 2>&1
    echo "$zrc"
}
z2="$EVIDENCE/z2-model_node.txt"
zrc="$(probe_image "nw20-rw-z2-$$" "$z2" BOOTNODE_URL=http://127.0.0.1:1 REPLICA_ID=nw20-probe LISTEN_PORT=0 HTTP_PORT=0 -- /usr/local/bin/model_node)"
if [ "$zrc" -ne 0 ] && [ "$zrc" -ne 124 ] && grep -q 'MOIRAI_TRANSPORT=tcp' "$z2" && ! grep -q 'Zenoh transport in session' "$z2"; then
    pass "Z2 the image's model_node, MOIRAI_TRANSPORT unset and BOOTNODE_URL set, refuses at start naming MOIRAI_TRANSPORT=tcp (exit $zrc), no session"
else fail "Z2 the image's model_node with BOOTNODE_URL and the transport unset: exit $zrc ($( [ "$zrc" = 124 ] && echo 'still running after 30 s, then removed')), output: $(head -c 300 "$z2" | tr '\n' ' ')"; fi
z3="$EVIDENCE/z3-moirai-router.txt"
zrc="$(probe_image "nw20-rw-z3-$$" "$z3" LISTEN_PORT=7447 -- /usr/local/bin/moirai-router)"
note "Z3 the image's moirai-router with LISTEN_PORT=7447 in a --network none container: exit $zrc (124: still running after 30 s, as a router does), first lines: $(head -3 "$z3" | tr '\n' ' ' | head -c 300)"

# ------------------------------------------------------------------ S
mkdir -p "$(dirname "$ENV_FILE")"
own "file $ENV_FILE"
sed -e "s#@IMAGE@#$TAG#" -e "s#@PIN@#$PIN#" "$HERE/detune-nw20.env.in" > "$ENV_FILE"
if [ "$(sed -e "s#$TAG#@IMAGE@#" -e "s#$PIN#@PIN@#" "$ENV_FILE")" = "$(cat "$HERE/detune-nw20.env.in")" ] && ! grep -q '^MOIRAI_TRANSPORT' "$ENV_FILE"; then
    pass "S1 this run's env file is tests/nw20/detune-nw20.env.in with the tag and the pin filled in, no MOIRAI_TRANSPORT"
else fail "S1 the env file is not the template's"; fi
preflight() { env -i PATH="$PATH" HOME="$HOME" NW20_STACK="$STACK" timeout 180 bash "$PREFLIGHT" "$@" 2>&1; }
g0="$(GUARD)"
Z_OK=0; T_GATE=0
out="$(preflight "$ENV_FILE" zenoh "${GOOD_TRIPLETS[@]}")"; rc=$?
printf '%s\nexit %d\n' "$out" "$rc" > "$EVIDENCE/preflight-zenoh.txt"
if [ "$rc" -eq 0 ]; then pass "S2 the NW.20 preflight, Zenoh mode, accepts this run's env file and the five replicas"; Z_OK=1
else fail "S2 the NW.20 preflight, Zenoh mode, refuses (exit $rc): $(printf '%s' "$out" | grep REFUSED | head -3 | tr '\n' ' ' | head -c 500)"; fi
refusal() { # id, why, pattern, preflight args...
    local id=$1 why=$2 pat=$3; shift 3
    local o r
    o="$(preflight "$@")"; r=$?
    printf '%s\nexit %d\n' "$o" "$r" > "$EVIDENCE/preflight-$id.txt"
    if [ "$r" -eq 1 ] && grep -qE "REFUSED .*($pat)" <<< "$o" && ! grep -qE 'REFUSED .*(config .* failed|printed no compose JSON)' <<< "$o"; then
        pass "$id the preflight refuses $why, for that reason"
    else fail "$id the preflight does not refuse $why for its own reason (exit $r): $(grep REFUSED <<< "$o" | head -2 | tr '\n' ' ' | head -c 300)"; fi
}
bare=(dt-alice 127.0.0.1:8181 detune_stack dt-bob 127.0.0.1:8182 detune_stack dt-carol 127.0.0.1:8183 detune_island dt-jo 127.0.0.1:8184 detune_stack dt-xavier 8185 detune_stack)
refusal S3a "dt-xavier on a bare port" 'dt-xavier publishes exactly one port, on 127.0.0.1' "$ENV_FILE" zenoh "${bare[@]}"
stacked=(dt-alice 127.0.0.1:8181 detune_stack dt-bob 127.0.0.1:8182 detune_stack dt-carol 127.0.0.1:8183 detune_stack dt-jo 127.0.0.1:8184 detune_stack dt-xavier 127.0.0.1:8185 detune_stack)
refusal S3b "dt-carol on detune_stack" 'dt-carol is on detune_island' "$ENV_FILE" zenoh "${stacked[@]}"
TCP_ENV="$OUT/config/detune-nw20-tcp.env"; own "file $TCP_ENV"
{ cat "$ENV_FILE"; echo 'MOIRAI_TRANSPORT=tcp'; } > "$TCP_ENV"
refusal S3c "a TCP infrastructure under Zenoh mode" 'exactly one infra service|no bootnode and no relay run' "$TCP_ENV" zenoh "${GOOD_TRIPLETS[@]}"
HIST_ENV="$OUT/config/detune-nw20-historical-pin.env"; own "file $HIST_ENV"
sed -e "s#^DETUNE_IMAGE_PIN_FILE=.*#DETUNE_IMAGE_PIN_FILE=$HISTORICAL_PIN#" "$ENV_FILE" > "$HIST_ENV"
refusal S3d "$TAG under the historical pin" 'is the pinned' "$HIST_ENV" zenoh "${GOOD_TRIPLETS[@]}"
out="$(preflight "$ENV_FILE" tcp "${GOOD_TRIPLETS[@]}")"; rc=$?
printf '%s\nexit %d\n' "$out" "$rc" > "$EVIDENCE/preflight-tcp.txt"
if [ "$rc" -eq 0 ]; then pass "S4 the NW.20 preflight, TCP mode, accepts this run's env file and the five replicas"; T_GATE=1
else fail "S4 the NW.20 preflight, TCP mode, refuses (exit $rc): $(printf '%s' "$out" | grep REFUSED | head -3 | tr '\n' ' ' | head -c 500)"; fi
out="$(env -i PATH="$PATH" HOME="$HOME" DETUNE_COMPOSE_DIR="$COMPOSE_DIR" timeout 180 bash "$CHECK" "$TCP_ENV" "${GOOD_TRIPLETS[@]}" 2>&1)"; rc=$?
printf '%s\nexit %d\n' "$out" "$rc" > "$EVIDENCE/prestart-unchanged-tcp.txt"
note "S5 the unchanged demo pre-start check on the TCP copy of the env file: exit $rc ($(tail -1 <<< "$out"))"
# A stack script without the registered dry run (I-Z4) is the TCP-default parent's: there, and
# only there, the unchanged demo pre-start check gates run T (the baseline T at Pp).
if [ "$T_GATE" = 0 ] && grep -q "unknown command: config" "$EVIDENCE/preflight-tcp.txt" && [ "$rc" -eq 0 ]; then
    T_GATE=1; note "S4 fallback: this stack script has no config command (the TCP-default parent); the unchanged pre-start check gates run T"
fi
# NW20_FORCE_Z=1 starts the twin without an accepting preflight: the red proof at the TCP-default
# parent only (its stack script is today's), never at an assessment.
if [ "$Z_OK" = 0 ] && [ "${NW20_FORCE_Z:-0}" = 1 ]; then
    Z_OK=1; note "RUN-Z forced by NW20_FORCE_Z=1 (red proof only): the preflight did not accept the Zenoh stack"
fi
if [ "$(GUARD)" = "$g0" ]; then pass "S6 the preflight started nothing"; else fail "S6 the machine changed during the preflight: $(GUARD | tr '\n' ' ')"; fi

# ------------------------------------------------------------------ RUN-T and RUN-Z
editor_sample() {
    local c
    for c in "${EDITOR_FOUR[@]}"; do printf '%s %s\n' "$c" "$(docker inspect -f '{{.State.StartedAt}} {{.State.Status}}' "$c" 2>/dev/null || echo absent)"; done
    for p in "${EDITOR_PORTS[@]}"; do printf 'port %s %s\n' "$p" "$(listeners_on "$p" | tr '\n' ' ' | sed 's/^$/free/')"; done
    if [ "$EDITOR_ABSENT" = 0 ]; then
        printf 'alice %s\n' "$(curl -fsS --max-time 5 http://127.0.0.1:8081/api/metrics 2>&1 | jq -c '{replica_id, peer_count}' 2>&1)"
        printf 'bob %s\n' "$(curl -fsS --max-time 5 http://127.0.0.1:8082/api/metrics 2>&1 | jq -c '{replica_id, peer_count}' 2>&1)"
    fi
}
EDITOR_BEFORE="$(editor_sample)"
# The demo containers' transport, sampled with the editor lanes: name, the run, the role label,
# and the transport variables of its configuration (docker inspect, never a seed).
dt_sample() {
    local c
    for c in $(docker ps --format '{{.Names}}' | grep -E '^dt-'); do
        printf 'dt %s run=%s %s\n' "$c" "$(cat "$OUT/current-run" 2>/dev/null)" \
            "$(docker inspect -f '{{index .Config.Labels "dt15.role"}} {{range .Config.Env}}{{println .}}{{end}}' "$c" 2>/dev/null \
              | grep -E '^(MOIRAI_TRANSPORT|ZENOH_ROUTER|ZENOH_MODE|BOOTNODE_URL|SESSION_ID)=|^[a-z-]* ' | tr '\n' ' ')"
    done
}
sampler() { while :; do printf '# %s\n%s\n%s\n' "$(now_ms)" "$(editor_sample)" "$(dt_sample)"; sleep 3; done; }
SAMPLES="$EVIDENCE/editor-during.txt"
sampler > "$SAMPLES" 2>&1 &
SAMPLER_PID=$!
RUN_START="$(now_ms)"
scenario() { # label, test binary, test name, writer, opdir, registered-checks-array-name
    local label=$1 bin=$2 name=$3 writer=$4 opdir=$5 arr=$6 out="$OUT/scenario-$1.out" rc start
    local -n want=$arr
    printf '%s\n' "$label" > "$OUT/current-run"
    mkdir -m 700 -p "$opdir"; mkdir -m 700 "$opdir/keys"
    start="$(now_ms)"
    if [ -x "${bin:-}" ] && [ -n "$IMAGE_ID" ]; then
        (cd "$ROOT" && env DT15_STACK="$STACK" DT15_ENV_FILE="$ENV_FILE" DT15_OPDIR="$opdir" DT15_KEYDIR="$opdir/keys" \
            DT15_EVIDENCE="$EVIDENCE/$label" DT15_GOV_MINT="$TARGET/debug/gov-mint" DT15_GOV_SUBMIT="$TARGET/debug/gov-submit" DT15_WRITER_BIN="$writer" \
            DT15_IMAGE_ID="$IMAGE_ID" DT15_IMAGE_REF="$TAG" DT15_CAROL_NETWORK=detune_island DT15_GOVERNED=1 NW20_WITNESS_BIN="$WITNESS" \
            DT15_SEED_ALICE=dt-alice DT15_SEED_BOB=dt-bob DT15_SEED_CAROL=dt-carol DT15_SEED_JO=dt-jo DT15_SEED_XAVIER=dt-xavier \
            "$bin" --ignored --exact "$name" --nocapture --test-threads=1) > "$out" 2>&1
        rc=$?
    else printf 'not run: no test binary or no image\n' > "$out"; rc=99; fi
    local secs=$(( ($(now_ms) - start) / 1000 ))
    grep -E '^(DT\.15 (CASE|CHECK|REPORT|SCENARIO)|NW\.20 TWIN)' "$out" | cut -c1-600 | sed "s/^/  [$label] /"
    if [ "$(grep -c 'DT.15 HARNESS ERROR' "$out")" -eq 0 ]; then pass "RUN-$label no harness error"; else fail "RUN-$label harness error: $(grep -m2 'DT.15 HARNESS ERROR' "$out" | tr '\n' ' ' | head -c 400)"; fi
    local case n total ok
    for case in KEYS R1 MAIN END; do
        n="${want[$case]}"; total="$(grep -cE "^DT\.15 CHECK $case " "$out")"; ok="$(grep -cE "^DT\.15 CHECK $case [^ ]+ PASS" "$out")"
        if [ "$total" = "$n" ] && [ "$ok" = "$n" ]; then pass "RUN-$label $case $ok of $n checks PASS"; else fail "RUN-$label $case $ok of $total printed checks PASS; $n registered"; fi
    done
    if [ "$rc" -eq 0 ] && grep -q '^DT.15 SCENARIO: PASS' "$out"; then pass "RUN-$label the scenario exits 0 ($secs s)"
    else fail "RUN-$label the scenario exits $rc ($(grep -E '^DT.15 SCENARIO' "$out" | head -1))"; fi
    note "RUN-$label key files: $(find "$opdir/keys" -maxdepth 1 -type f -printf '%m %f\n' 2>/dev/null | sort | tr '\n' ';')"
}
case "$RUNS" in *T*)
    own "dir $OPDIR_T"
    if [ "$T_GATE" = 1 ]; then scenario T "$TESTBIN_T" dt15_governed_stack "$WRITER_T" "$OPDIR_T" T_CHECKS
    else fail "RUN-T not started: no preflight accepted the TCP stack"; fi ;;
esac
case "$RUNS" in *Z*)
    own "dir $OPDIR_Z"
    if [ "$Z_OK" = 1 ]; then scenario Z "$TESTBIN_Z" nw20_dt15_router_twin "$WRITER_Z" "$OPDIR_Z" Z_CHECKS
    else fail "RUN-Z not started: the Zenoh-mode preflight did not accept the stack"; fi ;;
esac
RUN_S=$(( ($(now_ms) - RUN_START) / 1000 ))
printf 'none\n' > "$OUT/current-run"
kill "$SAMPLER_PID" 2>/dev/null; wait "$SAMPLER_PID" 2>/dev/null; SAMPLER_PID=
grep '^dt ' "$SAMPLES" | sort -u > "$EVIDENCE/dt-transport.txt"
envcheck() { # run label -> PASS/FAIL line of the per-site accounting of the stack (spec section 4, P-04 and P-05)
    local run=$1 lines bad="" n
    lines="$(grep -E "^dt [^ ]+ run=$run " "$EVIDENCE/dt-transport.txt")"
    n="$(printf '%s\n' "$lines" | awk 'NF {print $2}' | sort -u | tr '\n' ' ')"
    while read -r _ name _run rest; do
        [ -n "$name" ] || continue
        case "$run:$name" in
            T:dt-bootnode|T:dt-relay) ;;
            T:dt-router) bad="$bad $name(a router in run T)" ;;
            T:*) grep -q 'MOIRAI_TRANSPORT=tcp' <<< "$rest" || bad="$bad $name(no MOIRAI_TRANSPORT=tcp)" ;;
            Z:dt-router) ;;
            Z:dt-bootnode|Z:dt-relay) bad="$bad $name(TCP infrastructure in run Z)" ;;
            Z:dt-xavier) if grep -q 'xavier-writer' <<< "$rest"; then
                    { ! grep -q 'MOIRAI_TRANSPORT=' <<< "$rest" && grep -q 'ZENOH_ROUTER=tcp/router:7447' <<< "$rest"; } || bad="$bad $name(writer: $rest)"
                else
                    { grep -q 'MOIRAI_TRANSPORT=zenoh' <<< "$rest" && grep -q 'ZENOH_ROUTER=tcp/router:7447' <<< "$rest" && ! grep -q 'BOOTNODE_URL=.' <<< "$rest"; } || bad="$bad $name($rest)"
                fi ;;
            Z:dt-carol) { grep -q 'MOIRAI_TRANSPORT=zenoh' <<< "$rest" && grep -q 'ZENOH_MODE=client' <<< "$rest" && grep -q 'ZENOH_ROUTER=tcp/router:7447' <<< "$rest"; } || bad="$bad $name($rest)" ;;
            Z:*) { grep -q 'MOIRAI_TRANSPORT=zenoh' <<< "$rest" && grep -q 'ZENOH_ROUTER=tcp/router:7447' <<< "$rest" && ! grep -q 'BOOTNODE_URL=.' <<< "$rest" && ! grep -q 'ZENOH_MODE=client' <<< "$rest"; } || bad="$bad $name($rest)" ;;
        esac
    done <<< "$lines"
    for want in dt-alice dt-bob dt-carol dt-jo dt-xavier; do grep -qw "$want" <<< "$n" || bad="$bad $want(never seen)"; done
    if [ -z "$bad" ]; then pass "ENV-$run every demo container seen in run $run is on the run's transport ($n)"
    else fail "ENV-$run containers not on the run's transport:$bad"; fi
}
case "$RUNS" in *T*) [ "$T_GATE" = 1 ] && envcheck T ;; esac
case "$RUNS" in *Z*) [ "$Z_OK" = 1 ] && envcheck Z ;; esac

# ------------------------------------------------------------------ T
left="$(GUARD | tr '\n' ' ')"
if [ -z "$left" ]; then pass "T1 no demo or witness container and no demo network after the runs"; else fail "T1 left after the runs: $left"; fi
moved="$(grep -vE '^# [0-9]' "$SAMPLES" | sort -u | grep -vxF -f <(printf '%s\n' "$EDITOR_BEFORE") | grep -E '^(alice|bob|bootnode|relay|port) ' | head -3 | tr '\n' ';')"
nsamples="$(grep -c '^# [0-9]' "$SAMPLES")"
if [ -z "$moved" ] && [ "$(editor_sample)" = "$EDITOR_BEFORE" ] && [ "$nsamples" -ge $(( 1 + RUN_S / 10 )) ]; then
    pass "T2 the editor lanes as before through the runs ($nsamples samples over $RUN_S s)"
else fail "T2 the editor lanes changed: [$moved], $nsamples samples"; fi
if [ "$(image_ids)" = "$IMAGES_AFTER_BUILD" ]; then pass "T5 no image was built or removed during the runs"; else fail "T5 image ids changed during the runs"; fi
seeds=(); badperm=""
for d in "$OPDIR_T" "$OPDIR_Z"; do
    [ -d "$d/keys" ] || continue
    for f in "$d"/keys/*.seed; do [ -f "$f" ] && seeds+=("$f"); done
    badperm="$badperm$(find "$d/keys" -maxdepth 1 -name '*.seed' -type f -printf '%m %f\n' | grep -vE '^(600|400) ' | tr '\n' ' ')"
    [ "$(stat -c '%a' "$d")" = 700 ] && [ "$(stat -c '%a' "$d/keys")" = 700 ] || badperm="$badperm dir:$d"
done
nruns=0; case "$RUNS" in *T*) [ "$T_GATE" = 1 ] && nruns=$((nruns + 1)) ;; esac; case "$RUNS" in *Z*) [ "$Z_OK" = 1 ] && nruns=$((nruns + 1)) ;; esac
if [ "${#seeds[@]}" -eq $((6 * nruns)) ] && [ -z "$badperm" ]; then pass "T6a ${#seeds[@]} seed files for $nruns run(s), private, in 700 directories"
else fail "T6a seeds ${#seeds[@]} for $nruns run(s), permissions [$badperm]"; fi
hits=""
if [ "${#seeds[@]}" -gt 0 ]; then
    hits="$(grep -rIliF -f <(cat "${seeds[@]}") "$OUT" "$ROOT" "$ARACHNE" "$TSREPO" "$VAULT" \
        --exclude-dir=keys --exclude-dir=target --exclude-dir=node_modules --exclude-dir=.git --exclude-dir=dist 2>/dev/null | head -5 | tr '\n' ' ')"
fi
if [ -z "$hits" ]; then pass "T6b no seed appears in the run's output and evidence, the three repositories or the vault"
else fail "T6b seeds found: $hits"; fi

# ------------------------------------------------------------------ C
trap - EXIT
cleanup
[ ! -e "$OPDIR_T" ] && [ ! -e "$OPDIR_Z" ] && pass "C1 this run's operator directories are removed" || fail "C1 an operator directory of this run remains"
if ! docker image inspect "$TAG" >/dev/null 2>&1; then pass "C2 $TAG ($IMAGE_ID) is removed"; else fail "C2 $TAG remains"; fi
SNAP_AFTER="$(snapshot)"
printf '%s\n' "$SNAP_AFTER" > "$EVIDENCE/protected-after.txt"
if [ "$SNAP_AFTER" = "$SNAP_BEFORE" ]; then pass "C3 every protected tag, the governed pin, the demo files (env files by metadata only), the operator directory (metadata and entry count) and the editor lanes as before"
else fail "C3 protected artifacts changed: $(diff <(printf '%s\n' "$SNAP_BEFORE") <(printf '%s\n' "$SNAP_AFTER") | tr '\n' ' ' | head -c 500)"; fi
left="$(GUARD | tr '\n' ' ')"; [ -z "$left" ] && pass "C4 nothing of the run is left: no demo or witness container, no demo network" || fail "C4 left: $left"
note "image id $IMAGE_ID (removed), build $BUILD_S s, runs $RUN_S s; ownership record $OWNED"
if [ "$FAILS" -eq 0 ]; then echo "NW.20 HARNESS: PASS ($CHECKS checks, runs $RUNS)"; exit 0; fi
echo "NW.20 HARNESS: FAIL ($FAILS of $CHECKS checks failed, runs $RUNS; logs in $OUT)"
exit 1
