#!/usr/bin/env bash
# NW.18, P5: DT.15's governed stack scenario on the image built from this tree as
# moirai-json-crdt-detune:nw18, in an isolated harness of its own (vault spec/items/NW.18.md,
# section P5; note 41 finding 2, note 42 finding 2). It never runs tests/dt15/oracle.sh, which
# fixes the protected tag and the operator directory; it carries its own tag, pin, configuration
# and keys through build, configuration, preflight and scenario, and leaves every protected tag,
# pin and demo file as it found them.
#
#   tests/nw18/harness.sh <out-dir>
#
# A LOAD STEP: a Docker image build and five containers. Run it alone: no cargo, rustc or Docker
# build anywhere on the machine (checked before, and sampled every 2 s through the build).
#
# Phases (each check prints PASS or FAIL; exit 0 only when none fails; exit 2 when the
# precondition is not met, nothing created, nothing touched):
#   P  precondition: tools; every fixed demo name absent (containers dt-bootnode, dt-relay,
#      dt-alice, dt-bob, dt-carol, dt-jo, dt-xavier, any container named dt-*; networks
#      detune_stack, detune_island; Compose projects detune-infra and moirai-replica-dt-*); the
#      demo ports free; the tag moirai-json-crdt-detune:nw18 absent; this run's scratch, pin and
#      key paths absent; both build trees clean on their branches; the demo files at dfaff95.
#      Then the snapshot of every protected artifact (tags and ids, the governed pin, the demo
#      files, the operator directory's mode and mtime, never its contents; the editor lanes).
#   B  host builds before the image: the scenario's two test targets, gov-mint, gov-submit.
#   I  the image: stack_interpreter.sh build --rebuild with MOIRAI_IMAGE=...:nw18 and
#      DETUNE_IMAGE_PIN_FILE in this run's scratch, through env -i, no host cargo sampled; then
#      DT.15's provenance checks against git and the pin this build wrote.
#   Z  the claim on the image: HEAD descends from 9d1485f (the merged tree), and the image's
#      model_node is the one with Zenoh: run with MOIRAI_TRANSPORT=zenoh and BOOTNODE_URL set,
#      in a --network none container, it refuses at start naming BOOTNODE_URL.
#   S  this run's env file (the governed demo's, with MOIRAI_IMAGE and DETUNE_IMAGE_PIN_FILE
#      replaced and nothing else), and the unchanged pre-start check: accepts the five replicas,
#      refuses a bare port and dt-carol on detune_stack, and refuses the historical pin.
#   RUN DT.15's scenario (KEYS, R1, MAIN, END) with DT15_OPDIR and DT15_KEYDIR in a test-owned
#      operator directory created for the run beside the scratch root (the scenario refuses one inside
#      the project, the scratch root or /tmp) and removed at the end; never the existing one.
#   T  after the run: no demo container or network left, the editor lanes as before, no image
#      built or removed during the run, key files private, no seed in any output, the vault or
#      the three repositories.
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
TS_REV=dfaff95bbe5863615632ed975dcf392ef5ff65bd
ZENOH=9d1485f6786486c0c9f8837e678b7e0a050a3efb
OUT="${1:?out dir}"
LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
TAG=moirai-json-crdt-detune:nw18
PROTECTED_TAGS=(moirai-json-crdt-model-plane:test moirai-json-crdt-model-plane:si10 moirai-json-crdt-model-plane:guide moirai-json-crdt-detune-demo:dt01a moirai-json-crdt-detune:test)
HISTORICAL_PIN="$HOME/.local/state/detune-demo/image.pin"
OPERATOR_DIR="$HOME/.local/share/detune-operator"
DT_CONTAINERS=(dt-bootnode dt-relay dt-alice dt-bob dt-carol dt-jo dt-xavier)
DT_NETWORKS=(detune_stack detune_island)
DEMO_PORTS=(7200 8181 8182 8183 8184 8185 18183)
EDITOR_FOUR=(alice bob bootnode relay)
EDITOR_PORTS=(8081 8082 7000)
GOOD_TRIPLETS=(dt-alice 127.0.0.1:8181 detune_stack dt-bob 127.0.0.1:8182 detune_stack dt-carol 127.0.0.1:8183 detune_island dt-jo 127.0.0.1:8184 detune_stack dt-xavier 127.0.0.1:8185 detune_stack)
declare -A CASE_CHECKS=([KEYS]=5 [R1]=18 [MAIN]=68 [END]=2)
COMPOSE_DIR="$ROOT/docker/compose"
STACK="$COMPOSE_DIR/stack_interpreter.sh"
CHECK="$TSREPO/demo/prestart-check.sh"
DEMO_ENV="$TSREPO/demo/detune-governed.env"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
export CARGO_BUILD_JOBS=2
FAILS=0; CHECKS=0
pass() { CHECKS=$((CHECKS + 1)); printf 'PASS %s\n' "$*"; }
fail() { CHECKS=$((CHECKS + 1)); FAILS=$((FAILS + 1)); printf 'FAIL %s\n' "$*"; }
note() { printf 'RECORD %s\n' "$*"; }
precondition() { printf 'PRECONDITION NOT MET: %s\n' "$*"; echo "NW.18 HARNESS: not judged (exit 2); nothing was created"; exit 2; }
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

# ------------------------------------------------------------------ P
for tool in docker jq curl ss git bwrap sha256sum tar find objdump flock; do
    command -v "$tool" >/dev/null 2>&1 || precondition "$tool is not on PATH"
done
docker info >/dev/null 2>&1 || precondition "the Docker daemon is not reachable"
[ -e "$OUT" ] && precondition "the run directory $OUT already exists"
for c in "${DT_CONTAINERS[@]}"; do docker container inspect "$c" >/dev/null 2>&1 && precondition "a container named $c exists"; done
others="$(docker ps -a --format '{{.Names}}' | grep -E '^dt-' | tr '\n' ' ')"
[ -z "$others" ] || precondition "containers named dt-* exist: $others"
for n in "${DT_NETWORKS[@]}"; do docker network inspect "$n" >/dev/null 2>&1 && precondition "the network $n exists"; done
projects="$(docker compose ls -a --format json 2>/dev/null | jq -r '.[].Name' | grep -E '^(detune-infra|moirai-replica-dt-.*)$' | tr '\n' ' ')"
[ -z "$projects" ] || precondition "Compose projects exist: $projects"
for p in "${DEMO_PORTS[@]}"; do [ -z "$(listeners_on "$p")" ] || precondition "port $p is listening"; done
docker image inspect "$TAG" >/dev/null 2>&1 && precondition "the tag $TAG exists"
busy="$(host_build_busy)"; [ -z "$busy" ] || precondition "a host cargo or rustc process runs: $(printf '%s' "$busy" | head -3 | tr '\n' ';')"
pgrep -x docker >/dev/null && pgrep -af 'docker( buildx)? build' >/dev/null && precondition "a docker build runs"
for t in "$ROOT:akira/detune-component" "$ARACHNE:akira/detune-component"; do
    repo="${t%%:*}" br="${t#*:}"
    [ "$(git -C "$repo" branch --show-current)" = "$br" ] && [ -z "$(git -C "$repo" status --porcelain)" ] \
        || precondition "$repo is not clean on $br"
done
for f in demo/prestart-check.sh demo/detune-governed.env demo/detune.env; do
    [ "$(git -C "$TSREPO" rev-parse "$TS_REV:$f")" = "$(git -C "$TSREPO" hash-object "$TSREPO/$f")" ] \
        || precondition "json-editor-detune's $f is not as at $TS_REV"
done

mkdir -p "$OUT"
# The operator directory: test-owned, created here, removed at the end. DT.15's scenario refuses
# one inside the project, the scratch root or /tmp (its K-DIR, F10 of DT.15's spec), so it sits
# beside them, never the existing operator directory.
RUN_ID="$(date +%Y%m%dT%H%M%S)-$$"
EVIDENCE="$OUT/evidence"; WORK="$OUT/work"; PIN="$OUT/pin/image.pin"; OPDIR="$HOME/.cache/nw18-operator-$RUN_ID"; KEYDIR="$OPDIR/keys"
ENV_FILE="$OUT/config/detune-governed-nw18.env"
mkdir -p "$EVIDENCE" "$WORK"
for p in "$PIN" "$OPDIR" "$ENV_FILE"; do [ -e "$p" ] && precondition "$p exists"; done
for p in "$PIN" "$OPDIR" "$KEYDIR" "$ENV_FILE"; do
    case "$(realpath -m "$p")" in
        "$HISTORICAL_PIN"|"$OPERATOR_DIR"*|"$DEMO_ENV"|"$TSREPO"/*|"$ROOT"/*|"$ARACHNE"/*|"$VAULT"/*) precondition "$p resolves into a protected place" ;;
    esac
    case "$p" in
        "$OPDIR"|"$KEYDIR") case "$(realpath -m "$p")" in /volatile/home/vp242103/Documents/Projects/cea-crdt/*|/volatile/home/vp242103/.cache/cea-crdt-scratch/*|/tmp/*) precondition "$p is inside the project, the scratch root or /tmp, which DT.15's scenario refuses" ;; esac ;;
    esac
done
OWNED="$OUT/owned.txt"
own() { printf '%s\n' "$*" >> "$OWNED"; }
own "dir $OUT"
own "operator-dir $OPDIR"
for c in "${DT_CONTAINERS[@]}"; do own "reserved-container $c"; done
for n in "${DT_NETWORKS[@]}"; do own "reserved-network $n"; done
own "reserved-project detune-infra"

snapshot() { # -> stdout
    local t
    for t in "${PROTECTED_TAGS[@]}"; do printf 'tag %s %s\n' "$t" "$(docker image inspect -f '{{.Id}}' "$t" 2>/dev/null || echo absent)"; done
    printf 'tags-except-nw18 %s\n' "$(tag_map | grep -v "^$TAG " | sha256sum | cut -c1-64)"
    printf 'historical-pin %s\n' "$( [ -f "$HISTORICAL_PIN" ] && { sha256sum < "$HISTORICAL_PIN" | cut -c1-64; stat -c '%Y' "$HISTORICAL_PIN"; } | tr '\n' ' ' || echo absent)"
    for f in demo/prestart-check.sh demo/detune-governed.env demo/detune.env; do printf 'demo %s %s\n' "$f" "$(git -C "$TSREPO" hash-object "$TSREPO/$f")"; done
    printf 'operator-dir %s\n' "$( [ -d "$OPERATOR_DIR" ] && stat -c '%a %u %Y' "$OPERATOR_DIR" || echo absent)"
    for c in "${EDITOR_FOUR[@]}"; do printf 'editor %s %s\n' "$c" "$(docker inspect -f '{{.State.StartedAt}} {{.State.Status}}' "$c" 2>/dev/null || echo absent)"; done
    for p in "${EDITOR_PORTS[@]}"; do printf 'editor-port %s %s\n' "$p" "$(listeners_on "$p" | tr '\n' ' ' | sed 's/^$/free/')"; done
}
SNAP_BEFORE="$(snapshot)"
printf '%s\n' "$SNAP_BEFORE" > "$EVIDENCE/protected-before.txt"
note "protected artifacts before: $(printf '%s' "$SNAP_BEFORE" | tr '\n' ';' | head -c 900)"
EDITOR_ABSENT=1
for c in "${EDITOR_FOUR[@]}"; do docker container inspect "$c" >/dev/null 2>&1 && EDITOR_ABSENT=0; done
note "editor lanes $([ $EDITOR_ABSENT = 1 ] && echo 'absent: their isolation is checked as staying absent and their ports staying free' || echo 'present: sampled through the run')"

IMAGE_ID=""
cleanup() {
    local c n
    for c in dt-xavier dt-jo dt-carol dt-bob dt-alice dt-relay dt-bootnode; do
        grep -qxF "reserved-container $c" "$OWNED" 2>/dev/null && docker rm -f "$c" >/dev/null 2>&1 && printf 'CLEANUP removed container %s\n' "$c"
    done
    if docker compose ls -a --format json 2>/dev/null | jq -r '.[].Name' | grep -qx detune-infra; then
        env -i PATH="$PATH" HOME="$HOME" MOIRAI_INFRA_PROJECT=detune-infra MOIRAI_STACK_NETWORK=detune_stack \
            MOIRAI_BOOTNODE_NAME=dt-bootnode MOIRAI_RELAY_NAME=dt-relay BOOTNODE_HTTP_PORT=127.0.0.1:7200 \
            MOIRAI_IMAGE="$TAG" "$STACK" infra down >/dev/null 2>&1 && printf 'CLEANUP infra down (detune-infra)\n'
    fi
    for n in detune_island detune_stack; do
        grep -qxF "reserved-network $n" "$OWNED" 2>/dev/null && docker network rm "$n" >/dev/null 2>&1 && printf 'CLEANUP removed network %s\n' "$n"
    done
    if [ -n "$IMAGE_ID" ] && [ "$(docker image inspect -f '{{.Id}}' "$TAG" 2>/dev/null)" = "$IMAGE_ID" ]; then
        docker rmi "$TAG" >/dev/null 2>&1 && printf 'CLEANUP removed %s (%s)\n' "$TAG" "$IMAGE_ID"
    fi
    [ -d "$KEYDIR" ] && rm -rf "$KEYDIR" && printf 'CLEANUP removed the key directory\n'
    grep -qxF "operator-dir $OPDIR" "$OWNED" 2>/dev/null && [ -d "$OPDIR" ] && rm -rf "$OPDIR" && printf 'CLEANUP removed this run'"'"'s operator directory %s\n' "$OPDIR"
    [ -n "${SAMPLER_PID:-}" ] && kill "$SAMPLER_PID" 2>/dev/null
    return 0
}
trap 'cleanup' EXIT
trap 'exit 130' INT TERM

# ------------------------------------------------------------------ B
HEAD_M="$(git -C "$ROOT" rev-parse HEAD)"; HEAD_A="$(git -C "$ARACHNE" rev-parse HEAD)"
note "moirai-detune $HEAD_M, arachne-detune $HEAD_A, json-editor-detune demo files at $TS_REV"
blog="$OUT/build_scenario.log"
(cd "$ROOT" && flock "$LOCK" nice -n 10 cargo test -j 2 --locked -p moirai-interp --features network \
    --test dt15_governed_stack --test dt15_xavier_writer --no-run --message-format=json) > "$blog" 2> "$blog.stderr"
exe_of() { jq -r --arg t "$1" 'select(.reason == "compiler-artifact" and .target.name == $t and .executable != null) | .executable' "$blog" 2>/dev/null | tail -1; }
TESTBIN="$(exe_of dt15_governed_stack)"; WRITERBIN="$(exe_of dt15_xavier_writer)"
newest="$(objdump -T "$WRITERBIN" 2>/dev/null | grep -o 'GLIBC_[0-9.]*' | sort -uV | tail -1)"
if [ -x "$TESTBIN" ] && [ -x "$WRITERBIN" ] && printf '%s\n%s\n' "$newest" GLIBC_2.36 | sort -V | tail -1 | grep -qx GLIBC_2.36; then
    pass "B1 the scenario's and dt-xavier's writer's test targets build (writer needs at most $newest)"
else fail "B1 test targets: '$TESTBIN' '$WRITERBIN' ($newest)"; fi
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
docker run --rm --network none --entrypoint cat "$TAG" /usr/local/share/moirai/provenance/sources.sha256 > "$EVIDENCE/image-sources.sha256" 2>/dev/null
if [ -s "$EVIDENCE/image-sources.sha256" ] && cmp -s "$EVIDENCE/image-sources.sha256" "$EVIDENCE/git-sources.sha256"; then
    pass "I5 the image's source manifest equals git's at its two commits ($(wc -l < "$EVIDENCE/git-sources.sha256") files)"
else fail "I5 the image's source manifest differs from git's: $(diff "$EVIDENCE/git-sources.sha256" "$EVIDENCE/image-sources.sha256" 2>&1 | head -4 | tr '\n' ' ' | head -c 300)"; fi
docker run --rm --network none --entrypoint sh "$TAG" -c \
    "cat /usr/local/share/moirai/provenance/binaries.sha256; echo '# measured'; sha256sum /usr/local/bin/model_node /usr/local/bin/moirai-bootnode /usr/local/bin/moirai-dashboard /usr/local/bin/moirai-relay /usr/local/bin/network_node" > "$EVIDENCE/image-binaries.txt" 2>&1
rec="$(sed -n '1,/^# measured$/p' "$EVIDENCE/image-binaries.txt" | grep -v '^# measured$' | sort)"
mea="$(sed -n '/^# measured$/,$p' "$EVIDENCE/image-binaries.txt" | grep -v '^# measured$' | sort)"
if [ -n "$rec" ] && [ "$rec" = "$mea" ]; then pass "I6 the image's five binaries hash as its provenance records"
else fail "I6 the binaries differ from the provenance record"; fi
TAGS_AFTER="$(tag_map)"
tdiff="$(diff <(printf '%s\n' "$TAGS_BEFORE" | grep -v "^$TAG ") <(printf '%s\n' "$TAGS_AFTER" | grep -v "^$TAG ") | tr '\n' ' ')"
if [ -z "$tdiff" ]; then pass "I7 no tag but $TAG moved"; else fail "I7 other tags moved: $tdiff"; fi
pin_id="$(sed -n 's/^DETUNE_IMAGE_ID=//p' "$PIN" 2>/dev/null)"; pin_m="$(sed -n 's/^DETUNE_MOIRAI_COMMIT=//p' "$PIN" 2>/dev/null)"; pin_a="$(sed -n 's/^DETUNE_ARACHNE_COMMIT=//p' "$PIN" 2>/dev/null)"
if [ "$pin_id" = "$IMAGE_ID" ] && [ "$pin_m" = "$HEAD_M" ] && [ "$pin_a" = "$HEAD_A" ]; then pass "I8 this run's pin $PIN names $IMAGE_ID, $HEAD_M and $HEAD_A"
else fail "I8 the pin $PIN reads '$pin_id' '$pin_m' '$pin_a'"; fi
IMAGES_AFTER_BUILD="$(image_ids)"

# ------------------------------------------------------------------ Z
if git -C "$ROOT" merge-base --is-ancestor "$ZENOH" "$HEAD_M"; then pass "Z1 HEAD $HEAD_M descends from 9d1485f: the image is the merged tree's"
else fail "Z1 HEAD $HEAD_M does not descend from 9d1485f: not the merged tree"; fi
zout="$EVIDENCE/zenoh-in-image.txt"
cname="nw18-zenoh-probe-$$"
own "container $cname"
# Detached, then waited for at most 30 s: an attached `docker run` under `timeout` outlives the
# timeout when the process inside ignores the forwarded signal (seen at spec time).
zrc=124
if docker run -d --name "$cname" --network none --entrypoint /usr/local/bin/model_node \
    -e MOIRAI_TRANSPORT=zenoh -e BOOTNODE_URL=http://127.0.0.1:1 -e REPLICA_ID=nw18-probe -e LISTEN_PORT=0 -e HTTP_PORT=0 \
    "$TAG" > /dev/null 2> "$zout.err"; then
    for _ in $(seq 1 60); do
        st="$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$cname" 2>/dev/null)"
        case "$st" in exited*) zrc="${st#exited }"; break ;; esac
        sleep 0.5
    done
    docker logs "$cname" > "$zout" 2>&1
else zrc=125; cat "$zout.err" > "$zout"; fi
docker rm -f "$cname" >/dev/null 2>&1
if [ "$zrc" -ne 0 ] && [ "$zrc" -ne 124 ] && grep -q BOOTNODE_URL "$zout" && ! grep -q 'Zenoh transport in session' "$zout"; then
    pass "Z2 the image's model_node under MOIRAI_TRANSPORT=zenoh refuses BOOTNODE_URL at start (exit $zrc): Zenoh is in the image"
else fail "Z2 the image's model_node under MOIRAI_TRANSPORT=zenoh with BOOTNODE_URL: exit $zrc ($( [ "$zrc" = 124 ] && echo 'still running after 30 s, then removed'), output: $(head -c 300 "$zout" | tr '\n' ' ')"; fi

# ------------------------------------------------------------------ S
mkdir -p "$(dirname "$ENV_FILE")"
own "file $ENV_FILE"
sed -e "s#^MOIRAI_IMAGE=.*#MOIRAI_IMAGE=$TAG#" -e "s#^DETUNE_IMAGE_PIN_FILE=.*#DETUNE_IMAGE_PIN_FILE=$PIN#" "$DEMO_ENV" > "$ENV_FILE"
dlines="$(diff "$DEMO_ENV" "$ENV_FILE" | grep -cE '^[<>]')"
if [ "$dlines" = 4 ] && grep -qx "MOIRAI_IMAGE=$TAG" "$ENV_FILE" && grep -qx "DETUNE_IMAGE_PIN_FILE=$PIN" "$ENV_FILE"; then
    pass "S1 this run's env file is the governed demo's with MOIRAI_IMAGE and DETUNE_IMAGE_PIN_FILE replaced, nothing else"
else fail "S1 the env file differs from the demo's in $dlines lines"; fi
prestart() { env -i PATH="$PATH" HOME="$HOME" DETUNE_COMPOSE_DIR="$COMPOSE_DIR" timeout 180 bash "$CHECK" "$1" "${@:2}" 2>&1; }
GUARD() { for c in "${DT_CONTAINERS[@]}"; do docker container inspect "$c" >/dev/null 2>&1 && echo "container $c"; done; for n in "${DT_NETWORKS[@]}"; do docker network inspect "$n" >/dev/null 2>&1 && echo "network $n"; done; }
g0="$(GUARD)"
out="$(prestart "$ENV_FILE" "${GOOD_TRIPLETS[@]}")"; rc=$?
printf '%s\nexit %d\n' "$out" "$rc" > "$EVIDENCE/prestart-check.txt"
if [ "$rc" -eq 0 ]; then pass "S4 the unchanged pre-start check accepts this run's env file and the five replicas"
else fail "S4 the pre-start check refuses (exit $rc): $(printf '%s' "$out" | grep REFUSED | head -3 | tr '\n' ' ')"; fi
bare=(dt-alice 127.0.0.1:8181 detune_stack dt-bob 127.0.0.1:8182 detune_stack dt-carol 127.0.0.1:8183 detune_island dt-jo 127.0.0.1:8184 detune_stack dt-xavier 8185 detune_stack)
out="$(prestart "$ENV_FILE" "${bare[@]}")"; rc=$?
if [ "$rc" -eq 1 ] && grep -q REFUSED <<< "$out"; then pass "S5 the pre-start check refuses dt-xavier on a bare port"; else fail "S5 bare port not refused (exit $rc)"; fi
stacked=(dt-alice 127.0.0.1:8181 detune_stack dt-bob 127.0.0.1:8182 detune_stack dt-carol 127.0.0.1:8183 detune_stack dt-jo 127.0.0.1:8184 detune_stack dt-xavier 127.0.0.1:8185 detune_stack)
out="$(prestart "$ENV_FILE" "${stacked[@]}")"; rc=$?
if [ "$rc" -eq 1 ] && grep -q REFUSED <<< "$out" && [ "$(GUARD)" = "$g0" ]; then pass "S6 the pre-start check refuses dt-carol on detune_stack, and nothing was started"
else fail "S6 dt-carol on detune_stack not refused (exit $rc) or the machine changed"; fi
HIST_ENV="$OUT/config/detune-governed-historical-pin.env"
own "file $HIST_ENV"
sed -e "s#^MOIRAI_IMAGE=.*#MOIRAI_IMAGE=$TAG#" -e "s#^DETUNE_IMAGE_PIN_FILE=.*#DETUNE_IMAGE_PIN_FILE=$HISTORICAL_PIN#" "$DEMO_ENV" > "$HIST_ENV"
out="$(prestart "$HIST_ENV" "${GOOD_TRIPLETS[@]}")"; rc=$?
printf '%s\nexit %d\n' "$out" "$rc" > "$EVIDENCE/prestart-historical-pin.txt"
if [ "$rc" -ne 0 ] && grep -q REFUSED <<< "$out"; then pass "S7 pointed at the historical pin, the pre-start check refuses $TAG (exit $rc)"
else fail "S7 the pre-start check accepts $TAG under the historical pin (exit $rc)"; fi

# ------------------------------------------------------------------ RUN
mkdir -m 700 -p "$OPDIR"; mkdir -m 700 "$KEYDIR"
own "dir $OPDIR"
editor_sample() {
    local c
    for c in "${EDITOR_FOUR[@]}"; do printf '%s %s\n' "$c" "$(docker inspect -f '{{.State.StartedAt}} {{.State.Status}}' "$c" 2>/dev/null || echo absent)"; done
    for p in "${EDITOR_PORTS[@]}"; do printf 'port %s %s\n' "$p" "$(listeners_on "$p" | tr '\n' ' ' | sed 's/^$/free/')"; done
    if [ "$EDITOR_ABSENT" = 0 ]; then
        printf 'alice %s\n' "$(curl -fsS --max-time 5 http://127.0.0.1:8081/api/metrics 2>&1 | jq -c '{replica_id, peer_count}' 2>&1)"
        printf 'bob %s\n' "$(curl -fsS --max-time 5 http://127.0.0.1:8082/api/metrics 2>&1 | jq -c '{replica_id, peer_count}' 2>&1)"
        printf 'bootnode-detune %s\n' "$(curl -fsS --max-time 5 http://127.0.0.1:7000/session/detune/peers 2>&1 | jq -c '[.peers[].id]' 2>&1)"
    fi
}
EDITOR_BEFORE="$(editor_sample)"
sampler() { while :; do printf '# %s\n%s\n' "$(now_ms)" "$(editor_sample)"; sleep 3; done; }
SAMPLES="$EVIDENCE/editor-during.txt"
sampler > "$SAMPLES" 2>&1 &
SAMPLER_PID=$!
SCEN="$OUT/scenario.out"
SCEN_START="$(now_ms)"
if [ -x "${TESTBIN:-}" ] && [ -n "$IMAGE_ID" ]; then
    (cd "$ROOT" && env DT15_STACK="$STACK" DT15_ENV_FILE="$ENV_FILE" DT15_OPDIR="$OPDIR" DT15_KEYDIR="$KEYDIR" \
        DT15_EVIDENCE="$EVIDENCE" DT15_GOV_MINT="$TARGET/debug/gov-mint" DT15_GOV_SUBMIT="$TARGET/debug/gov-submit" DT15_WRITER_BIN="$WRITERBIN" \
        DT15_IMAGE_ID="$IMAGE_ID" DT15_IMAGE_REF="$TAG" DT15_CAROL_NETWORK=detune_island DT15_GOVERNED=1 \
        DT15_SEED_ALICE=dt-alice DT15_SEED_BOB=dt-bob DT15_SEED_CAROL=dt-carol DT15_SEED_JO=dt-jo DT15_SEED_XAVIER=dt-xavier \
        "$TESTBIN" --ignored --exact dt15_governed_stack --nocapture --test-threads=1) > "$SCEN" 2>&1
    scen_rc=$?
else printf 'not run: no test binary or no image\n' > "$SCEN"; scen_rc=99; fi
SCEN_S=$(( ($(now_ms) - SCEN_START) / 1000 ))
perms="$(find "$KEYDIR" -maxdepth 1 -type f -printf '%m %f\n' 2>/dev/null | sort | tr '\n' ';')"
kill "$SAMPLER_PID" 2>/dev/null; wait "$SAMPLER_PID" 2>/dev/null; SAMPLER_PID=
grep -E '^DT\.15 (CASE|CHECK|REPORT|SCENARIO)' "$SCEN" | cut -c1-600 | sed 's/^/  /'
if [ "$(grep -c 'DT.15 HARNESS ERROR' "$SCEN")" -eq 0 ]; then pass "RUN no harness error"; else fail "RUN harness error: $(grep -m2 'DT.15 HARNESS ERROR' "$SCEN" | tr '\n' ' ' | head -c 400)"; fi
for case in KEYS R1 MAIN END; do
    n="${CASE_CHECKS[$case]}"; total="$(grep -cE "^DT\.15 CHECK $case " "$SCEN")"; ok="$(grep -cE "^DT\.15 CHECK $case [^ ]+ PASS" "$SCEN")"
    if [ "$total" = "$n" ] && [ "$ok" = "$n" ]; then pass "RUN $case $ok of $n checks PASS"; else fail "RUN $case $ok of $total printed checks PASS; $n registered"; fi
done
if [ "$scen_rc" -eq 0 ] && grep -q '^DT.15 SCENARIO: PASS' "$SCEN"; then pass "RUN the scenario exits 0 ($SCEN_S s)"
else fail "RUN the scenario exits $scen_rc ($(grep -E '^DT.15 SCENARIO' "$SCEN" | head -1))"; fi

# ------------------------------------------------------------------ T
left="$(GUARD | tr '\n' ' ')"
if [ -z "$left" ]; then pass "T1 no demo container and no demo network after the run"; else fail "T1 left after the run: $left"; fi
moved="$(grep -vE '^# [0-9]' "$SAMPLES" | sort -u | grep -vxF -f <(printf '%s\n' "$EDITOR_BEFORE") | grep -E '^(alice|bob|bootnode|relay|port) ' | head -3 | tr '\n' ';')"
nsamples="$(grep -c '^# [0-9]' "$SAMPLES")"
if [ -z "$moved" ] && [ "$(editor_sample)" = "$EDITOR_BEFORE" ] && [ "$nsamples" -ge $(( 1 + SCEN_S / 10 )) ]; then
    pass "T2 the editor lanes as before through the run ($nsamples samples over $SCEN_S s; $([ $EDITOR_ABSENT = 1 ] && echo 'absent and their ports free throughout' || echo 'StartedAt unchanged'))"
else fail "T2 the editor lanes changed: [$moved], $nsamples samples"; fi
leak="$(grep -E '^(alice|bob|bootnode-detune) ' "$SAMPLES" | grep -E 'dt-|[0-9a-f]{64}' | grep -v '^bootnode-detune \[\]$' | head -2 | tr '\n' ' ')"
if [ -z "$leak" ]; then pass "T3 no editor-lane sample names a demo replica or principal"; else fail "T3 the editor lanes saw the demo: $leak"; fi
if [ "$(image_ids)" = "$IMAGES_AFTER_BUILD" ]; then pass "T5 no image was built or removed during the run"; else fail "T5 image ids changed during the run"; fi
nseeds="$(find "$KEYDIR" -maxdepth 1 -name '*.seed' -type f 2>/dev/null | wc -l)"
badperm="$(printf '%s' "$perms" | tr ';' '\n' | grep -E '\.seed$' | grep -vE '^(600|400) ' | tr '\n' ' ')"
if [ "$nseeds" -eq 6 ] && [ -z "$badperm" ] && [ "$(stat -c '%a' "$KEYDIR")" = 700 ] && [ "$(stat -c '%a' "$OPDIR")" = 700 ]; then
    pass "T6a six seed files, private ($perms), in a 700 key directory"
else fail "T6a seeds $nseeds, permissions [$perms], key dir $(stat -c '%a' "$KEYDIR" 2>/dev/null)"; fi
hits=""
if [ "$nseeds" -gt 0 ]; then
    hits="$(grep -rIliF -f <(cat "$KEYDIR"/*.seed) "$OUT" "$ROOT" "$ARACHNE" "$TSREPO" "$VAULT" \
        --exclude-dir=keys --exclude-dir=target --exclude-dir=node_modules --exclude-dir=.git --exclude-dir=dist 2>/dev/null | head -5 | tr '\n' ' ')"
fi
if [ "$nseeds" -eq 6 ] && [ -z "$hits" ]; then pass "T6b no seed appears in the run's output and evidence, the three repositories or the vault"
else fail "T6b seeds found: $hits"; fi

# ------------------------------------------------------------------ C
trap - EXIT
cleanup
[ ! -e "$KEYDIR" ] && [ ! -e "$OPDIR" ] && pass "C1 this run's key and operator directories are removed" || fail "C1 this run's key or operator directory remains"
if ! docker image inspect "$TAG" >/dev/null 2>&1; then pass "C2 $TAG ($IMAGE_ID) is removed"; else fail "C2 $TAG remains"; fi
SNAP_AFTER="$(snapshot)"
printf '%s\n' "$SNAP_AFTER" > "$EVIDENCE/protected-after.txt"
if [ "$SNAP_AFTER" = "$SNAP_BEFORE" ]; then pass "C3 every protected tag, the governed pin, the demo files, the operator directory and the editor lanes as before"
else fail "C3 protected artifacts changed: $(diff <(printf '%s\n' "$SNAP_BEFORE") <(printf '%s\n' "$SNAP_AFTER") | tr '\n' ' ' | head -c 500)"; fi
left="$(GUARD | tr '\n' ' ')"; [ -z "$left" ] && pass "C4 nothing of the run is left: no demo container or network" || fail "C4 left: $left"
note "image id $IMAGE_ID (removed), build $BUILD_S s, scenario $SCEN_S s; ownership record $OWNED"
if [ "$FAILS" -eq 0 ]; then echo "NW.18 HARNESS: PASS ($CHECKS checks)"; exit 0; fi
echo "NW.18 HARNESS: FAIL ($FAILS of $CHECKS checks failed; logs in $OUT)"
exit 1
