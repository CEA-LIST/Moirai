#!/usr/bin/env bash
# DT.15 oracle: the governed stack on the Detune demo infrastructure.
# Spec: cea-cdrt-knowledge/spec/items/DT.15.md (full lane, L4). The claim, the
# prediction and the control arms live there, not here.
#
#   tests/dt15/oracle.sh [full]   P, B, I (build + provenance), S, RUN, T, then the regression
#   tests/dt15/oracle.sh cases    the same without the regression
#   tests/dt15/oracle.sh run      no image build (I1 and I2 fail by name); for the control arms
#
# Phases. P: the state the oracle starts from, else exit 2, nothing judged. B: host builds
# (the scenario's test target, gov-mint, gov-submit), all before the image build. I: the
# image built by docker/compose/stack_interpreter.sh build --rebuild with no host cargo or
# rustc process anywhere (sampled every 2 s), then its provenance checked against git. S: the
# governed demo env file and the demo's pre-start check. RUN: the scenario binary
# (moirai-interp/tests/dt15_governed_stack.rs, cases KEYS, R1, MAIN, END), with the editor
# lanes sampled beside it. T: the machine as it was, the run's seeds scanned for and removed.
# REG (full): tests/dt16/oracle.sh in full, then json-editor-detune's e2e/dt01a and e2e/dt01
# oracles on the dt01a image.
#
# Exit 0 only with no FAIL. Exit 2: precondition not met, nothing judged.
#
# Knobs (for the control arms in the spec, never for a counted run):
#   DT15_ROOT       the moirai-detune tree under test (default: the workspace holding this script)
#   DT15_DEMO_DIR   the demo directory holding detune-governed.env (default: json-editor-detune/demo)
#   DT15_LOGDIR     where the output and the evidence go (default under the item's scratch directory)
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${DT15_ROOT:-$(cd "$HERE/../.." && pwd)}"
REPOS=/volatile/home/vp242103/Documents/Projects/cea-crdt/repos
ARACHNE="$REPOS/arachne-detune"
TS="$REPOS/json-editor-detune"
VAULT=/volatile/home/vp242103/Documents/Projects/cea-crdt/cea-cdrt-knowledge
DEMO_DIR="${DT15_DEMO_DIR:-$TS/demo}"
ENV_FILE="$DEMO_DIR/detune-governed.env"
CHECK="$TS/demo/prestart-check.sh"
COMPOSE_DIR="$ROOT/docker/compose"
S="$COMPOSE_DIR/stack_interpreter.sh"
MODE="${1:-full}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
SCRATCH_ROOT=/volatile/home/vp242103/.cache/cea-crdt-scratch/DT.15
RUN_ID="$(date +%Y%m%dT%H%M%S)-$$"
LOGDIR="${DT15_LOGDIR:-$SCRATCH_ROOT/oracle/run-$RUN_ID}"
EVIDENCE="$LOGDIR/evidence"
WORK="$LOGDIR/work"
mkdir -p "$EVIDENCE" "$WORK"

# Registered (spec section 2 and 3). The control arms edit these lines in scratch copies.
OPDIR=/volatile/home/vp242103/.local/share/detune-operator
CAROL_NETWORK=detune_island
GOVERNED=1
SEED_ALICE=dt-alice
SEED_BOB=dt-bob
SEED_CAROL=dt-carol
SEED_JO=dt-jo
SEED_XAVIER=dt-xavier
GOV_MINT_BIN="$TARGET/debug/gov-mint"
GOV_SUBMIT_BIN="$TARGET/debug/gov-submit"
IMAGE_TAG=moirai-json-crdt-detune:test
PINNED_DEMO_IMAGE=sha256:4402da172414b4e3b1db1e9e24c91ef8dafc8c72077d4455d0e3597fd0e9792c
DETUNE_ENV_BLOB_COMMIT=18162cb
BRANCH_MOIRAI=akira/detune-component
BRANCH_ARACHNE=akira/detune-component
LABEL_MOIRAI=org.cea-crdt.moirai.commit
LABEL_ARACHNE=org.cea-crdt.arachne.commit
PROV_SOURCES=/usr/local/share/moirai/provenance/sources.sha256
PROV_BINARIES=/usr/local/share/moirai/provenance/binaries.sha256
BINARIES=(/usr/local/bin/model_node /usr/local/bin/moirai-bootnode /usr/local/bin/moirai-dashboard /usr/local/bin/moirai-relay /usr/local/bin/network_node)
# Registered CHECK counts of the scenario's cases.
declare -A CASE_CHECKS=([KEYS]=5 [R1]=18 [MAIN]=68 [END]=2)
DEMO_PORTS=(7200 8181 8182 8183 8184 8185 18183)
DT_CONTAINERS=(dt-bootnode dt-relay dt-alice dt-bob dt-carol dt-jo dt-xavier)
EDITOR_FOUR=(alice bob bootnode relay)
GOOD_TRIPLETS=(dt-alice 127.0.0.1:8181 detune_stack dt-bob 127.0.0.1:8182 detune_stack dt-carol 127.0.0.1:8183 detune_island dt-jo 127.0.0.1:8184 detune_stack dt-xavier 127.0.0.1:8185 detune_stack)

CARGO=(nice -n 10 cargo)
export CARGO_BUILD_JOBS=2
FAILS=0
CHECKS=0
pass() { CHECKS=$((CHECKS + 1)); printf 'PASS %s\n' "$*"; }
fail() { CHECKS=$((CHECKS + 1)); FAILS=$((FAILS + 1)); printf 'FAIL %s\n' "$*"; }
note() { printf '     %s\n' "$*"; }
report() { printf 'REPORT %s\n' "$*"; }
# Bash's own clock: uutils date ignores the width in %3N (DT.01a's amendment A1).
now_ms() { local t=${EPOCHREALTIME/[.,]/}; echo $(( t / 1000 )); }
stamp() { date --iso-8601=ns; }

precondition() {
    printf 'PRECONDITION NOT MET: %s\n' "$*"
    printf 'DT.15 ORACLE: not judged (exit 2); logs in %s\n' "$LOGDIR"
    exit 2
}

# Every cargo or rustc process on the host outside a container: the cgroup of
# a build step of `docker build` names docker, buildkit or containerd.
host_cargo() {
    local pid comm cg
    while read -r pid comm; do
        cg="$(cat "/proc/$pid/cgroup" 2>/dev/null | tr '\n' ' ')"
        [ -n "$cg" ] || continue
        case "$cg" in *docker*|*buildkit*|*containerd*) continue ;; esac
        printf '%s %s %s\n' "$pid" "$comm" "$cg"
    done < <(ps -eo pid=,comm= 2>/dev/null | awk '$2 ~ /^(cargo|rustc|cargo-.*)$/ {print $1, $2}')
}

listeners_on() { ss -ltnH "( sport = :$1 )" | awk '{print $4}' | sort -u; }
image_ids() { docker images -q --no-trunc | sort -u; }
tag_map() { docker images --format '{{.Repository}}:{{.Tag}} {{.ID}}' --no-trunc | grep -v '^<none>' | sort; }

# ---------------------------------------------------------------------------
# Readers of the editor lanes (DT.01a's, with its amendment A2)
# ---------------------------------------------------------------------------

read_alice() { curl -fsS --max-time 5 http://127.0.0.1:8081/api/metrics | jq -c '{replica_id, peer_count, routes}'; }
read_bob() { curl -fsS --max-time 5 http://127.0.0.1:8082/api/metrics | jq -c '{replica_id, peer_count, routes}'; }
read_bootnode() {
    curl -fsS --max-time 5 http://127.0.0.1:7000/session/stack/peers | jq -c '{stack_peers: ([.peers[].id] | sort)}'
    curl -fsS --max-time 5 http://127.0.0.1:7000/health | jq -c '{sessions}'
}
read_relay() { docker exec relay curl -fsS --max-time 5 localhost:7101/health | jq -c '{sessions, members: (.members | sort_by(.replica, .session))}'; }
editor_started() {
    local c
    for c in "${EDITOR_FOUR[@]}"; do
        printf '%s started_at=%s\n' "$c" "$(docker inspect -f '{{.State.StartedAt}} {{.State.Status}}' "$c" 2>&1)"
    done
}
editor_peers_once() {
    printf 'alice %s\n' "$(read_alice 2>&1)"
    printf 'bob %s\n' "$(read_bob 2>&1)"
    printf 'bootnode %s\n' "$(read_bootnode 2>&1 | tr '\n' ' ')"
    printf 'relay %s\n' "$(read_relay 2>&1)"
}
EDITOR_SETTLE_MS=20000
BEFORE_SPAN_READS=8
MATCH_READS=3
editor_peers_steady() {
    local prev="" cur="" same=0 i
    for i in $(seq 1 40); do
        cur="$(editor_peers_once)"
        if [ "$cur" = "$prev" ]; then same=$((same + 1)); else same=1; prev="$cur"; fi
        if [ "$same" -ge "$BEFORE_SPAN_READS" ]; then printf '%s\n' "$cur"; return 0; fi
        sleep 1
    done
    printf 'UNSTABLE %s\n' "$cur"
    return 1
}
# A leak of the demo into the editor lanes: a dt- name, the detune session, or a
# 64-hex principal (the editor's replicas are named alice and bob).
leaks_in() { grep -E 'dt-|detune|[0-9a-f]{64}' <<< "$1" | head -3; }

# ---------------------------------------------------------------------------
# P
# ---------------------------------------------------------------------------

for tool in docker jq curl ss ip git bwrap sha256sum tar find objdump; do
    command -v "$tool" >/dev/null 2>&1 || precondition "$tool is not on PATH"
done
docker info >/dev/null 2>&1 || precondition "the Docker daemon is not reachable"
for c in "${DT_CONTAINERS[@]}"; do
    docker container inspect "$c" >/dev/null 2>&1 && precondition "a container named $c already exists"
done
for n in detune_stack detune_island; do
    docker network inspect "$n" >/dev/null 2>&1 && precondition "the network $n already exists"
done
for p in "${DEMO_PORTS[@]}"; do
    [ -z "$(listeners_on "$p")" ] || precondition "port $p is already listening: $(listeners_on "$p" | tr '\n' ' ')"
done
curl -fsS --max-time 5 http://127.0.0.1:8081/api/health >/dev/null || precondition "alice (8081) does not answer /api/health"
curl -fsS --max-time 5 http://127.0.0.1:8082/api/health >/dev/null || precondition "bob (8082) does not answer /api/health"
for c in bootnode relay; do
    [ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null)" = true ] || precondition "the editor lanes' $c is not running"
done
busy="$(host_cargo)"
[ -z "$busy" ] || precondition "a host cargo or rustc process is running: $(printf '%s' "$busy" | head -3 | tr '\n' ';')"
if [ -e "$OPDIR" ]; then
    [ "$(stat -c '%a %u' "$OPDIR")" = "700 $(id -u)" ] || precondition "$OPDIR is not mode 700 and ours: $(stat -c '%a %u' "$OPDIR")"
else
    mkdir -p "$OPDIR" && chmod 700 "$OPDIR" || precondition "cannot create $OPDIR"
fi
KEYDIR="$OPDIR/dt15-$RUN_ID"
mkdir -m 700 "$KEYDIR" || precondition "cannot create $KEYDIR"
cleanup_keys() { [ -d "$KEYDIR" ] && rm -rf "$KEYDIR"; }
cleanup_on_exit() {
    local c
    for c in dt-xavier dt-jo dt-carol dt-bob dt-alice; do docker rm -f "$c" >/dev/null 2>&1; done
    for c in dt-relay dt-bootnode; do docker network disconnect detune_island "$c" >/dev/null 2>&1; done
    if docker container inspect dt-bootnode >/dev/null 2>&1 || docker container inspect dt-relay >/dev/null 2>&1; then
        env -i PATH="$PATH" HOME="$HOME" MOIRAI_INFRA_PROJECT=detune-infra MOIRAI_STACK_NETWORK=detune_stack \
            MOIRAI_BOOTNODE_NAME=dt-bootnode MOIRAI_RELAY_NAME=dt-relay BOOTNODE_HTTP_PORT=127.0.0.1:7200 \
            "$S" infra down >/dev/null 2>&1
    fi
    docker network rm detune_island >/dev/null 2>&1
    cleanup_keys
    [ -n "${SAMPLER_PID:-}" ] && kill "$SAMPLER_PID" 2>/dev/null
}
trap cleanup_on_exit EXIT
trap 'exit 130' INT TERM

printf 'DT.15 oracle run %s, mode %s, tree %s, logs %s\n' "$RUN_ID" "$MODE" "$ROOT" "$LOGDIR"
report "DISK before: $(df -B1 --output=avail /volatile | tail -1) bytes free on /volatile"
EDITOR_BEFORE_STARTED="$(editor_started)"
EDITOR_BEFORE_PEERS="$(editor_peers_steady)"
printf '%s\n%s\n' "$EDITOR_BEFORE_STARTED" "$EDITOR_BEFORE_PEERS" > "$EVIDENCE/editor-before.txt"
if printf '%s' "$EDITOR_BEFORE_PEERS" | grep -q UNSTABLE; then precondition "the editor lanes' peer counts are not stable"; fi

# ---------------------------------------------------------------------------
# B: host builds, all before the image build
# ---------------------------------------------------------------------------

log="$LOGDIR/build_scenario.log"
(cd "$ROOT" && "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network \
    --test dt15_governed_stack --test dt15_xavier_writer --no-run --message-format=json) > "$log" 2> "$log.stderr"
exe_of() { jq -r --arg t "$1" 'select(.reason == "compiler-artifact" and .target.name == $t and .executable != null) | .executable' "$log" 2>/dev/null | tail -1; }
TESTBIN="$(exe_of dt15_governed_stack)"
WRITERBIN="$(exe_of dt15_xavier_writer)"
# The writer runs inside the image (bookworm, glibc 2.36): no symbol newer than that.
newest="$(objdump -T "$WRITERBIN" 2>/dev/null | grep -o 'GLIBC_[0-9.]*' | sort -uV | tail -1)"
if [ -n "$TESTBIN" ] && [ -x "$TESTBIN" ] && [ -n "$WRITERBIN" ] && [ -x "$WRITERBIN" ] \
   && printf '%s\n%s\n' "$newest" GLIBC_2.36 | sort -V | tail -1 | grep -qx GLIBC_2.36; then
    pass "B1 the scenario's and dt-xavier's writer's test targets build (writer needs at most $newest)"
else fail "B1 the test targets: scenario '$TESTBIN', writer '$WRITERBIN' (needs $newest): $(grep -m3 '^error' "$log.stderr" | tr '\n' ' ' | head -c 400)"; fi
log="$LOGDIR/build_tools.log"
(cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked --bin gov-mint --bin gov-submit) > "$log" 2>&1
if [ -x "$GOV_MINT_BIN" ] && [ -x "$GOV_SUBMIT_BIN" ] && ! grep -q '^error' "$log"; then pass "B2 gov-mint and gov-submit build"
else fail "B2 gov-mint and gov-submit: $(grep -m3 '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi

# ---------------------------------------------------------------------------
# I: the image, built with no host cargo anywhere, and what it holds
# ---------------------------------------------------------------------------

clean_tree() { # repo branch
    local br dirty
    br="$(git -C "$1" branch --show-current 2>&1)"
    dirty="$(git -C "$1" status --porcelain 2>&1)"
    [ "$br" = "$2" ] && [ -z "$dirty" ] && return 0
    printf '%s on %s, dirty [%s]' "$1" "$br" "$(printf '%s' "$dirty" | head -5 | tr '\n' ' ')"
    return 1
}
HEAD_MOIRAI="$(git -C "$ROOT" rev-parse HEAD 2>/dev/null)"
HEAD_ARACHNE="$(git -C "$ARACHNE" rev-parse HEAD 2>/dev/null)"
TAGS_BEFORE="$(tag_map)"
pre_clean_m="$(clean_tree "$ROOT" "$BRANCH_MOIRAI")"; pre_m=$?
pre_clean_a="$(clean_tree "$ARACHNE" "$BRANCH_ARACHNE")"; pre_a=$?
if [ "$MODE" != run ]; then
    blog="$LOGDIR/image_build.log"
    glog="$EVIDENCE/build-guard.txt"
    busy="$(host_cargo)"
    printf '# before the build %s\n%s\n' "$(stamp)" "$busy" > "$glog"
    BUILD_START="$(now_ms)"
    ( env -i PATH="$PATH" HOME="$HOME" "$S" build --rebuild ) > "$blog" 2>&1 &
    bpid=$!
    samples=0 offending="$busy"
    while kill -0 "$bpid" 2>/dev/null; do
        sleep 2
        samples=$((samples + 1))
        b="$(host_cargo)"
        printf '# sample %d %s\n%s\n' "$samples" "$(stamp)" "$b" >> "$glog"
        [ -n "$b" ] && offending="$offending$b"$'\n'
    done
    wait "$bpid"; brc=$?
    BUILD_END="$(now_ms)"
    b="$(host_cargo)"
    printf '# after the build %s\n%s\n' "$(stamp)" "$b" >> "$glog"
    [ -n "$b" ] && offending="$offending$b"
    if [ -z "$offending" ] && [ "$samples" -ge 1 ]; then
        pass "I1 no host cargo or rustc process before, during ($samples samples, 2 s apart) or after the image build"
    else fail "I1 a host cargo or rustc process ran beside the image build: $(printf '%s' "$offending" | head -3 | tr '\n' ';') ($samples samples)"; fi
    if [ "$brc" -eq 0 ] && docker image inspect "$IMAGE_TAG" >/dev/null 2>&1; then
        pass "I2 stack_interpreter.sh build --rebuild exits 0 and tags $IMAGE_TAG ($(( (BUILD_END - BUILD_START) / 1000 )) s)"
    else fail "I2 the image build exits $brc: $(tail -5 "$blog" | tr '\n' ' ' | head -c 400)"; fi
else
    fail "I1 not judged: mode run builds no image"
    fail "I2 not judged: mode run builds no image"
fi
post_clean_m="$(clean_tree "$ROOT" "$BRANCH_MOIRAI")"; post_m=$?
post_clean_a="$(clean_tree "$ARACHNE" "$BRANCH_ARACHNE")"; post_a=$?
if [ "$pre_m" -eq 0 ] && [ "$pre_a" -eq 0 ] && [ "$post_m" -eq 0 ] && [ "$post_a" -eq 0 ] \
   && [ "$(git -C "$ROOT" rev-parse HEAD)" = "$HEAD_MOIRAI" ] && [ "$(git -C "$ARACHNE" rev-parse HEAD)" = "$HEAD_ARACHNE" ]; then
    pass "I3 moirai-detune ($HEAD_MOIRAI) and arachne-detune ($HEAD_ARACHNE) clean on their branches before and after the build"
else fail "I3 the trees are not clean on their branches around the build: $pre_clean_m $pre_clean_a $post_clean_m $post_clean_a"; fi

# The image the demo env file names (the stack runs it).
IMAGE_REF="$(env -i PATH="$PATH" HOME="$HOME" bash -c 'set -a; . "$0" >/dev/null 2>&1; printf %s "${MOIRAI_IMAGE:-}"' "$ENV_FILE" 2>/dev/null)"
[ -n "$IMAGE_REF" ] || IMAGE_REF="$IMAGE_TAG"
IMAGE_ID="$(docker image inspect -f '{{.Id}}' "$IMAGE_REF" 2>/dev/null)"
printf 'image ref %s\nimage id %s\nmoirai-detune HEAD %s\narachne-detune HEAD %s\n' "$IMAGE_REF" "$IMAGE_ID" "$HEAD_MOIRAI" "$HEAD_ARACHNE" > "$EVIDENCE/image.txt"
LAB_M="$(docker image inspect -f "{{index .Config.Labels \"$LABEL_MOIRAI\"}}" "$IMAGE_REF" 2>/dev/null)"
LAB_A="$(docker image inspect -f "{{index .Config.Labels \"$LABEL_ARACHNE\"}}" "$IMAGE_REF" 2>/dev/null)"
printf 'label %s=%s\nlabel %s=%s\n' "$LABEL_MOIRAI" "$LAB_M" "$LABEL_ARACHNE" "$LAB_A" >> "$EVIDENCE/image.txt"
if [ -n "$IMAGE_ID" ] && [ "$LAB_M" = "$HEAD_MOIRAI" ] && [ "$LAB_A" = "$HEAD_ARACHNE" ]; then
    pass "I4 $IMAGE_REF ($IMAGE_ID) names moirai-detune $LAB_M and arachne-detune $LAB_A, the two HEADs"
else fail "I4 $IMAGE_REF ($IMAGE_ID) names moirai-detune '$LAB_M' and arachne-detune '$LAB_A'; the HEADs are $HEAD_MOIRAI and $HEAD_ARACHNE"; fi

# The source manifest the image carries, against git at the commits it names.
manifest_from_git() { # moirai-commit arachne-commit out
    local ctx="$WORK/context"
    rm -rf "$ctx"; mkdir -p "$ctx/moirai-detune" "$ctx/arachne-detune"
    git -C "$ROOT" archive "$1" | tar -x -C "$ctx/moirai-detune" || return 1
    git -C "$ARACHNE" archive "$2" generated/json_crdt examples | tar -x -C "$ctx/arachne-detune" || return 1
    (cd "$ctx" && find moirai-detune arachne-detune -type f \
        -not -path '*/target/*' -not -name target -not -path '*/.git/*' -not -name .git -not -path '*/.github/*' -print0 \
        | sort -z | xargs -0 sha256sum) > "$3"
}
img_sources="$EVIDENCE/image-sources.sha256"
docker run --rm --network none --entrypoint cat "$IMAGE_REF" "$PROV_SOURCES" > "$img_sources" 2> "$img_sources.stderr"
src_rc=$?
exp_sources="$EVIDENCE/git-sources.sha256"
: > "$exp_sources"
if printf '%s' "$LAB_M$LAB_A" | grep -qE '^[0-9a-f]{80}$' && manifest_from_git "$LAB_M" "$LAB_A" "$exp_sources" \
   && [ "$src_rc" -eq 0 ] && [ -s "$img_sources" ] && cmp -s "$img_sources" "$exp_sources"; then
    pass "I5 the image's $PROV_SOURCES equals the manifest of git at its two commits ($(wc -l < "$exp_sources") files, sha256 $(sha256sum < "$exp_sources" | cut -c1-16)…)"
else
    fail "I5 the image's source manifest (exit $src_rc, $(wc -l < "$img_sources" 2>/dev/null) lines) does not equal git's at '$LAB_M' and '$LAB_A' ($(wc -l < "$exp_sources" 2>/dev/null) lines): $(diff "$exp_sources" "$img_sources" 2>&1 | head -4 | tr '\n' ' ' | head -c 400)"
fi
bin_out="$EVIDENCE/image-binaries.txt"
docker run --rm --network none --entrypoint sh "$IMAGE_REF" -c \
    "cat $PROV_BINARIES; echo '# measured'; sha256sum ${BINARIES[*]}" > "$bin_out" 2>&1
recorded="$(sed -n '1,/^# measured$/p' "$bin_out" | grep -v '^# measured$' | sort)"
measured="$(sed -n '/^# measured$/,$p' "$bin_out" | grep -v '^# measured$' | sort)"
if [ -n "$recorded" ] && [ "$recorded" = "$measured" ] && [ "$(printf '%s\n' "$measured" | grep -cE '^[0-9a-f]{64}  /usr/local/bin/')" -eq "${#BINARIES[@]}" ]; then
    pass "I6 the image's ${#BINARIES[@]} binaries hash as $PROV_BINARIES records"
else fail "I6 $PROV_BINARIES does not match the binaries: $(head -c 400 "$bin_out" | tr '\n' ' ')"; fi
TAGS_AFTER="$(tag_map)"
tag_diff="$(diff <(printf '%s\n' "$TAGS_BEFORE" | grep -v "^$IMAGE_TAG ") <(printf '%s\n' "$TAGS_AFTER" | grep -v "^$IMAGE_TAG ") | tr '\n' ' ')"
mp="$(docker image inspect -f '{{.Id}}' moirai-json-crdt-model-plane:test 2>/dev/null)"
dm="$(docker image inspect -f '{{.Id}}' moirai-json-crdt-detune-demo:dt01a 2>/dev/null)"
if [ -z "$tag_diff" ] && [ "$mp" = "$PINNED_DEMO_IMAGE" ] && [ "$dm" = "$PINNED_DEMO_IMAGE" ]; then
    pass "I7 no other tag moved; moirai-json-crdt-model-plane:test and moirai-json-crdt-detune-demo:dt01a are still ${PINNED_DEMO_IMAGE:7:12}"
else fail "I7 another image moved: [$tag_diff] model-plane:test $mp, detune-demo:dt01a $dm"; fi
IMAGES_AFTER_BUILD="$(image_ids)"

# ---------------------------------------------------------------------------
# S: the governed demo env file and the pre-start check, nothing started
# ---------------------------------------------------------------------------

guard_state() {
    local c
    for c in "${DT_CONTAINERS[@]}"; do docker container inspect "$c" >/dev/null 2>&1 && printf 'container %s present\n' "$c"; done
    for c in detune_stack detune_island; do docker network inspect "$c" >/dev/null 2>&1 && printf 'network %s present\n' "$c"; done
    docker compose ls -a --format json 2>/dev/null | jq -r '.[].Name' | grep -E '^(detune-infra|moirai-infra|moirai-replica-.*)$' | sort | sed 's/^/project /'
    for c in "${EDITOR_FOUR[@]}"; do printf '%s %s\n' "$c" "$(docker inspect -f '{{.State.StartedAt}} {{.State.Status}}' "$c" 2>&1)"; done
}
GUARD_BEFORE="$(guard_state)"
printf '%s\n' "$GUARD_BEFORE" > "$EVIDENCE/guard-before.txt"
if [ -f "$ENV_FILE" ]; then pass "S1 $ENV_FILE exists"; else fail "S1 $ENV_FILE does not exist"; fi
declare -A WANT=(
    [MOIRAI_STACK_NETWORK]=detune_stack [MOIRAI_INFRA_PROJECT]=detune-infra [MOIRAI_BOOTNODE_NAME]=dt-bootnode
    [MOIRAI_RELAY_NAME]=dt-relay [BOOTNODE_HTTP_PORT]=127.0.0.1:7200 [SESSION_ID]=detune [DASHBOARD_URL]=
    [MOIRAI_IMAGE]=$IMAGE_TAG
)
if [ -f "$ENV_FILE" ]; then
    dump="$(env -i PATH="$PATH" HOME="$HOME" bash -c 'set -a; . "$0" || exit 97; set +a
        for v in MOIRAI_STACK_NETWORK MOIRAI_INFRA_PROJECT MOIRAI_BOOTNODE_NAME MOIRAI_RELAY_NAME BOOTNODE_HTTP_PORT SESSION_ID DASHBOARD_URL MOIRAI_IMAGE; do
            if [ "${!v+set}" = set ]; then printf "%s=%s\n" "$v" "${!v}"; else printf "%s<unset>\n" "$v"; fi
        done' "$ENV_FILE" 2>&1)"
    printf '%s\n' "$dump" > "$EVIDENCE/env-values.txt"
    bad=''
    for v in "${!WANT[@]}"; do printf '%s\n' "$dump" | grep -qxF "$v=${WANT[$v]}" || bad="$bad $v"; done
    if [ -z "$bad" ]; then pass "S2 the governed env file sets the demo's eight values (image $IMAGE_TAG)"; else fail "S2 not as registered:$bad ($(printf '%s' "$dump" | tr '\n' ' '))"; fi
else fail "S2 no env file to read"; fi
want_blob="$(git -C "$TS" rev-parse "$DETUNE_ENV_BLOB_COMMIT:demo/detune.env" 2>&1)"
got_blob="$(git -C "$TS" hash-object demo/detune.env 2>&1)"
if [ "$want_blob" = "$got_blob" ]; then pass "S3 DT.01a's demo/detune.env is unchanged ($got_blob)"; else fail "S3 demo/detune.env changed: $got_blob, at $DETUNE_ENV_BLOB_COMMIT $want_blob"; fi
prestart() { env -i PATH="$PATH" HOME="$HOME" DETUNE_COMPOSE_DIR="$COMPOSE_DIR" timeout 180 bash "$CHECK" "$ENV_FILE" "$@" 2>&1; }
out="$(prestart "${GOOD_TRIPLETS[@]}")"; rc=$?
{ printf '$ DETUNE_COMPOSE_DIR=%s bash demo/prestart-check.sh %s %s\n' "$COMPOSE_DIR" "$ENV_FILE" "${GOOD_TRIPLETS[*]}"; printf '%s\nexit %d\n' "$out" "$rc"; } > "$EVIDENCE/prestart-check.txt"
if [ "$rc" -eq 0 ]; then pass "S4 the pre-start check accepts the governed env file and the five replicas"; else fail "S4 the pre-start check does not accept (exit $rc): $( { printf '%s\n' "$out" | grep REFUSED | head -3; printf '%s\n' "$out" | tail -1; } | tr '\n' ' ' | head -c 500)"; fi
bare=(dt-alice 127.0.0.1:8181 detune_stack dt-bob 127.0.0.1:8182 detune_stack dt-carol 127.0.0.1:8183 detune_island dt-jo 127.0.0.1:8184 detune_stack dt-xavier 8185 detune_stack)
out="$(prestart "${bare[@]}")"; rc=$?
printf '%s\nexit %d\n' "$out" "$rc" > "$EVIDENCE/prestart-refuse-bare-port.txt"
if [ "$rc" -eq 1 ] && grep -q 'REFUSED' <<< "$out"; then pass "S5 the pre-start check refuses dt-xavier on a bare port 8185 (exit $rc)"; else fail "S5 the pre-start check does not refuse dt-xavier on a bare port (exit $rc): $(printf '%s' "$out" | tail -2 | tr '\n' ' ')"; fi
stacked=(dt-alice 127.0.0.1:8181 detune_stack dt-bob 127.0.0.1:8182 detune_stack dt-carol 127.0.0.1:8183 detune_stack dt-jo 127.0.0.1:8184 detune_stack dt-xavier 127.0.0.1:8185 detune_stack)
out="$(prestart "${stacked[@]}")"; rc=$?
printf '%s\nexit %d\n' "$out" "$rc" > "$EVIDENCE/prestart-refuse-carol-stack.txt"
GUARD_MID="$(guard_state)"
if [ "$rc" -eq 1 ] && grep -q 'REFUSED' <<< "$out" && [ "$GUARD_MID" = "$GUARD_BEFORE" ]; then pass "S6 the pre-start check refuses dt-carol on detune_stack (exit $rc), and nothing was started"; else fail "S6 the pre-start check exit $rc on dt-carol on detune_stack; machine unchanged: $([ "$GUARD_MID" = "$GUARD_BEFORE" ] && echo yes || echo no)"; fi

# ---------------------------------------------------------------------------
# RUN: the scenario, with the editor lanes sampled beside it
# ---------------------------------------------------------------------------

sampler() {
    while :; do
        printf '# %s\n%s\n%s\n' "$(now_ms)" "$(editor_started)" "$(editor_peers_once 2>&1)"
        printf 'editor-bootnode-detune %s\n' "$(curl -fsS --max-time 5 http://127.0.0.1:7000/session/detune/peers 2>&1 | jq -c '[.peers[].id]' 2>&1)"
        sleep 3
    done
}
SAMPLES="$EVIDENCE/editor-during.txt"
sampler > "$SAMPLES" 2>&1 &
SAMPLER_PID=$!
SCEN="$LOGDIR/scenario.out"
SCEN_START="$(now_ms)"
if [ -n "${TESTBIN:-}" ] && [ -x "${TESTBIN:-}" ] && [ -n "$IMAGE_ID" ]; then
    (cd "$ROOT" && env DT15_STACK="$S" DT15_ENV_FILE="$ENV_FILE" DT15_OPDIR="$OPDIR" DT15_KEYDIR="$KEYDIR" \
        DT15_EVIDENCE="$EVIDENCE" DT15_GOV_MINT="$GOV_MINT_BIN" DT15_GOV_SUBMIT="$GOV_SUBMIT_BIN" DT15_WRITER_BIN="$WRITERBIN" \
        DT15_IMAGE_ID="$IMAGE_ID" DT15_IMAGE_REF="$IMAGE_REF" DT15_CAROL_NETWORK="$CAROL_NETWORK" DT15_GOVERNED="$GOVERNED" \
        DT15_SEED_ALICE="$SEED_ALICE" DT15_SEED_BOB="$SEED_BOB" DT15_SEED_CAROL="$SEED_CAROL" \
        DT15_SEED_JO="$SEED_JO" DT15_SEED_XAVIER="$SEED_XAVIER" \
        "$TESTBIN" --ignored --exact dt15_governed_stack --nocapture --test-threads=1) > "$SCEN" 2>&1
    scen_rc=$?
else
    printf 'the scenario was not run: no test binary or no image\n' > "$SCEN"
    scen_rc=99
fi
SCEN_SECONDS=$(( ($(now_ms) - SCEN_START) / 1000 ))
kill "$SAMPLER_PID" 2>/dev/null; wait "$SAMPLER_PID" 2>/dev/null; SAMPLER_PID=
grep -E '^DT\.15 (CASE|CHECK|REPORT|SCENARIO)' "$SCEN" | cut -c1-900 | sed 's/^/  /'
harness="$(grep -c 'DT.15 HARNESS ERROR' "$SCEN")"
if [ "$harness" -eq 0 ]; then pass "RUN no harness error"; else fail "RUN $harness harness error(s): $(grep -m2 'DT.15 HARNESS ERROR' "$SCEN" | tr '\n' ' ' | head -c 500)"; fi
for case in KEYS R1 MAIN END; do
    n="${CASE_CHECKS[$case]}"
    total="$(grep -cE "^DT\.15 CHECK $case " "$SCEN")"
    passing="$(grep -cE "^DT\.15 CHECK $case [^ ]+ PASS" "$SCEN")"
    if [ "$total" = "$n" ] && [ "$passing" = "$n" ]; then pass "RUN $case $passing of $n checks PASS"
    else fail "RUN $case $passing of $total printed checks PASS; $n registered"; fi
done
if [ "$scen_rc" -eq 0 ] && grep -q '^running 1 test$' "$SCEN" && grep -q '^test dt15_governed_stack \.\.\. ' "$SCEN" && grep -q '^test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;' "$SCEN" && grep -q '^DT.15 SCENARIO: PASS' "$SCEN"; then
    pass "RUN the scenario exits 0"
else fail "RUN the scenario exits $scen_rc: $(grep -E '^(test |DT.15 SCENARIO)' "$SCEN" | tr '\n' ' ' | head -c 300)"; fi

# ---------------------------------------------------------------------------
# T: the machine as it was; the run's seeds scanned for, then removed
# ---------------------------------------------------------------------------

left=''
for c in "${DT_CONTAINERS[@]}"; do docker container inspect "$c" >/dev/null 2>&1 && left="$left $c"; done
for n in detune_stack detune_island; do docker network inspect "$n" >/dev/null 2>&1 && left="$left network:$n"; done
if [ -z "$left" ]; then pass "T1 no dt-* container and no detune network after the run"; else fail "T1 left after the run:$left"; fi
started_bad="$(grep -E ' started_at=' "$SAMPLES" | sort -u | grep -vxF -f <(printf '%s\n' "$EDITOR_BEFORE_STARTED") | head -3)"
nsamples="$(grep -c '^# [0-9]' "$SAMPLES")"
now_started="$(editor_started)"
# At least one sample, and at least one per 10 s of the scenario.
want_samples=$(( 1 + SCEN_SECONDS / 10 ))
if [ -z "$started_bad" ] && [ "$now_started" = "$EDITOR_BEFORE_STARTED" ] && [ "$nsamples" -ge "$want_samples" ]; then
    pass "T2 alice, bob, bootnode and relay keep their StartedAt ($nsamples samples over the scenario's $SCEN_SECONDS s, at least $want_samples; and after)"
else fail "T2 the editor lanes' StartedAt: moved [$started_bad], after [$([ "$now_started" = "$EDITOR_BEFORE_STARTED" ] && echo same || echo changed)], $nsamples samples over $SCEN_SECONDS s (at least $want_samples)"; fi
leak="$(grep -vE '^# [0-9]|started_at=' "$SAMPLES" | grep -vE '^editor-bootnode-detune \[\]$' | grep -E 'dt-|detune|[0-9a-f]{64}' | head -3)"
if [ -z "$leak" ]; then pass "T3 no sample of the editor lanes names a demo replica, session or principal"; else fail "T3 the editor lanes saw the demo: $(printf '%s' "$leak" | tr '\n' ' ' | head -c 400)"; fi
t0="$(now_ms)" same=0 reads=0 cur=''
while :; do
    cur="$(editor_peers_once)"; reads=$((reads + 1))
    if [ "$cur" = "$EDITOR_BEFORE_PEERS" ]; then same=$((same + 1)); else same=0; fi
    [ "$same" -ge "$MATCH_READS" ] && break
    [ $(( $(now_ms) - t0 )) -lt "$EDITOR_SETTLE_MS" ] || break
    sleep 1
done
printf '%s\n' "$cur" > "$EVIDENCE/editor-after.txt"
if [ "$same" -ge "$MATCH_READS" ] && [ -z "$(leaks_in "$cur")" ]; then pass "T4 the editor lanes show their before peer counts ($reads reads)"
else fail "T4 the editor lanes' peer counts are not back to before within $EDITOR_SETTLE_MS ms: $(diff <(printf '%s\n' "$EDITOR_BEFORE_PEERS") <(printf '%s\n' "$cur") | tr '\n' ' ' | head -c 400)"; fi
if [ "$(image_ids)" = "$IMAGES_AFTER_BUILD" ]; then pass "T5 no image was built or removed during the run"; else fail "T5 the image ids changed during the run"; fi
# The seeds: none in the run's own output and evidence, the three repositories or the vault.
# One pass, the six seeds as patterns read from the key directory, never written elsewhere.
nseeds="$(find "$KEYDIR" -maxdepth 1 -name '*.seed' -type f 2>/dev/null | wc -l)"
seed_hits=''
if [ "$nseeds" -gt 0 ]; then
    seed_hits="$(grep -rIliF -f <(cat "$KEYDIR"/*.seed) "$LOGDIR" "$ROOT" "$ARACHNE" "$TS" "$VAULT" \
        --exclude-dir=target --exclude-dir=node_modules --exclude-dir=.git --exclude-dir=dist 2>/dev/null | head -5 | tr '\n' ' ')"
fi
if [ "$nseeds" -eq 6 ] && [ -z "$seed_hits" ]; then pass "T6 none of the 6 seeds appears in the run's output and evidence, the three repositories or the vault"
else fail "T6 seeds found or missing ($nseeds of 6 seed files):$seed_hits"; fi
cleanup_keys
if [ ! -e "$KEYDIR" ] && [ "$(stat -c '%a %u' "$OPDIR")" = "700 $(id -u)" ]; then pass "T7 the run's key directory is removed; $OPDIR stays mode 700"
else fail "T7 $KEYDIR still exists or $OPDIR changed mode"; fi
for p in 8081 8082; do
    if curl -fsS --max-time 5 "http://127.0.0.1:$p/api/health" >/dev/null; then pass "T8 127.0.0.1:$p answers /api/health"; else fail "T8 127.0.0.1:$p does not answer /api/health"; fi
done

# ---------------------------------------------------------------------------
# REG (full)
# ---------------------------------------------------------------------------

if [ "$MODE" = full ]; then
    out="$LOGDIR/dt16_oracle.out"
    # A2: ED.10's and ED.16a's network tests read the Detune pair's descriptors, not the default ../arachne-model-plane.
    ED10_DESCRIPTOR="$ARACHNE/examples/umlclass.metamodel.json" ED16A_DESCRIPTOR="$ARACHNE/examples/notation.metamodel.json" DT16_ROOT="$ROOT" DT16_LOGDIR="$LOGDIR/dt16" DT16_SCRATCH="$WORK/dt16" "$ROOT/tests/dt16/oracle.sh" > "$out" 2>&1
    line="$(tail -1 "$out")"
    if [ "$line" = "DT.16 ORACLE: PASS" ]; then pass "REG tests/dt16/oracle.sh in full (DT.16; DT.03; DT.14 in full with DT.21 in full and moirai-interp's network suite; moirai-crdt; json-editor-detune tsc, oxlint, unit and e2e)"
    else fail "REG tests/dt16/oracle.sh: ${line:-no verdict}"; fi
    for o in dt01a dt01; do
        out="$LOGDIR/${o}_oracle.out"
        if [ "$o" = dt01a ]; then (cd "$TS" && DT01A_SCRATCH="$WORK/dt01a" bash e2e/dt01a/oracle.sh) > "$out" 2>&1
        else (cd "$TS" && DT01_SCRATCH="$WORK/dt01" bash e2e/dt01/oracle.sh) > "$out" 2>&1; fi
        rc=$?
        if [ "$rc" -eq 0 ]; then pass "REG e2e/$o/oracle.sh exits 0 ($(tail -1 "$out"))"; else fail "REG e2e/$o/oracle.sh exits $rc ($(tail -1 "$out"))"; fi
    done
fi

report "DISK after: $(df -B1 --output=avail /volatile | tail -1) bytes free on /volatile"
(cd "$EVIDENCE" && find . -type f -print0 | sort -z | xargs -0 sha256sum) > "$LOGDIR/EVIDENCE.SHA256SUMS" 2>/dev/null
if [ "$FAILS" -eq 0 ]; then echo "DT.15 ORACLE: PASS ($CHECKS checks)"; exit 0; fi
echo "DT.15 ORACLE: FAIL ($FAILS of $CHECKS checks failed; logs in $LOGDIR)"
exit 1
