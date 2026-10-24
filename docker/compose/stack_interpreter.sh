#!/usr/bin/env bash
#
# Lifecycle for the split rig: one infrastructure stack, N replica stacks, each
# started and stopped on its own.
#
# `rig.sh` next door starts the measurement rig, which is one Compose project
# and therefore one lifecycle: every replica goes up and comes down with the
# bootnode. That is right for a measured run and wrong for a demonstration,
# where the interesting moment is a replica leaving and rejoining a session
# that never stopped. So this starts the infrastructure as one project and each
# replica as a project of its own, and the only thing that needs arranging for
# that to work is the network — separate projects do not share one, so this
# creates the bridge itself and both YAML files declare it `external`.

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MOIRAI_ROOT="$(cd "$HERE/../.." && pwd)"

INFRA_FILE="$HERE/infra.yml"
REPLICA_FILE="$HERE/replica.yml"
# Added to replica.yml only for a governed `up`: the session's governance, and
# the replica's seed file mounted read-only.
REPLICA_GOV_FILE="$HERE/replica-governed.yml"
REPLICA_SEED_FILE="$HERE/replica-seed.yml"

# A worktree checkout carries its branch in the directory name
# (moirai-model-plane), and `rig.sh` builds `moirai-json-crdt-model-plane:test`
# from it. Same rule here, so both entry points reach for the same image.
_suffix="${MOIRAI_ROOT##*/moirai}"
IMAGE="${MOIRAI_IMAGE:-moirai-json-crdt${_suffix:-}:test}"

# What `build` needs, and only `build`. The image copies `moirai/` and
# `arachne/generated/json_crdt/`, so the context is the directory holding both
# checkouts rather than either one of them, and the two directory names are
# passed in as build args because a worktree carries its branch in its name.
# `rig.sh` reaches the same conclusion by the same route; this arrives there on
# its own, so that a stack can be built without the measurement rig's script
# being present or correct.
BUILD_CONTEXT="$(cd "$MOIRAI_ROOT/.." && pwd)"
if [ -z "${ARACHNE_ROOT:-}" ] && [ -d "$BUILD_CONTEXT/arachne$_suffix" ]; then
    ARACHNE_ROOT="$BUILD_CONTEXT/arachne$_suffix"
fi
ARACHNE_ROOT="${ARACHNE_ROOT:-$BUILD_CONTEXT/arachne}"
DOCKERFILE="$MOIRAI_ROOT/docker/e2e/Dockerfile"
GENERATED_CRATE="$ARACHNE_ROOT/generated/json_crdt"
ECORE="$ARACHNE_ROOT/examples/json.ecore"
FORCE_REBUILD=0

# The governed Detune demo's image pin (json-editor-detune demo/detune-governed.env
# reads it, demo/prestart-check.sh checks the tag against it). Written by
# `build` only, right after it tags the demo image, and never from the tag
# itself: a tag moved any other way (a `docker tag`, a `docker build -t` by
# hand, `rig.sh build`) no longer matches the pin and the pre-start check
# refuses it. Three lines: DETUNE_IMAGE_ID=sha256:<id>,
# DETUNE_MOIRAI_COMMIT=<commit>, DETUNE_ARACHNE_COMMIT=<commit>.
DETUNE_DEMO_IMAGE=moirai-json-crdt-detune:test
DETUNE_IMAGE_PIN_DEFAULT="${HOME:-}/.local/state/detune-demo/image.pin"

NETWORK="${MOIRAI_STACK_NETWORK:-moirai_stack}"
INFRA_PROJECT="${MOIRAI_INFRA_PROJECT:-moirai-infra}"
SESSION_ID="${SESSION_ID:-stack}"
BOOTNODE_HTTP_PORT="${BOOTNODE_HTTP_PORT:-7000}"

# The transport, resolved as the binary resolves it (moirai-network's
# transport_config.rs): MOIRAI_TRANSPORT `tcp` or `zenoh`, unset or empty the
# binary's default, which BINARY_DEFAULT_TRANSPORT mirrors. The stack follows
# the binary, and then states the transport it resolved in every replica it
# starts, never leaving it to the image's default.
#   tcp    infra.yml (bootnode, relay) and replica.yml
#   zenoh  infra-router.yml (one router) and replica.yml + replica-zenoh.yml
BINARY_DEFAULT_TRANSPORT=zenoh
TRANSPORT="${MOIRAI_TRANSPORT:-$BINARY_DEFAULT_TRANSPORT}"
INFRA_ROUTER_FILE="$HERE/infra-router.yml"
REPLICA_ZENOH_FILE="$HERE/replica-zenoh.yml"
ROUTER_NAME="${MOIRAI_ROUTER_NAME:-router}"

die() {
    printf '\nstack: %s\n' "$1" >&2
    shift
    for line in "$@"; do printf '      %s\n' "$line" >&2; done
    printf '\n' >&2
    exit 1
}
say() { printf 'stack: %s\n' "$1"; }

usage() {
    cat <<'EOF'
stack_interpreter.sh — the Moirai session as an infrastructure stack plus
                       independently started and stopped replica stacks.

The name is the script's own binary default: a replica it starts is the
interpreted `model_node` unless `--bin network_node` says otherwise.

Usage:  ./stack_interpreter.sh COMMAND [options]

  infra up [options]          bootnode and relay under TCP, one router under
                              Zenoh (and optionally a dashboard)
  infra down [--keep-network] stop them; remove the bridge if nothing is on it
  build [--rebuild]           build the replica image the rest of this runs on
  up NAME --port N [options]  start one replica, published on host port N
  down NAME                   stop and remove that replica, nothing else
  restart NAME --port N       down then up, which is the leave/rejoin story
  ls                          what is up, and what the directory sees
  logs NAME|infra [-f]        logs of one replica, or of the infrastructure
  urls                        the reachable URLs
  down-all                    every replica, then the infrastructure
  config infra [options]      print, as JSON, the Compose configuration that
  config up NAME --port N ... `infra up` or `up` with the same arguments and
                              environment would use; starts, creates and
                              changes nothing

The transport: MOIRAI_TRANSPORT=tcp or zenoh; unset or empty, the binary's
default. Under TCP the infrastructure is a bootnode and a relay (infra.yml)
and every replica registers with the bootnode (replica.yml). Under Zenoh it
is one router, MOIRAI_ROUTER_NAME (default router), on the session bridge
with the alias `router` and no published port (infra-router.yml); every
replica is told ZENOH_ROUTER=tcp/router:7447 and has no BOOTNODE_URL
(replica-zenoh.yml), and is a peer unless ZENOH_MODE=client is set for its
`up`. Every replica's environment states MOIRAI_TRANSPORT.

Options for `build`:
      --rebuild          rebuild even if the image already exists
      --image NAME       tag to build (default: $MOIRAI_IMAGE, else
                         moirai-json-crdt<worktree suffix>:test)

  The image is the same one `rig.sh build` produces — same Dockerfile, same
  context, same build args, same default tag — so the measurement rig runs on
  an image built here and this stack runs on one built there. Nothing is
  delegated to `rig.sh`, so neither script needs the other to be present.

  The generated crate at arachne/generated/json_crdt/ is tracked in git and is
  normally already there. This builds from whatever is on disk, and generates
  it only when it is genuinely absent; it never overwrites a crate that exists.
  To regenerate one deliberately, that is `rig.sh generate --force`.

  Building the governed Detune demo's image (moirai-json-crdt-detune:test)
  records its pin, the id just built and the two commits it is labelled with,
  in $DETUNE_IMAGE_PIN_FILE, else ~/.local/state/detune-demo/image.pin. So
  does building any tag while DETUNE_IMAGE_PIN_FILE is set. "already built"
  writes no pin.

Options for `infra up`:
      --dashboard        also start the dashboard (host port 8090)
      --no-relay         no relay at all: the bootnode advertises none (TCP
                         only; a Zenoh infrastructure has no relay)
      --image NAME       replica image tag (default: $MOIRAI_IMAGE, else
                         moirai-json-crdt<worktree suffix>:test)

Options for `up`:
  -p, --port N           host port for this replica's HTTP API (required)
      --bin BINARY       model_node (interpreted, the default) or network_node
                         (generated from one metamodel)
      --bare             start it holding no metamodel descriptor at all, so a
                         model it joins by id can only be described by the
                         descriptor that arrives inside the log
      --log-id HEX       the replica's default log (32 hex); every replica of a
                         session must agree
      --image NAME       replica image tag
      --seed-file PATH   a governed replica's key: a seed file as
                         `gov-mint keygen` writes it, mounted read-only into
                         this replica alone (MOIRAI_GOV_SEED_FILE inside it);
                         the seed never enters its environment or command

  A governed replica takes its governance from two files named in the
  environment, both public: GOV_GENESIS_FILE (one signed operation, as
  `gov-mint genesis` writes it) and GOV_OPS_FILE (a JSON array, as
  `gov-mint chain` prints it; optional). With neither, nor --seed-file, the
  replica is ungoverned exactly as before.

Everything takes SESSION_ID from the environment (default: stack), so a second
session is `SESSION_ID=other stack_interpreter.sh ...` throughout.

Which file to use for what:
  docker-compose.yml   the measurement rig, one project, driven by rig.sh and
                       by experiments/. Untouched by this script.
  infra.yml            bootnode, relay, dashboard — the part that outlives a
                       replica, under TCP.
  infra-router.yml     the router and the dashboard, the same part under Zenoh.
  replica.yml          exactly one replica, instantiated once per replica.
  replica-zenoh.yml    added to replica.yml for a replica on Zenoh.

Examples:
  ./stack_interpreter.sh infra up --dashboard
  ./stack_interpreter.sh up alice --port 8081
  ./stack_interpreter.sh up bob   --port 8082
  ./stack_interpreter.sh ls
  ./stack_interpreter.sh down bob          # alice keeps serving
  ./stack_interpreter.sh up bob --port 8082  # rejoins and converges
  ./stack_interpreter.sh down-all
EOF
}

# --------------------------------------------------------------------------
# Preflight and the shared bridge.
# --------------------------------------------------------------------------

preflight_docker() {
    command -v docker >/dev/null 2>&1 || die "docker is not on PATH."
    docker info >/dev/null 2>&1 || die \
        "the Docker daemon is not reachable." \
        "If you were added to the 'docker' group in this session, try: sg docker -c \"$0 ...\""
    docker compose version >/dev/null 2>&1 \
        || die "the 'docker compose' plugin is not available (v2 or newer is required)."
}

preflight() {
    preflight_docker
    [ -f "$INFRA_FILE" ] || die "infra.yml not found at $INFRA_FILE"
    [ -f "$REPLICA_FILE" ] || die "replica.yml not found at $REPLICA_FILE"
    check_transport
}

# The transport resolved at the top, and the files and variables it needs.
check_transport() {
    case "$TRANSPORT" in
        tcp) ;;
        zenoh)
            [ -f "$INFRA_ROUTER_FILE" ] || die "infra-router.yml not found at $INFRA_ROUTER_FILE"
            [ -f "$REPLICA_ZENOH_FILE" ] || die "replica-zenoh.yml not found at $REPLICA_ZENOH_FILE"
            case "${ZENOH_MODE:-}" in
                ''|peer|client) ;;
                *) die "ZENOH_MODE takes peer or client, got '${ZENOH_MODE}'" ;;
            esac
            ;;
        *) die "MOIRAI_TRANSPORT takes tcp or zenoh, got '$TRANSPORT'" ;;
    esac
}

require_image() {
    image_exists || die \
        "the replica image '$IMAGE' does not exist." \
        "Build it here:" \
        "    $HERE/$(basename "$0") build" \
        "or pass --image / set MOIRAI_IMAGE to one you have."
    say_image
}

# The one thing separate projects cannot arrange between themselves. Created
# here rather than by either compose file, because whichever project created it
# would also destroy it, and then stopping the infrastructure would take every
# replica's network with it.
ensure_network() {
    if ! docker network inspect "$NETWORK" >/dev/null 2>&1; then
        say "creating the session bridge '$NETWORK'"
        docker network create --driver bridge "$NETWORK" >/dev/null || die \
            "could not create the network '$NETWORK'." \
            "If this says the address pools are exhausted, that is Docker's" \
            "default pool and not a regression: 'docker network prune' and retry."
    fi
}

network_members() {
    docker network inspect "$NETWORK" \
        --format '{{range .Containers}}{{.Name}} {{end}}' 2>/dev/null || true
}

remove_network_if_empty() {
    docker network inspect "$NETWORK" >/dev/null 2>&1 || return 0
    local members
    members="$(network_members)"
    members="$(printf '%s' "$members" | tr -s ' ' | sed 's/^ *//;s/ *$//')"
    if [ -n "$members" ]; then
        say "leaving '$NETWORK' in place: still attached — $members"
        return 0
    fi
    docker network rm "$NETWORK" >/dev/null && say "removed the session bridge '$NETWORK'"
}

# --------------------------------------------------------------------------
# The image.
#
# Cam ran a rig one commit stale without being told, so every path that starts
# a container says which image it is and how old it is, in one line.
# --------------------------------------------------------------------------

image_exists() { docker image inspect "$IMAGE" >/dev/null 2>&1; }

human_age() {
    local secs=$1
    if   [ "$secs" -lt 90 ];     then printf '%ds' "$secs"
    elif [ "$secs" -lt 5400 ];   then printf '%dmin' "$((secs / 60))"
    elif [ "$secs" -lt 172800 ]; then printf '%dh' "$((secs / 3600))"
    else                              printf '%dd' "$((secs / 86400))"
    fi
}

say_image() {
    local created epoch id
    created="$(docker image inspect -f '{{.Created}}' "$IMAGE" 2>/dev/null)" || {
        say "image $IMAGE (age unknown)"
        return
    }
    id="$(docker image inspect -f '{{.Id}}' "$IMAGE" 2>/dev/null | cut -c8-19)"
    if epoch="$(date -d "$created" +%s 2>/dev/null)" && [ -n "$epoch" ]; then
        say "image $IMAGE ($id) built $(human_age "$(( $(date +%s) - epoch ))") ago"
    else
        say "image $IMAGE ($id) built $created"
    fi
}

preflight_context() {
    [ -f "$DOCKERFILE" ] || die \
        "the replica Dockerfile was not found at $DOCKERFILE" \
        "This script builds from the moirai checkout it lives in; if that path" \
        "is wrong, the checkout is not laid out the way the image expects."

    [ -d "$ARACHNE_ROOT" ] || die \
        "the arachne checkout was not found at $ARACHNE_ROOT" \
        "The image copies from both checkouts, so they must sit side by side" \
        "under one directory, which is then the build context:" \
        "    $BUILD_CONTEXT/$(basename "$MOIRAI_ROOT")/" \
        "    $BUILD_CONTEXT/arachne$_suffix/   (or .../arachne/)" \
        "Set ARACHNE_ROOT to point somewhere else."

    [ -d "$ARACHNE_ROOT/examples" ] || die \
        "$ARACHNE_ROOT has no examples/ directory." \
        "The image copies it in as the metamodel descriptors a replica serves," \
        "so this is either not an arachne checkout or not a complete one."
}

# The generated crate is tracked in git, which makes writing over it a
# destructive act rather than a cache refresh. So this generates it only when
# it is genuinely absent, and has no flag that would overwrite one that is
# there — deliberately narrower than `rig.sh`, which has --regenerate and
# guards it with --allow-dirty. A stack has no reason to want that, and the
# safety is then structural rather than a matter of not typing the flag.
crate_is_present() {
    [ -f "$GENERATED_CRATE/Cargo.toml" ] && [ -f "$GENERATED_CRATE/src/lib.rs" ]
}

ensure_crate() {
    if crate_is_present; then
        if git -C "$ARACHNE_ROOT" rev-parse --git-dir >/dev/null 2>&1 \
            && [ -n "$(git -C "$ARACHNE_ROOT" status --porcelain -- generated/json_crdt 2>/dev/null)" ]; then
            say "generated crate at $GENERATED_CRATE has uncommitted changes; building from them as they are"
        fi
        return
    fi

    command -v cargo >/dev/null 2>&1 || die \
        "the generated CRDT crate is missing and cargo is not on PATH." \
        "Expected it at $GENERATED_CRATE — it is tracked in git, so a checkout" \
        "normally has it. Either restore it, or install cargo so it can be" \
        "generated from $ECORE."
    [ -f "$ECORE" ] || die \
        "the generated CRDT crate is missing and so is the metamodel it comes from." \
        "Looked for the crate at $GENERATED_CRATE and the source at $ECORE."

    say "generated crate is absent; generating it into $GENERATED_CRATE"
    ( cd "$ARACHNE_ROOT" \
        && cargo run -q -p arachne-cli -- generate examples/json.ecore \
            -o generated/json_crdt -p json-crdt ) \
        || die "generating the CRDT crate failed; see the cargo output above."
    crate_is_present || die \
        "the generator reported success but $GENERATED_CRATE still looks incomplete."
}

# The commit a checkout is at, for the image's labels; `unknown` outside git.
# A checkout with uncommitted changes is said so: the labels then name a commit
# the image was not built from exactly, and the source manifest the image
# carries is what tells the two apart.
commit_of() {
    local root=$1 commit
    commit="$(git -C "$root" rev-parse HEAD 2>/dev/null)" || commit=unknown
    if [ "$commit" != unknown ] && [ -n "$(git -C "$root" status --porcelain 2>/dev/null)" ]; then
        say "$root has uncommitted changes; the image is built from them, labelled $commit" >&2
    fi
    printf '%s' "$commit"
}

# Record the pin of the image just built: its id (as `docker build` reported
# it) and the two commits it is labelled with. Written whole to a temporary file
# beside the pin and moved over it, so a reader never sees half a pin.
write_pin() { # id moirai-commit arachne-commit
    local pin="${DETUNE_IMAGE_PIN_FILE:-}" tmp
    if [ -z "$pin" ]; then
        [ "$IMAGE" = "$DETUNE_DEMO_IMAGE" ] || return 0
        pin="$DETUNE_IMAGE_PIN_DEFAULT"
    fi
    mkdir -p "$(dirname "$pin")" || die "cannot create the directory of the image pin $pin"
    tmp="$(mktemp "$pin.XXXXXX")" || die "cannot write the image pin $pin"
    printf 'DETUNE_IMAGE_ID=%s\nDETUNE_MOIRAI_COMMIT=%s\nDETUNE_ARACHNE_COMMIT=%s\n' "$1" "$2" "$3" > "$tmp" \
        && chmod 0644 "$tmp" && mv -f "$tmp" "$pin" \
        || { rm -f "$tmp"; die "cannot write the image pin $pin"; }
    say "pinned $IMAGE as $1 in $pin"
}

build_image() {
    local moirai_commit arachne_commit iidfile id
    moirai_commit="$(commit_of "$MOIRAI_ROOT")"
    arachne_commit="$(commit_of "$ARACHNE_ROOT")"
    say "building $IMAGE from $BUILD_CONTEXT (the context holds both checkouts)"
    say "labels: moirai $moirai_commit, arachne $arachne_commit"
    iidfile="$(mktemp)" || die "cannot create a temporary file for the image id"
    docker build \
        -f "$DOCKERFILE" \
        --iidfile "$iidfile" \
        -t "$IMAGE" \
        --label "org.cea-crdt.moirai.commit=$moirai_commit" \
        --label "org.cea-crdt.arachne.commit=$arachne_commit" \
        --build-arg MOIRAI_DIR="$(basename "$MOIRAI_ROOT")" \
        --build-arg ARACHNE_DIR="$(basename "$ARACHNE_ROOT")" \
        "$BUILD_CONTEXT" \
        || { rm -f "$iidfile"; die "the image build failed; see the docker output above."; }
    id="$(cat "$iidfile")"
    rm -f "$iidfile"
    [ -n "$id" ] || die "docker build reported no image id for $IMAGE"
    write_pin "$id" "$moirai_commit" "$arachne_commit"
}

cmd_build() {
    while [ $# -gt 0 ]; do
        case "$1" in
            --rebuild) FORCE_REBUILD=1 ;;
            --image) IMAGE="$2"; shift ;;
            -h|--help) usage; exit 0 ;;
            *) die "unknown option for 'build': $1" ;;
        esac
        shift
    done
    preflight_docker
    preflight_context
    if [ "$FORCE_REBUILD" -eq 0 ] && image_exists; then
        say_image
        say "already built (pass --rebuild to build it again)"
        return
    fi
    ensure_crate
    build_image
    say_image
}

# --------------------------------------------------------------------------
# Compose invocations. Every variable the two files read is passed explicitly,
# so the behaviour does not depend on what happens to be exported.
# --------------------------------------------------------------------------

infra_compose() {
    local file="$INFRA_FILE"
    [ "$TRANSPORT" = zenoh ] && file="$INFRA_ROUTER_FILE"
    MOIRAI_IMAGE="$IMAGE" \
    MOIRAI_INFRA_PROJECT="$INFRA_PROJECT" \
    MOIRAI_STACK_NETWORK="$NETWORK" \
    MOIRAI_ROUTER_NAME="$ROUTER_NAME" \
    BOOTNODE_HTTP_PORT="$BOOTNODE_HTTP_PORT" \
    docker compose -f "$file" "$@"
}

replica_project() { printf 'moirai-replica-%s' "$1"; }

# A governed `up` (set by prepare_governance): the public governance, read
# from its files, and the absolute path of the seed file to mount. The seed
# file is never read here; model_node reads it inside the container.
GOVERNED=
GOV_GENESIS=
GOV_OPS=
SEED_PATH=

prepare_governance() {
    local seed=$1
    if [ -z "${GOV_GENESIS_FILE:-}" ]; then
        [ -z "${GOV_OPS_FILE:-}" ] || die "GOV_OPS_FILE is set without GOV_GENESIS_FILE."
        [ -z "$seed" ] || die "--seed-file is for a governed replica: set GOV_GENESIS_FILE too."
        return 0
    fi
    [ -f "$GOV_GENESIS_FILE" ] && [ -r "$GOV_GENESIS_FILE" ] \
        || die "GOV_GENESIS_FILE '$GOV_GENESIS_FILE' is not a readable file."
    GOV_GENESIS="$(cat "$GOV_GENESIS_FILE")"
    [ -n "$GOV_GENESIS" ] || die "GOV_GENESIS_FILE '$GOV_GENESIS_FILE' is empty."
    if [ -n "${GOV_OPS_FILE:-}" ]; then
        [ -f "$GOV_OPS_FILE" ] && [ -r "$GOV_OPS_FILE" ] \
            || die "GOV_OPS_FILE '$GOV_OPS_FILE' is not a readable file."
        GOV_OPS="$(cat "$GOV_OPS_FILE")"
    fi
    GOVERNED=1
    if [ -n "$seed" ]; then
        [ -f "$seed" ] && [ -r "$seed" ] || die "--seed-file '$seed' is not a readable file."
        # Compose resolves a relative bind source against the compose file's
        # directory, so the mount is always given an absolute path.
        SEED_PATH="$(cd "$(dirname "$seed")" && pwd)/$(basename "$seed")"
    fi
}

# The compose files of one replica: replica.yml, the Zenoh override under
# Zenoh, then for a governed `up` the governance override and, when it has
# one, the seed-file override.
replica_files() {
    printf '%s\n' -f "$REPLICA_FILE"
    if [ "$TRANSPORT" = zenoh ]; then printf '%s\n' -f "$REPLICA_ZENOH_FILE"; fi
    if [ -n "$GOVERNED" ]; then printf '%s\n' -f "$REPLICA_GOV_FILE"; fi
    if [ -n "$SEED_PATH" ]; then printf '%s\n' -f "$REPLICA_SEED_FILE"; fi
}

replica_compose() {
    local name=$1 port=$2 files
    shift 2
    mapfile -t files < <(replica_files)
    REPLICA_NAME="$name" \
    REPLICA_PROJECT="$(replica_project "$name")" \
    REPLICA_HTTP_PORT="$port" \
    REPLICA_BIN="${REPLICA_BIN:-model_node}" \
    MOIRAI_IMAGE="$IMAGE" \
    MOIRAI_STACK_NETWORK="$NETWORK" \
    SESSION_ID="$SESSION_ID" \
    LOG_ID="${LOG_ID:-1a7e9be511a7e9be511a7e9be511a7e9}" \
    METAMODEL_DIR="${METAMODEL_DIR-/metamodels}" \
    GOV_GENESIS="$GOV_GENESIS" \
    GOV_OPS="$GOV_OPS" \
    REPLICA_SEED_PATH="$SEED_PATH" \
    ZENOH_MODE="${ZENOH_MODE:-peer}" \
    docker compose "${files[@]}" "$@"
}

wait_healthy() {
    local container=$1 secs=${2:-120} deadline
    deadline=$(( $(date +%s) + secs ))
    while :; do
        case "$(docker inspect -f '{{.State.Health.Status}}' "$container" 2>/dev/null)" in
            healthy) return 0 ;;
            '') ;;
        esac
        [ "$(date +%s)" -lt "$deadline" ] || return 1
        sleep 1
    done
}

# --------------------------------------------------------------------------
# infra
# --------------------------------------------------------------------------

# The options of `infra up` (and `config infra`), into INFRA_PROFILES.
INFRA_PROFILES=()
parse_infra_up() {
    while [ $# -gt 0 ]; do
        case "$1" in
            --dashboard) INFRA_PROFILES+=(--profile dashboard) ;;
            --no-relay)
                [ "$TRANSPORT" = tcp ] || die "--no-relay is for the TCP infrastructure; under Zenoh there is no relay."
                export RELAY_ADDR=""
                ;;
            --image) IMAGE="$2"; shift ;;
            -h|--help) usage; exit 0 ;;
            *) die "unknown option for 'infra up': $1" ;;
        esac
        shift
    done
}

cmd_infra_up() {
    parse_infra_up "$@"
    preflight
    require_image
    ensure_network
    say "starting the infrastructure (project $INFRA_PROJECT, image $IMAGE, transport $TRANSPORT)"
    infra_compose "${INFRA_PROFILES[@]}" up -d
    if [ "$TRANSPORT" = zenoh ]; then
        wait_healthy "$ROUTER_NAME" \
            || die "the router never became ready; try: $0 logs infra"
    else
        wait_healthy "${MOIRAI_BOOTNODE_NAME:-bootnode}" \
            || die "the bootnode never became healthy; try: $0 logs infra"
        if [ "${RELAY_ADDR-relay:7100}" != "" ]; then
            wait_healthy "${MOIRAI_RELAY_NAME:-relay}" \
                || die "the relay never became healthy; try: $0 logs infra"
        fi
    fi
    cmd_urls
}

cmd_infra_down() {
    local keep=0
    while [ $# -gt 0 ]; do
        case "$1" in
            --keep-network) keep=1 ;;
            -h|--help) usage; exit 0 ;;
            *) die "unknown option for 'infra down': $1" ;;
        esac
        shift
    done
    preflight
    infra_compose --profile dashboard down --remove-orphans
    [ "$keep" -eq 1 ] || remove_network_if_empty
}

# --------------------------------------------------------------------------
# replicas
# --------------------------------------------------------------------------

# The arguments of `up` (and `config up`): UP_NAME, UP_PORT, then the
# replica's governance prepared from the environment and --seed-file. Reads
# files only; starts, creates and changes nothing.
UP_NAME=
UP_PORT=
parse_up() {
    [ $# -gt 0 ] || die "usage: $0 up NAME --port N"
    local seed=""
    UP_NAME=$1
    shift
    case "$UP_NAME" in
        -*) die "the replica name comes first: $0 up NAME --port N" ;;
    esac
    while [ $# -gt 0 ]; do
        case "$1" in
            -p|--port) UP_PORT="$2"; shift ;;
            --seed-file) seed="$2"; shift ;;
            --bin) REPLICA_BIN="$2"; shift ;;
            --bare) METAMODEL_DIR="" ;;
            --log-id) LOG_ID="$2"; shift ;;
            --image) IMAGE="$2"; shift ;;
            -h|--help) usage; exit 0 ;;
            *) die "unknown option for 'up': $1" ;;
        esac
        shift
    done
    [ -n "$UP_PORT" ] || die "a replica needs a published HTTP port: $0 up $UP_NAME --port 8081"
    case "${REPLICA_BIN:-model_node}" in
        model_node|network_node) ;;
        *) die "--bin takes model_node or network_node, got '${REPLICA_BIN}'" ;;
    esac

    preflight
    [ -f "$REPLICA_GOV_FILE" ] || die "replica-governed.yml not found at $REPLICA_GOV_FILE"
    [ -f "$REPLICA_SEED_FILE" ] || die "replica-seed.yml not found at $REPLICA_SEED_FILE"
    prepare_governance "$seed"
}

cmd_up() {
    parse_up "$@"
    local name=$UP_NAME port=$UP_PORT
    require_image
    # A duplicate name is the failure the rig's `node` service had to design
    # around: two replicas with one id, upserted onto a single directory entry.
    # Here the name is chosen by hand, so it is checked by hand.
    if docker container inspect "$name" >/dev/null 2>&1; then
        die "a container named '$name' already exists." \
            "Stop it first: $0 down $name"
    fi
    docker network inspect "$NETWORK" >/dev/null 2>&1 || die \
        "the session bridge '$NETWORK' does not exist; start the infrastructure first:" \
        "    $0 infra up"

    say "starting replica '$name' (${REPLICA_BIN:-model_node}) on host port $port, transport $TRANSPORT$([ "$TRANSPORT" = zenoh ] && printf ' (%s)' "${ZENOH_MODE:-peer}")${GOVERNED:+, governed}${SEED_PATH:+, its seed file mounted read-only}"
    replica_compose "$name" "$port" up -d
    wait_healthy "$name" || die "'$name' never became healthy; try: $0 logs $name"
    say "$name is up: http://localhost:$port/api/health"
}

cmd_down() {
    [ $# -ge 1 ] || die "usage: $0 down NAME"
    local name=$1
    preflight
    # Ask it to leave before killing it. Without this the directory keeps
    # advertising a replica that is gone until BOOTNODE_TTL_SECS expires, and
    # every surviving replica keeps dialling it — harmless, but it makes `ls`
    # lie for half a minute, which in a demonstration is the wrong half minute.
    if docker container inspect "$name" >/dev/null 2>&1; then
        docker exec "$name" curl -fsS -X POST http://localhost:8081/api/leave \
            >/dev/null 2>&1 || say "'$name' did not answer /api/leave; stopping it anyway"
    fi
    replica_compose "$name" 0 down --remove-orphans
    say "$name is down"
}

cmd_restart() {
    [ $# -ge 1 ] || die "usage: $0 restart NAME --port N"
    local name=$1
    shift
    cmd_down "$name"
    cmd_up "$name" "$@"
}

cmd_down_all() {
    preflight
    local name
    for name in $(replica_names); do
        cmd_down "$name"
    done
    cmd_infra_down
}

# Replica containers are found by the label Compose stamps on them, so this
# sees every replica project whether or not this shell started it.
replica_names() {
    docker ps -a --filter 'label=com.docker.compose.service=replica' \
        --format '{{.Names}}' 2>/dev/null || true
}

# --------------------------------------------------------------------------
# reporting
# --------------------------------------------------------------------------

cmd_ls() {
    preflight
    printf '\nnetwork: %s' "$NETWORK"
    if docker network inspect "$NETWORK" >/dev/null 2>&1; then printf ' (up)\n'; else printf ' (absent)\n'; fi

    printf '\ninfrastructure (%s):\n' "$INFRA_PROJECT"
    infra_compose ps --format 'table {{.Name}}\t{{.Service}}\t{{.Status}}' 2>/dev/null \
        | sed 's/^/  /'

    printf '\nreplicas:\n'
    local found=0 name
    for name in $(replica_names); do
        found=1
        printf '  %-16s %-28s %s\n' \
            "$name" \
            "$(docker inspect -f '{{.State.Status}} ({{if .State.Health}}{{.State.Health.Status}}{{else}}-{{end}})' "$name")" \
            "$(docker inspect -f '{{range $p, $c := .NetworkSettings.Ports}}{{range $c}}{{.HostPort}} {{end}}{{end}}' "$name")"
    done
    [ "$found" -eq 1 ] || printf '  (none)\n'

    printf '\ndirectory (session %s):\n' "$SESSION_ID"
    if [ "$TRANSPORT" = zenoh ]; then
        printf '  (none under Zenoh: the router %s introduces the replicas)\n\n' "$ROUTER_NAME"
        return
    fi
    local roster
    if roster="$(curl -fsS --max-time 3 "http://localhost:$BOOTNODE_HTTP_PORT/session/$SESSION_ID/peers" 2>/dev/null)"; then
        printf '%s' "$roster" | sed 's/},{/}\n{/g' | sed 's/^/  /'
        printf '\n'
    else
        printf '  (the bootnode did not answer on port %s)\n' "$BOOTNODE_HTTP_PORT"
    fi
    printf '\n'
}

cmd_urls() {
    if [ "$TRANSPORT" = zenoh ]; then
        printf '\n  router     tcp/router:7447 on %s (%s, no published port)\n' "$NETWORK" "$ROUTER_NAME"
    else
        printf '\n  bootnode   http://localhost:%s/session/%s/peers\n' "$BOOTNODE_HTTP_PORT" "$SESSION_ID"
    fi
    if docker container inspect "${MOIRAI_DASHBOARD_NAME:-dashboard}" >/dev/null 2>&1; then
        printf '  dashboard  http://localhost:%s/\n' "${DASHBOARD_PORT:-8090}"
    fi
    local name
    for name in $(replica_names); do
        printf '  %-10s http://localhost:%s/api/models\n' "$name" \
            "$(docker inspect -f '{{range $p, $c := .NetworkSettings.Ports}}{{range $c}}{{.HostPort}}{{end}}{{end}}' "$name")"
    done
    printf '\n'
}

cmd_logs() {
    [ $# -ge 1 ] || die "usage: $0 logs NAME|infra [-f]"
    local target=$1
    shift
    preflight
    if [ "$target" = "infra" ]; then
        infra_compose --profile dashboard logs "$@"
    else
        docker logs "$@" "$target"
    fi
}

# --------------------------------------------------------------------------
# config: the dry run
#
# What `infra up` or `up` with the same arguments and environment would hand
# Compose, printed as `docker compose config --format json` prints it: the same
# files, profiles and variables, through the same functions. Only the JSON goes
# to stdout. It starts, creates and changes nothing: no image, network or
# container is required to exist, none is created, and nothing is pinned.
# --------------------------------------------------------------------------

cmd_config() {
    [ $# -gt 0 ] || die "usage: $0 config infra [options] | config up NAME --port N [options]"
    local what=$1
    shift
    case "$what" in
        infra)
            parse_infra_up "$@"
            preflight
            infra_compose "${INFRA_PROFILES[@]}" config --format json
            ;;
        up)
            parse_up "$@"
            replica_compose "$UP_NAME" "$UP_PORT" config --format json
            ;;
        *) die "unknown 'config' subcommand: $what (infra or up)" ;;
    esac
}

# --------------------------------------------------------------------------

[ $# -gt 0 ] || { usage; exit 0; }
command=$1
shift
case "$command" in
    infra)
        [ $# -gt 0 ] || die "usage: $0 infra up|down"
        sub=$1; shift
        case "$sub" in
            up) cmd_infra_up "$@" ;;
            down) cmd_infra_down "$@" ;;
            *) die "unknown 'infra' subcommand: $sub" ;;
        esac
        ;;
    build) cmd_build "$@" ;;
    up) cmd_up "$@" ;;
    down) cmd_down "$@" ;;
    restart) cmd_restart "$@" ;;
    down-all) cmd_down_all "$@" ;;
    ls|status) cmd_ls "$@" ;;
    urls) cmd_urls "$@" ;;
    logs) cmd_logs "$@" ;;
    config) cmd_config "$@" ;;
    -h|--help|help) usage ;;
    *) die "unknown command: $command" "Try: $0 --help" ;;
esac
