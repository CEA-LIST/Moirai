#!/usr/bin/env bash
# NW.20, P6's pre-start check (vault spec/items/NW.20.md, section 6; note 44 finding 1), in
# place of json-editor-detune's demo/prestart-check.sh for NW.20's harness: that check requires a
# published infrastructure port, which the router-only infrastructure does not publish, and reads
# replica.yml alone, while a launch may add files or profiles.
#
#     tests/nw20/preflight.sh ENV_FILE zenoh|tcp [NAME PORT NETWORK]...
#
# It sources ENV_FILE with `set -a` in a clean environment and asks the stack script itself what
# it would run, through the registered dry run (spec section 6, I-Z4):
#     stack_interpreter.sh config infra
#     stack_interpreter.sh config up NAME --port PORT     (MOIRAI_STACK_NETWORK=NETWORK; for
#                                                          dt-carol under zenoh ZENOH_MODE=client)
# each printing the JSON `docker compose config --format json` prints for exactly the files,
# profiles and environment the matching `infra up` or `up` would use. In tcp mode every call gets
# MOIRAI_TRANSPORT=tcp, as DT.15's pinned stack() gives it; in zenoh mode MOIRAI_TRANSPORT is
# whatever the env file says (NW.20's says nothing: the default).
#
# Accepted (exit 0) only when, in both modes: the tag MOIRAI_IMAGE names DETUNE_IMAGE_ID and
# carries the pinned commits as labels; the infrastructure is project detune-infra on
# detune_stack, every container named dt-*; the session is not the editor lanes' `stack`; each
# replica is named dt-*, in project moirai-replica-NAME, dt-carol on detune_island and every other
# replica on detune_stack (fixed here, not read from ENV_FILE), publishes exactly one port and on
# 127.0.0.1, reports to no dashboard, and is told the mode's transport in MOIRAI_TRANSPORT.
#   zenoh: exactly one infrastructure service runs, moirai-router, named $MOIRAI_ROUTER_NAME,
#          publishing no port; none runs moirai-bootnode or moirai-relay; every replica has
#          ZENOH_ROUTER=tcp/router:7447 and no BOOTNODE_URL, dt-carol ZENOH_MODE=client and no
#          other replica a ZENOH_MODE but peer.
#   tcp:   the bootnode publishes exactly one port, on 127.0.0.1, and the relay none; no service
#          runs moirai-router; every replica has a BOOTNODE_URL.
# Exit 1: refused, each refusal printed. Exit 2: usage. It starts, creates and changes nothing.
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STACK="${NW20_STACK:-$(cd "$HERE/../.." && pwd)/docker/compose/stack_interpreter.sh}"
WANT_PROJECT=detune-infra
WANT_NETWORK=detune_stack
ISLAND=detune_island
ISLANDERS=" dt-carol "
EDITOR_SESSION=stack

[ $# -ge 2 ] || { echo "usage: $0 ENV_FILE zenoh|tcp [NAME PORT NETWORK]..." >&2; exit 2; }
ENV_FILE=$1 MODE=$2; shift 2
case "$MODE" in zenoh|tcp) ;; *) echo "mode must be zenoh or tcp" >&2; exit 2 ;; esac
[ $(($# % 3)) -eq 0 ] || { echo "replicas come as NAME PORT NETWORK triplets" >&2; exit 2; }
[ -f "$ENV_FILE" ] || { echo "preflight: no env file at $ENV_FILE" >&2; exit 2; }
for tool in docker jq; do command -v "$tool" >/dev/null 2>&1 || { echo "preflight: no $tool" >&2; exit 2; }; done

REFUSED=0
ok() { printf 'preflight: ok      %s\n' "$*"; }
refuse() { REFUSED=$((REFUSED + 1)); printf 'preflight: REFUSED %s\n' "$*"; }
check() { if [ "$2" = true ]; then ok "$1"; else refuse "$1"; fi; }

# The env file's values, read in a clean environment.
vars="$(env -i PATH="$PATH" HOME="$HOME" bash -c 'set -a; . "$0" >/dev/null 2>&1 || exit 97; set +a
for v in MOIRAI_IMAGE MOIRAI_INFRA_PROJECT MOIRAI_STACK_NETWORK MOIRAI_ROUTER_NAME SESSION_ID DETUNE_IMAGE_ID DETUNE_MOIRAI_COMMIT DETUNE_ARACHNE_COMMIT MOIRAI_TRANSPORT; do
  printf "%s=%s\n" "$v" "${!v-}"; done' "$ENV_FILE")" || { refuse "the env file does not source cleanly"; echo "preflight: REFUSED, 1 condition(s) failed; start nothing"; exit 1; }
val() { printf '%s\n' "$vars" | sed -n "s/^$1=//p" | head -1; }
IMAGE="$(val MOIRAI_IMAGE)"; ROUTER_NAME="$(val MOIRAI_ROUTER_NAME)"; SESSION="$(val SESSION_ID)"
printf 'preflight: env file %s, mode %s, image %s, router name %s, session %s, MOIRAI_TRANSPORT in the env file %s\n' \
    "$ENV_FILE" "$MODE" "$IMAGE" "${ROUTER_NAME:-<unset>}" "${SESSION:-<unset>}" "$(val MOIRAI_TRANSPORT)"

# One dry run of the stack script, with the env file sourced, then `extra`.
CFG=
dry() { # what, extra-env..., -- , script args...
    local what=$1 errf rc err; shift
    local extra=() sep=0 args=()
    for a in "$@"; do if [ "$a" = -- ]; then sep=1; continue; fi; if [ $sep = 0 ]; then extra+=("$a"); else args+=("$a"); fi; done
    [ "$MODE" = tcp ] && extra=(MOIRAI_TRANSPORT=tcp "${extra[@]}")
    errf="$(mktemp)"
    CFG="$(env -i PATH="$PATH" HOME="$HOME" bash -c 'set -a; . "$0" || exit 97; set +a; exec env "$@"' "$ENV_FILE" \
        "${extra[@]}" "$STACK" config "${args[@]}" 2>"$errf")"
    rc=$?; err="$(cat "$errf")"; rm -f "$errf"
    if [ "$rc" -ne 0 ]; then refuse "$what: stack_interpreter.sh config ${args[*]} failed (exit $rc): $(printf '%s' "$err" | tail -3 | tr '\n' ' ')"; return 1; fi
    if ! printf '%s' "$CFG" | jq -e 'type == "object" and (.services | type == "object")' >/dev/null 2>&1; then
        refuse "$what: the dry run printed no compose JSON: $(printf '%s' "$CFG" | head -c 300)"; return 1
    fi
    return 0
}

# The image and its pin.
if [ -z "$(val DETUNE_IMAGE_ID)" ]; then refuse "DETUNE_IMAGE_ID is not set: no pin"
else
    got="$(docker image inspect -f '{{.Id}}' "$IMAGE" 2>/dev/null)"
    check "image $IMAGE is the pinned $(val DETUNE_IMAGE_ID)" "$([ "$got" = "$(val DETUNE_IMAGE_ID)" ] && echo true || echo false)"
    for pair in "org.cea-crdt.moirai.commit=$(val DETUNE_MOIRAI_COMMIT)" "org.cea-crdt.arachne.commit=$(val DETUNE_ARACHNE_COMMIT)"; do
        label=${pair%%=*} want=${pair#*=}
        have="$(docker image inspect -f "{{index .Config.Labels \"$label\"}}" "$IMAGE" 2>/dev/null)"
        check "image label $label is the pinned commit '${want:-none}'" "$([ -n "$want" ] && [ "$have" = "$want" ] && echo true || echo false)"
    done
fi
check "session is $SESSION, not the editor lanes' $EDITOR_SESSION" "$([ -n "$SESSION" ] && [ "$SESSION" != "$EDITOR_SESSION" ] && echo true || echo false)"

# The infrastructure.
if dry "infra" -- infra; then
    cfg=$CFG
    printf 'preflight: infra %s\n' "$(printf '%s' "$cfg" | jq -c '{project: .name, services: [.services | to_entries[] | {s: .key, c: .value.container_name, cmd: ((.value.entrypoint // []) + (.value.command // []) | join(" ")), ports: [(.value.ports // [])[] | "\(.host_ip // "*"):\(.published)->\(.target)"]}], network: .networks.session.name}')"
    check "infra project is $WANT_PROJECT" "$(printf '%s' "$cfg" | jq --arg p "$WANT_PROJECT" '.name == $p')"
    check "infra network is $WANT_NETWORK" "$(printf '%s' "$cfg" | jq --arg n "$WANT_NETWORK" '[.networks[]?.name] | index($n) != null')"
    check "every infra container is named dt-*" "$(printf '%s' "$cfg" | jq '[.services[] | (.container_name // "") | startswith("dt-")] | all')"
    runs() { printf '%s' "$cfg" | jq --arg b "$1" '[.services[] | ((.entrypoint // []) + (.command // []) | join(" ")) | test("(^|[ /])" + $b + "( |$)")] | any'; }
    if [ "$MODE" = zenoh ]; then
        check "exactly one infra service, and it runs moirai-router" "$(printf '%s' "$cfg" | jq '(.services | length == 1) and ([.services[] | ((.entrypoint // []) + (.command // []) | join(" ")) | test("moirai-router")] | all)')"
        check "the router is named \$MOIRAI_ROUTER_NAME ($ROUTER_NAME)" "$(printf '%s' "$cfg" | jq --arg r "$ROUTER_NAME" '[.services[] | .container_name] == [$r]')"
        check "no infra service publishes a port" "$(printf '%s' "$cfg" | jq '[.services[] | (.ports // [])[]] | length == 0')"
        check "no bootnode and no relay run" "$( [ "$(runs moirai-bootnode)" = false ] && [ "$(runs moirai-relay)" = false ] && echo true || echo false)"
    else
        check "the bootnode publishes exactly one port, on 127.0.0.1, and nothing else does" \
            "$(printf '%s' "$cfg" | jq '[.services[] | (.ports // [])[]] as $p | ($p | length == 1) and ([$p[] | .host_ip == "127.0.0.1"] | all)')"
        check "the bootnode and the relay run, no router" "$( [ "$(runs moirai-bootnode)" = true ] && [ "$(runs moirai-relay)" = true ] && [ "$(runs moirai-router)" = false ] && echo true || echo false)"
    fi
fi

# Each replica.
while [ $# -ge 3 ]; do
    name=$1 port=$2 net=$3; shift 3
    case "$name" in dt-*) ok "$name is named dt-*" ;; *) refuse "$name is not named dt-*" ;; esac
    if [[ "$ISLANDERS" == *" $name "* ]]; then want_net="$ISLAND"; else want_net="$WANT_NETWORK"; fi
    extra=(MOIRAI_STACK_NETWORK="$net")
    [ "$MODE" = zenoh ] && [[ "$ISLANDERS" == *" $name "* ]] && extra+=(ZENOH_MODE=client)
    dry "replica $name" "${extra[@]}" -- up "$name" --port "$port" || continue
    cfg=$CFG
    env_of='[.services[]][0].environment'
    printf 'preflight: replica %s\n' "$(printf '%s' "$cfg" | jq -c "{project: .name, container: [.services[]][0].container_name, network: [.networks[]?.name], transport: ($env_of.MOIRAI_TRANSPORT), router: ($env_of.ZENOH_ROUTER), mode: ($env_of.ZENOH_MODE), bootnode: ($env_of.BOOTNODE_URL), session: ($env_of.SESSION_ID), dashboard: ($env_of.DASHBOARD_URL), ports: [[.services[]][0].ports // [] | .[] | \"\\(.host_ip // \"*\"):\\(.published)->\\(.target)\"]}")"
    check "$name: one service, container $name" "$(printf '%s' "$cfg" | jq --arg n "$name" '(.services | length == 1) and ([.services[]][0].container_name == $n)')"
    check "$name is in project moirai-replica-$name" "$(printf '%s' "$cfg" | jq --arg p "moirai-replica-$name" '.name == $p')"
    check "$name is on $want_net" "$(printf '%s' "$cfg" | jq --arg n "$want_net" '[.networks[]?.name] == [$n]')"
    check "$name publishes exactly one port, on 127.0.0.1" "$(printf '%s' "$cfg" | jq '[([.services[]][0].ports // [])[]] as $p | ($p | length == 1) and ([$p[] | .host_ip == "127.0.0.1"] | all)')"
    check "$name reports to no dashboard" "$(printf '%s' "$cfg" | jq "($env_of.DASHBOARD_URL // \"\") == \"\"")"
    check "$name is told MOIRAI_TRANSPORT=$MODE" "$(printf '%s' "$cfg" | jq --arg m "$MODE" "$env_of.MOIRAI_TRANSPORT == \$m")"
    if [ "$MODE" = zenoh ]; then
        check "$name: ZENOH_ROUTER=tcp/router:7447, no BOOTNODE_URL" "$(printf '%s' "$cfg" | jq "($env_of.ZENOH_ROUTER == \"tcp/router:7447\") and (($env_of.BOOTNODE_URL // \"\") == \"\")")"
        if [[ "$ISLANDERS" == *" $name "* ]]; then
            check "$name is the router's client" "$(printf '%s' "$cfg" | jq "$env_of.ZENOH_MODE == \"client\"")"
        else
            check "$name is a peer" "$(printf '%s' "$cfg" | jq "(($env_of.ZENOH_MODE // \"peer\") | . == \"peer\" or . == \"\")")"
        fi
    else
        check "$name has a BOOTNODE_URL" "$(printf '%s' "$cfg" | jq "($env_of.BOOTNODE_URL // \"\") != \"\"")"
    fi
done

if [ "$REFUSED" -ne 0 ]; then
    printf 'preflight: REFUSED, %d condition(s) failed; start nothing\n' "$REFUSED"
    exit 1
fi
printf 'preflight: accepted\n'
exit 0
