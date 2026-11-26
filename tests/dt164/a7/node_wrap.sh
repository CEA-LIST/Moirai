#!/bin/bash
# DT.164a7 (spec: cea-cdrt-knowledge/spec/items/DT.164a7.md): stands in for model_node
# (MOIRAI_E2E_INTERP_NODE_BIN) in node_diff.sh's runs. It records what the node is started
# with, tees its stdout and stderr, and keeps the last 200 answer of each read route, then
# execs the real binary ($DT164_NODE_BIN), so the pid the test holds is the node's and every
# signal it sends (TERM, STOP, CONT, KILL) reaches the node as before.
#   $DT164_OBS/nodes/<REPLICA_ID>.<n>/{env,stdout,stderr,port,exit,http/*}
set -u
real=${DT164_NODE_BIN:?DT164_NODE_BIN names the model_node under test}
obs=${DT164_OBS:?DT164_OBS names the observation folder}
id=${REPLICA_ID:-replica-a}
safe=$(printf '%s' "$id" | tr -c 'A-Za-z0-9_.-' _)
mkdir -p "$obs/nodes"
n=$(flock "$obs/nodes/.lock" bash -c 'k=$(( $(cat "$1" 2>/dev/null || echo 0) + 1 )); echo $k >"$1"; echo $k' _ "$obs/nodes/.seq-$safe")
dir=$obs/nodes/$safe.$n
mkdir -p "$dir/http"
{ for v in REPLICA_ID LOG_ID MOIRAI_TRANSPORT ZENOH_MODE MOIRAI_HISTORY_DIR; do
      [ -n "${!v+x}" ] && printf '%s=%s\n' "$v" "${!v}"; done
  for v in GOV_GENESIS GOV_OPS MOIRAI_GOV_SEED MOIRAI_GOV_SEED_FILE MOIRAI_GOV_ADMIN_SEED_FILE PEERS PEERS_FILE ZENOH_ROUTER; do
      [ -n "${!v+x}" ] && printf '%s=%s\n' "$v" "$([ -n "${!v}" ] && echo set || echo empty)"; done
  printf 'args=%s\n' "$*"; } >"$dir/env"
pid=$$
(   exec </dev/null >/dev/null 2>&1
    port=""
    while kill -0 "$pid" 2>/dev/null; do
        if [ -z "$port" ]; then
            if [ -n "${PORTS_FILE:-}" ] && [ -s "$PORTS_FILE" ]; then
                port=$(jq -r '.http_port // empty' "$PORTS_FILE" 2>/dev/null)
            elif [ -z "${PORTS_FILE:-}" ] && [ -n "${HTTP_PORT:-}" ] && [ "${HTTP_PORT}" != 0 ]; then
                port=$HTTP_PORT
            fi
            [ -n "$port" ] && echo "$port" >"$dir/port"
        fi
        if [ -n "$port" ] && [ "$(awk '{print $3}' /proc/$pid/stat 2>/dev/null)" != T ]; then
            get() { # route file
                curl -s -m 2 -o "$dir/http/.$2" -w '%{http_code}' "http://127.0.0.1:$port$1" 2>/dev/null | grep -qx 200 \
                    && mv "$dir/http/.$2" "$dir/http/$2"; }
            get /api/metrics metrics; get /api/governance governance; get /api/state state
            if get /api/models models; then
                for m in $(jq -r '.models[]?.model_id // empty' "$dir/http/models" 2>/dev/null); do
                    get "/api/model/$m/version" "model.$m.version"
                    get "/api/model/$m/metrics" "model.$m.metrics"
                    get "/api/model/$m/state" "model.$m.state"
                done
            fi
        fi
        sleep 0.25
    done ) &
exec > >(tee "$dir/stdout") 2> >(tee "$dir/stderr" >&2)
export DT164_EXIT_FILE=$dir/exit   # after the tees: only the node writes it
exec "$real" "$@"
