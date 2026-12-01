#!/usr/bin/env bash
# NW.40 dashboard end to end (vault spec/items/NW.40.md). Run by tests/nw40/gate.sh inside
# unshare -rn (a network namespace with only loopback), so the fixed ports below and the
# dashboard's 0.0.0.0 bind reach nothing outside. Inputs: NW40_NODE_BIN (tests/nw31k/node.rs
# built with moirai-netstack-start's dashboard feature), NW40_DASHBOARD_BIN (this lane's
# moirai-dashboard, may be absent: the node checks still run), NW40_DIR (logs).
# Two TCP run() nodes, a and b, PEERS each other and DASHBOARD_URL the dashboard; a adds
# a1 a2 a3 and b adds b1 b2. Ground truth for each node once both serve the five keys:
# delivered_ops 5 (five adds, each delivered once on each node) and equal to the delivered
# part of the node's own state ETag ("incarnation.delivered"); peer_count 1 and equal to
# the length of the node's own GET /api/peers. Lines "NW40 <check> PASS|FAIL ...";
# exit 0 when all pass, 1 when one fails, 2 on a set-up failure.
set -uo pipefail
export LC_ALL=C
: "${NW40_NODE_BIN:?set-up}" "${NW40_DIR:?set-up}"
DASH_BIN=${NW40_DASHBOARD_BIN:-}
command -v jq >/dev/null && command -v curl >/dev/null || { echo "NW40 SETUP: jq and curl needed"; exit 2; }
[ -x "$NW40_NODE_BIN" ] || { echo "NW40 SETUP: no node binary $NW40_NODE_BIN"; exit 2; }
mkdir -p "$NW40_DIR" || exit 2
LOG_ID=000000000000000000000000000040a0
DPORT=18490
declare -A HTTP=([a]=17201 [b]=17202) LISTEN=([a]=17101 [b]=17102) OTHER=([a]=b [b]=a)
pids=()
cleanup() { for p in "${pids[@]}"; do kill "$p" 2>/dev/null; done; wait 2>/dev/null; }
trap cleanup EXIT
fail=0
say() { if [ "$2" = 0 ]; then echo "NW40 $1 PASS${3:+ $3}"; else echo "NW40 $1 FAIL: $3"; fail=1; fi; }
get() { curl -s -m 3 "$@"; }
# until <seconds> <command...>: retry every 200 ms
until_() { local end=$((SECONDS + $1)); shift; while ! "$@"; do [ $SECONDS -ge $end ] && return 1; sleep 0.2; done; }

ip link set lo up 2>/dev/null
dash_up=1
if [ -n "$DASH_BIN" ] && [ -x "$DASH_BIN" ]; then
  "$DASH_BIN" --port "$DPORT" > "$NW40_DIR/dashboard.log" 2>&1 & pids+=($!)
  until_ 15 sh -c "curl -s -m 2 http://127.0.0.1:$DPORT/api/health | jq -e '.status == \"ok\"' >/dev/null"; dash_up=$?
  [ "$dash_up" = 0 ] && why="on --port $DPORT" || why="GET /api/health on --port $DPORT never answered ok: $(tail -n 3 "$NW40_DIR/dashboard.log" | tr '\n' ' ')"
  say dashboard_up "$dash_up" "$why"
else
  say dashboard_up 1 "no moirai-dashboard binary"
fi

for id in a b; do
  o=${OTHER[$id]}
  env -i PATH="$PATH" REPLICA_ID=$id LISTEN_PORT=${LISTEN[$id]} HTTP_PORT=${HTTP[$id]} HTTP_BIND_ADDR=127.0.0.1 \
    LOG_ID=$LOG_ID MOIRAI_TRANSPORT=tcp HOSTNAME=127.0.0.1 PEERS=$o:127.0.0.1:${LISTEN[$o]} \
    DASHBOARD_URL=http://127.0.0.1:$DPORT DASHBOARD_INTERVAL_MS=200 DASHBOARD_STATE_INTERVAL_MS=200 \
    "$NW40_NODE_BIN" > "$NW40_DIR/$id.log" 2>&1 & pids+=($!)
done
for id in a b; do
  until_ 30 sh -c "curl -s -m 2 -o /dev/null -w '%{http_code}' http://127.0.0.1:${HTTP[$id]}/api/state | grep -qx 200" \
    || { echo "NW40 SETUP: node $id never answered /api/state: $(tail -n 3 "$NW40_DIR/$id.log" | tr '\n' ' ')"; exit 2; }
done
add() { get -X POST -H 'Content-Type: application/json' -d "{\"Add\":\"$2\"}" "http://127.0.0.1:${HTTP[$1]}/api/op" | jq -e '.success == true' >/dev/null; }
for k in a1 a2 a3; do until_ 10 add a $k || { echo "NW40 SETUP: a refused $k"; exit 2; }; done
for k in b1 b2; do until_ 10 add b $k || { echo "NW40 SETUP: b refused $k"; exit 2; }; done
keys() { get "http://127.0.0.1:${HTTP[$1]}/api/state" | jq -c 'sort'; }
want='["a1","a2","a3","b1","b2"]'
converged() { [ "$(keys a)" = "$want" ] && [ "$(keys b)" = "$want" ]; }
until_ 30 converged || { echo "NW40 SETUP: a and b did not converge in 30 s: a $(keys a) b $(keys b)"; exit 2; }

# The node's own answer, checked against the ground truth; held for up to 10 s.
declare -A DO PC
truth() {
  local id=$1 m etag peers
  m=$(get "http://127.0.0.1:${HTTP[$id]}/api/metrics")
  etag=$(get -D - -o /dev/null "http://127.0.0.1:${HTTP[$id]}/api/state" | tr -d '\r"' | sed -n 's/^[Ee][Tt][Aa][Gg]: *//p')
  peers=$(get "http://127.0.0.1:${HTTP[$id]}/api/peers" | jq '.peers | length')
  DO[$id]=$(jq -c '.delivered_ops' <<<"$m"); PC[$id]=$(jq -c '.peer_count' <<<"$m")
  WHY="metrics $m, etag $etag, peers $peers"
  [ "${DO[$id]}" = 5 ] && [ "${etag#*.}" = 5 ] && [ "${PC[$id]}" = 1 ] && [ "$peers" = 1 ]
}
for id in a b; do
  until_ 10 truth $id; say node_$id $? "want delivered_ops 5 (= the ETag's delivered part) and peer_count 1 (= /api/peers length); got $WHY"
done

# The dashboard's view of each node, held for up to 10 s (the nodes report every 200 ms).
if [ "$dash_up" = 0 ]; then
  shows() {
    local id=$1
    SNAP=$(get "http://127.0.0.1:$DPORT/api/snapshot" | jq -c --arg id "$id" '[.nodes[]? | select(.id == $id) | {stale, metrics: {delivered_ops: .metrics.delivered_ops, peer_count: .metrics.peer_count}}]')
    [ "$SNAP" = "[{\"stale\":false,\"metrics\":{\"delivered_ops\":${DO[$id]},\"peer_count\":${PC[$id]}}}]" ]
  }
  for id in a b; do
    until_ 10 shows $id; say dashboard_$id $? "shows $id as the node answers (delivered_ops ${DO[$id]}, peer_count ${PC[$id]}); snapshot entry $SNAP"
  done
  page=$(get -w '\n%{http_code}' "http://127.0.0.1:$DPORT/")
  code=${page##*$'\n'}; page=${page%$'\n'*}
  why=""
  [ "$code" = 200 ] || why="$why GET / answered $code;"
  for s in EventSource delivered_ops peer_count; do grep -qF "$s" <<<"$page" || why="$why no $s;"; done
  for s in http:// https:// //cdn; do grep -qF "$s" <<<"$page" && why="$why references $s;"; done
  say page "$([ -z "$why" ]; echo $?)" "$why"
else
  say dashboard_a 1 "no dashboard"; say dashboard_b 1 "no dashboard"; say page 1 "no dashboard"
fi
[ $fail = 0 ] && { echo "NW40 E2E OK"; exit 0; }
exit 1
