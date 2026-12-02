#!/bin/sh
# GV.05 (vault spec/items/GV.05.md): the node the editor's harness starts, given as
# MOIRAI_E2E_NODE_BIN. Sets the arm's governance (GV05_MODE=off: both variables unset; lite: the
# gov_bootstrap document of REPLICA_ID's group in founders.tsv), records the start (id, pid, group,
# epoch ms) in $GV05_RUN/starts.txt, then execs GV05_NODE: the harness checks that the pid it
# spawned is the node's. A watcher keeps, under $GV05_RUN/nodes, the node's PEERS_FILE, its last
# GET /api/governance answer (polled every 0.1 s from the moment the ports file names a port),
# about once a second the counters of each log that answer lists (.metrics.<log>.json), and the
# epoch ms at which it saw the node gone (.end). No read at exit: the harness stops a node with
# SIGKILL (src/testing/liveNodes.ts stop()), which no trap sees (round 2, ruling R2).
set -u
here=$(cd "$(dirname "$0")" && pwd)
pid=$$
group=-
unset MOIRAI_GOVERNANCE MOIRAI_GOVERNANCE_GENESIS
if [ "$GV05_MODE" = lite ]; then
  group=$(awk -v id="$REPLICA_ID" '{ for (i = 1; i <= NF; i++) if ($i == id) print $1 }' "$here/founders.tsv")
  if [ -z "$group" ]; then
    echo "$REPLICA_ID $pid unmapped $(date +%s%3N)" >> "$GV05_RUN/starts.txt"
    echo "GV05 node.sh: $REPLICA_ID is in no group of founders.tsv" >&2
    exit 64
  fi
  export MOIRAI_GOVERNANCE=lite MOIRAI_GOVERNANCE_GENESIS="$here/genesis/$group.json"
fi
echo "$REPLICA_ID $pid $group $(date +%s%3N)" >> "$GV05_RUN/starts.txt"
mkdir -p "$GV05_RUN/nodes"
out="$GV05_RUN/nodes/$REPLICA_ID.$pid"
(
  n=0
  while kill -0 "$pid" 2>/dev/null; do
    if [ -n "${PEERS_FILE:-}" ] && [ -f "$PEERS_FILE" ] && [ ! -f "$out.peers" ]; then cp "$PEERS_FILE" "$out.peers"; fi
    port=$(grep -o '"http_port": *[0-9]*' "${PORTS_FILE:-/nonexistent}" 2>/dev/null | grep -o '[0-9]*$')
    if [ -n "$port" ] && code=$(curl -s -o "$out.tmp" -w '%{http_code}' --max-time 2 "http://127.0.0.1:$port/api/governance"); then
      mv "$out.tmp" "$out.json" && echo "$code" > "$out.code"
      if [ $((n % 10)) = 0 ]; then
        for log in $(grep -o '"[^"]*":{"fenced"' "$out.json" | cut -d'"' -f2); do
          [ "$(curl -s -o "$out.m.tmp" -w '%{http_code}' --max-time 2 "http://127.0.0.1:$port/api/model/$log/metrics")" = 200 ] \
            && mv "$out.m.tmp" "$out.metrics.$log.json"
        done
      fi
      n=$((n + 1))
    fi
    sleep 0.1
  done
  date +%s%3N > "$out.end"
  rm -f "$out.tmp" "$out.m.tmp"
) < /dev/null > /dev/null 2>&1 &
exec "$GV05_NODE"
