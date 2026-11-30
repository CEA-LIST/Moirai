#!/bin/sh
# GV.07 (vault spec/items/GV.07.md): the node the editor's harness starts, given as
# MOIRAI_E2E_NODE_BIN. tests/gv07/session.py places the start in its session (per-session genesis,
# the operator's admit of a joiner; GV07_MODE off: no governance, the same registration), leaves a
# watcher behind, and this script execs GV07_NODE: the harness checks that the pid it spawned is
# the node's.
set -u
here=$(cd "$(dirname "$0")" && pwd)
unset MOIRAI_GOVERNANCE MOIRAI_GOVERNANCE_GENESIS GV07_REAL_PORTS
real_peers=${PEERS_FILE:-}
exports=$(python3 -I -B "$here/session.py" prepare $$) || exit $?
eval "$exports"
python3 -I -B "$here/session.py" watch $$ "$REPLICA_ID" "${PORTS_FILE:-}" "${GV07_REAL_PORTS:-}" "$real_peers" "${PEERS_FILE:-}" \
  < /dev/null > /dev/null 2>&1 &
unset GV07_REAL_PORTS
exec "$GV07_NODE"
