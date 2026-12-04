#!/usr/bin/env python3
"""ST.25 nodes (vault spec/items/ST.25.md): schedule S1 on real model_node processes, governance off.

c starts alone, opens the default log and writes one key (its ops 1 and 2): its PEERS names z, which
never runs, so NW.39 lets it write. a and b start, open the same log, write and fold. Then
the bootnode they all were given starts, c is found, and a drops c's two ops as stale. Asked of a over HTTP: before, neither metrics answer has "lost_ops"; after, GET
/api/metrics and GET /api/model/{id}/metrics of the default log both have "lost_ops" with c's two
stale ops and nothing else, a's state is what it was, and a logged c's loss in one line.
At a tree without the item the drop is there (a lists c's op under /api/operations and does not
hold its key) and the counts are not. The rig is GV.00's (tests/gv00/http_diff.py, imported).
Prints "ST25 nodes PASS" or "ST25 nodes FAIL: <why>"; exit 0, 1, or 2 on a set-up error.
Run it in a network namespace with only loopback.
"""
import argparse, json, sys
from pathlib import Path

sys.dont_write_bytecode = True  # tests/gv00 must gain no file
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "gv00"))
from http_diff import LOG_ID, Fail, Proc, SetUp, free_port, http, until  # noqa: E402

WANT = {"total": 2, "authors": {"c": {"stale": 2, "seq_taken": 0}}, "others": 0}


def main():
    p = argparse.ArgumentParser()
    for name in ("--node", "--boot", "--out", "--ops", "--descriptor"):
        p.add_argument(name, required=True, type=Path)
    args = p.parse_args()
    ops = json.loads(args.ops.read_text())
    opening = {"Install": {"model_id": "st25", "metamodel_id": ops["digest"], "descriptor": args.descriptor.read_text()}}
    ports = {x: free_port() for x in ("a", "b", "c", "z", "boot")}
    procs = []

    def start(nid, peers):
        node = Proc(args.node, args.out, nid, {
            "REPLICA_ID": nid, "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID, "HOSTNAME": "127.0.0.1",
            "MOIRAI_TRANSPORT": "tcp", "LISTEN_PORT": str(ports[nid]), "BOOTNODE_URL": f"http://127.0.0.1:{ports['boot']}",
            "SESSION_ID": "st25", "RECONCILE_SECS": "1",
            "PEERS": ",".join(f"{x}:127.0.0.1:{ports[x]}" for x in peers)})
        procs.append(node)
        node.port, node.nid = node.http_port(), nid
        until(lambda: http(node.port, "GET", "/api/health")[0] == 200 or None, f"{nid} /api/health")
        return node

    def write(node, op):
        status, _, value = http(node.port, "POST", "/api/op", op)
        if status != 200 or value.get("success") is not True:
            raise SetUp(f"{node.nid} refused a write: {str(value)[:300]}")

    def keys(node):
        state = http(node.port, "GET", "/api/state")[2]
        return sorted(state) if isinstance(state, dict) else []

    def metrics(node):
        return [http(node.port, "GET", path)[2] for path in ("/api/metrics", f"/api/model/{LOG_ID}/metrics")]

    try:
        try:
            c = start("c", ["z"])
            write(c, opening)
            write(c, ops["ops"]["c1"])
            a, b = start("a", ["b"]), start("b", ["a"])
            write(a, opening)
            until(lambda: metrics(b)[0]["delivered_ops"] == 1 or None, "b never took a's opening op")
            write(b, ops["ops"]["b1"])
            until(lambda: keys(a) == ["b1"] or None, "a never took b1")
            write(a, ops["ops"]["a1"])
            until(lambda: keys(b) == ["a1", "b1"] or None, "b never took a1")
            until(lambda: metrics(a)[0]["stable_version"].get("a", 0) >= 1 or None, "a never folded")
        except Fail as e:
            raise SetUp(str(e))
        for m in metrics(a) + metrics(b):
            if "lost_ops" in m:
                raise Fail(f"lost_ops before anything was lost: {m['lost_ops']}")
        procs.append(Proc(args.boot, args.out, "bootnode", {"BOOTNODE_PORT": str(ports["boot"])}))
        listed = json.dumps(ops["ops"]["c1"], sort_keys=True)
        try:
            until(lambda: any(json.dumps(o, sort_keys=True) == listed for o in http(a.port, "GET", "/api/operations")[2]["operations"])
                  or None, "c's op never reached a")
        except Fail as e:
            raise SetUp(str(e))
        if keys(a) != ["a1", "b1"]:
            raise SetUp(f"a took c's op: {keys(a)}")
        for m in metrics(a):
            if m.get("lost_ops") != WANT:
                raise Fail(f"a dropped c's two ops and its metrics say lost_ops {m.get('lost_ops')}")
        lines = [x for x in a.log.read_text(errors="replace").splitlines() if LOG_ID in x and "c's op 1" in x and "stale" in x]
        if len(lines) != 1:
            raise Fail(f"{len(lines)} lines about the loss: {lines[:3]}")
        print("ST25 nodes PASS")
        return 0
    except Fail as e:
        print(f"ST25 nodes FAIL: {e}")
        return 1
    except SetUp as e:
        print(f"ST25 nodes SETUP: {e}")
        return 2
    finally:
        for node in procs:
            node.stop()


sys.exit(main())
