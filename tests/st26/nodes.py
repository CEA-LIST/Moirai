#!/usr/bin/env python3
"""ST.26 nodes (vault spec/items/ST.26.md): a node that lost its data, on real model_node processes,
governance off.

a and c start, each with z, which never runs, in its PEERS, so that nobody folds. a opens the default
log, c writes three keys (its ops 1 to 3) and a holds them. c is stopped and started again under its
name: it holds nothing, a refuses it a state (a returning member), and a's frames show three ops of c.
Asked over HTTP. Before: no "data_lost" anywhere, and the health answer has its three keys. After, at
c: GET /api/metrics, GET /api/model/{id}/metrics and, by log id, GET /api/health say who showed it and
both counts; the rest of the health answer is what it was; c logged one line; c takes a write under
its name. At a: still nothing. The rig is GV.00's (tests/gv00/http_diff.py, imported).
Prints "ST26 nodes PASS" or "ST26 nodes FAIL: <why>"; exit 0, 1, or 2 on a set-up error.
Run it in a network namespace with only loopback.
"""
import argparse, json, sys
from pathlib import Path

sys.dont_write_bytecode = True  # tests/gv00 must gain no file
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "gv00"))
from http_diff import LOG_ID, Fail, Proc, SetUp, free_port, http, until  # noqa: E402

WANT = {"peer": "a", "shown": 3, "own": 0}


def main():
    p = argparse.ArgumentParser()
    for name in ("--node", "--out", "--ops", "--descriptor"):
        p.add_argument(name, required=True, type=Path)
    args = p.parse_args()
    ops = json.loads(args.ops.read_text())
    opening = {"Install": {"model_id": "st26", "metamodel_id": ops["digest"], "descriptor": args.descriptor.read_text()}}
    ports = {x: free_port() for x in ("a", "c", "z")}
    procs = []

    def start(nid, name, peers):
        node = Proc(args.node, args.out, name, {
            "REPLICA_ID": nid, "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID, "HOSTNAME": "127.0.0.1",
            "MOIRAI_TRANSPORT": "tcp", "LISTEN_PORT": str(ports[nid]), "RECONCILE_SECS": "1",
            "PEERS": ",".join(f"{x}:127.0.0.1:{ports[x]}" for x in peers)})
        procs.append(node)
        node.port, node.nid = node.http_port(), name
        until(lambda: http(node.port, "GET", "/api/health")[0] == 200 or None, f"{name} /api/health")
        return node

    def write(node, op):
        status, _, value = http(node.port, "POST", "/api/op", op)
        return status == 200 and isinstance(value, dict) and value.get("success") is True or None

    def keys(node):
        state = http(node.port, "GET", "/api/state")[2]
        return sorted(state) if isinstance(state, dict) else []

    def get(node, path):
        return http(node.port, "GET", path)[2]

    def metrics(node):
        return [get(node, path) for path in ("/api/metrics", f"/api/model/{LOG_ID}/metrics")]

    def quiet(node, health):
        for m in metrics(node):
            if "data_lost" in m:
                raise Fail(f"{node.nid} warns of {m['data_lost']} and lost nothing")
        if get(node, "/api/health") != health:
            raise Fail(f"{node.nid}'s health answer is {get(node, '/api/health')}, not {health}")

    def health_of(nid):
        return {"status": "ok", "replica_id": nid, "log_id": LOG_ID}

    try:
        try:
            a = start("a", "a", ["c", "z"])
            c = start("c", "c-first", ["a", "z"])
            until(lambda: write(a, opening), "a never opened the log")
            until(lambda: metrics(c)[0]["delivered_ops"] == 1 or None, "c never took a's opening op")
            for key in ("c1", "c2", "c3"):
                until(lambda: write(c, ops["ops"][key]), f"c never wrote {key}")
            until(lambda: metrics(a)[0]["delivered_ops"] == 4 or None, "a never took c's ops")
        except Fail as e:
            raise SetUp(str(e))
        for node, nid in ((a, "a"), (c, "c")):
            quiet(node, health_of(nid))
        held = keys(a)
        c.stop()
        c = start("c", "c-again", ["a", "z"])
        try:
            until(lambda: "returning member" in c.log.read_text(errors="replace") or None, "a never refused c a state")
            until(lambda: metrics(c)[0]["delivered_ops"] == 1 or None, "c never took a's opening op again")
        except Fail as e:
            raise SetUp(str(e))
        until(lambda: all(m.get("data_lost") == WANT for m in metrics(c)) or None,
              f"c lost its data, a shows it three ops, and its metrics say data_lost {[m.get('data_lost') for m in metrics(c)]}")
        health = {**health_of("c"), "data_lost": {LOG_ID: WANT}}
        if get(c, "/api/health") != health:
            raise Fail(f"c's health answer is {get(c, '/api/health')}, not {health}")
        until(lambda: write(c, ops["ops"]["b1"]), "c refuses a write")
        until(lambda: "b1" in keys(c) or None, "c's write is not in its state")
        lines = [x for x in c.log.read_text(errors="replace").splitlines() if "data_lost" in x]
        if len(lines) != 1 or not all(x in lines[0] for x in (LOG_ID, "peer a", "shown 3", "own 0")):
            raise Fail(f"{len(lines)} lines about the loss: {lines[:3]}")
        quiet(a, health_of("a"))
        if keys(a) != held:
            raise SetUp(f"a's state moved: {keys(a)}, was {held}")
        print("ST26 nodes PASS")
        return 0
    except Fail as e:
        print(f"ST26 nodes FAIL: {e}")
        return 1
    except SetUp as e:
        print(f"ST26 nodes SETUP: {e}")
        return 2
    finally:
        for node in procs:
            node.stop()


sys.exit(main())
