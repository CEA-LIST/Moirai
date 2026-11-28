#!/usr/bin/env python3
"""GV.00 parts 3 and 4 (vault spec/items/GV.00.md): model_node with MOIRAI_GOVERNANCE unset or
off answers an HTTP script as model_node-112289a does, and a mixed cluster converges with no
refusal, malformed frame or new not-hosted frame.

NW.34's three churn schedules (tests/nw34/e2e.rs on akira/moirai-network-nw34, its model_node
column: one model M of json.ecore created by a and joined by b and c, one put per key, TCP,
bootnode discovery, no PEERS) run once per column:
  ref         a, b, c = the reference (--ref), MOIRAI_GOVERNANCE unset
  cand_unset  a, b, c = the candidate (--cand), MOIRAI_GOVERNANCE unset
  cand_off    a, b, c = the candidate, MOIRAI_GOVERNANCE=off
  mixed       a = reference, b = candidate (off), c = reference
Every request the script makes is kept (a polling wait keeps its last answer), and at each
checkpoint every running node answers the probe set PROBES, the routes the governance option
will add included. Part 3: the transcripts of cand_unset and cand_off equal ref's entry by entry
(method, path, status, header names, content-type, body) after normalise(). Part 4: in every
column each schedule converges and, on every node at the end, foreign_log_refusals is 0 on the
default log and on M, frames_not_hosted is what it was right after the node hosted M, GET
/api/models "seen" names no log but M, and its log has no "refused remote input" and no "has
no usable log_id" line; judged on mixed (the others are reported).
Prints "GV00 <part> <schedule> <column> PASS" or "... FAIL: <why>"; exit 0 when all pass, 1
when one fails, 2 on a set-up error. Run it in a network namespace with only loopback (the
bootnode binds 0.0.0.0). --columns picks columns (calibration: --columns ref,ref2 compares two
reference runs).
"""
import argparse, http.client as hc, json, os, re, socket, subprocess, sys, time
from pathlib import Path

LOG_ID = "000000000000000000000000000047a0"
SESSION = "gv00"
LIMIT = 30.0
SCHEDULES = ["online_then_paused", "fresh_late_joiner", "late_joiner_with_history"]
PROBES = [("GET", "/api/health"), ("GET", "/api/peers"), ("GET", "/api/metrics"), ("GET", "/api/models"),
          ("GET", "/api/metamodels"), ("GET", "/api/state"), ("GET", "/api/operations"),
          ("GET", "/api/model/{M}/state"), ("GET", "/api/model/{M}/metrics"), ("GET", "/api/model/{M}/metamodel"),
          ("GET", "/api/governance"), ("POST", "/api/governance/admit"), ("POST", "/api/governance/revoke"),
          ("GET", "/api/model/{M}/governance"), ("GET", "/api/nope")]
# Values set by when heartbeats, acks and syncs arrive, not by the code under test: compared by
# JSON type only (the spec's normalisation rule; stability with no mask set is pinned in process by
# part 2). Tcsb's stability counters (moirai-protocol tcsb.rs StabilitySnapshot, served by
# model_node's log_metrics); a paused peer's buffer (moirai-netstack-http /api/peers); frames for M
# before a node hosts it (moirai-netstack-node note_filtered; part 4 checks it after hosting).
VOLATILE = {"stable_prefix", "stable_version", "retained_ops", "pending_ops", "buffered", "frames_not_hosted"}
# The same buffer count in the text a resume answers.
BUFFERED_RE = re.compile(r"delivered \d+ buffered")


class SetUp(Exception):
    pass


class Fail(Exception):
    pass


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def http(port, method, path, body=None):
    conn = hc.HTTPConnection("127.0.0.1", port, timeout=15)
    data = b"" if body is None else json.dumps(body).encode()
    conn.request(method, path, body=data, headers={"Content-Type": "application/json", "Connection": "close"})
    r = conn.getresponse()
    text = r.read().decode("utf-8", "replace")
    conn.close()
    try:
        value = json.loads(text)
    except ValueError:
        value = text
    return r.status, [(k.lower(), v) for k, v in r.getheaders()], value


def until(probe, why):
    deadline = time.monotonic() + LIMIT
    while True:
        try:
            got = probe()
            if got is not None:
                return got
            last = "no answer yet"
        except (OSError, hc.HTTPException, ValueError, AttributeError, KeyError, TypeError, Fail) as e:
            last = str(e)
        if time.monotonic() > deadline:
            raise Fail(f"{why} after {LIMIT:.0f} s: {last}")
        time.sleep(0.1)


class Proc:
    def __init__(self, program, folder, name, env):
        folder.mkdir(parents=True, exist_ok=True)
        self.name, self.log, self.ports = name, folder / f"{name}.log", folder / f"{name}.ports.json"
        if self.ports.exists():
            self.ports.unlink()
        full = {"PATH": os.environ.get("PATH", ""), "PORTS_FILE": str(self.ports), "LISTEN_PORT": "0"}
        full.update(env)
        with open(self.log, "ab") as out:
            self.child = subprocess.Popen([str(program)], env=full, stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT)

    def stop(self):
        if self.child.poll() is None:
            self.child.kill()
        self.child.wait()

    def tail(self):
        return "\n".join(self.log.read_text(errors="replace").splitlines()[-15:])

    def http_port(self):
        deadline = time.monotonic() + LIMIT
        while time.monotonic() < deadline:
            try:
                return int(json.loads(self.ports.read_text())["http_port"])
            except (OSError, ValueError, KeyError):
                pass
            if self.child.poll() is not None:
                raise SetUp(f"{self.name} exited with {self.child.returncode}:\n{self.tail()}")
            time.sleep(0.01)
        raise SetUp(f"{self.name} never wrote PORTS_FILE:\n{self.tail()}")


class Run:
    def __init__(self, column, folder, args, ops):
        self.column, self.folder, self.args, self.ops = column, folder, args, ops
        self.boot_port, self.model, self.procs = free_port(), None, []
        self.transcript, self.facts, self.hosted_not_hosted = [], {}, {}

    # -- processes
    def bootnode(self, name):
        p = Proc(self.args.boot, self.folder, name, {"BOOTNODE_PORT": str(self.boot_port)})
        self.procs.append(p)
        try:
            until(lambda: http(self.boot_port, "GET", "/health")[0] == 200 or None, "the bootnode /health")
        except Fail as e:
            raise SetUp(f"{e}\n{p.tail()}")
        return p

    def start(self, nid):
        program, extra = self.column[nid]
        env = {"REPLICA_ID": nid, "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID,
               "MOIRAI_TRANSPORT": "tcp", "HOSTNAME": "127.0.0.1", "BOOTNODE_URL": f"http://127.0.0.1:{self.boot_port}",
               "SESSION_ID": SESSION, "RECONCILE_SECS": "1", "METAMODEL_DIR": str(self.args.mm)}
        env.update(extra)
        p = Proc(program, self.folder, nid, env)
        self.procs.append(p)
        p.port = p.http_port()
        try:
            until(lambda: http(p.port, "GET", "/api/health")[0] == 200 or None, f"{nid} /api/health")
        except Fail as e:
            raise SetUp(str(e))
        p.nid = nid
        return p

    # -- requests
    def path(self, path):
        return path.replace("{M}", self.model or "")

    def rec(self, step, node, method, path, body=None):
        status, headers, value = http(node.port, method, self.path(path), body)
        self.transcript.append({"step": step, "node": node.nid, "method": method, "path": path, "status": status,
                                "headers": headers, "body": value})
        return status, value

    def rec_until(self, step, node, method, path, ok, why, body=None):
        """Polls; keeps the last answer only."""
        last = {}

        def probe():
            last["v"] = http(node.port, method, self.path(path), body)
            return last["v"] if ok(last["v"][0], last["v"][2]) else None
        try:
            status, headers, value = until(probe, why)
        finally:
            if "v" in last:
                status, headers, value = last["v"]
                self.transcript.append({"step": step, "node": node.nid, "method": method, "path": path,
                                        "status": status, "headers": headers, "body": value})
        return status, value

    def checkpoint(self, step, nodes):
        for n in nodes:
            for method, path in PROBES:
                if "{M}" in path and self.model is None:
                    continue
                self.rec(step, n, method, path, {} if method == "POST" else None)

    def counters(self, node):
        _, _, m = http(node.port, "GET", "/api/metrics")
        _, _, mm = http(node.port, "GET", self.path("/api/model/{M}/metrics"))
        _, _, models = http(node.port, "GET", "/api/models")
        text = node.log.read_text(errors="replace")
        return {"foreign_log_refusals": m.get("foreign_log_refusals") if isinstance(m, dict) else m,
                "model_foreign_log_refusals": mm.get("foreign_log_refusals") if isinstance(mm, dict) else mm,
                "frames_not_hosted": m.get("frames_not_hosted") if isinstance(m, dict) else m,
                "seen": models.get("seen") if isinstance(models, dict) else models,
                "refused_lines": text.count("refused remote input"),
                "malformed_lines": text.count("has no usable log_id")}

    def host(self, node):
        body = {"metamodel_id": self.ops["digest"]} if self.model is None else \
            {"model_id": self.model, "metamodel_id": self.ops["digest"]}
        status, _, answer = http(node.port, "POST", "/api/models", body)
        if not 200 <= status < 300:
            raise SetUp(f"{node.nid} registering answered {status}: {answer}")
        if self.model is None:
            self.model = answer["model_id"]
        self.transcript.append({"step": "host", "node": node.nid, "method": "POST", "path": "/api/models",
                                "status": status, "headers": [], "body": "<registered>"})
        self.hosted_not_hosted[node.nid] = self.counters(node)["frames_not_hosted"]

    def try_write(self, step, node, key):
        status, value = self.rec(step, node, "POST", "/api/model/{M}/op", self.ops["ops"][key])
        return status == 200 and isinstance(value, dict) and value.get("success") is True, value

    def write(self, step, node, key):
        ok, value = self.try_write(step, node, key)
        if not ok:
            raise SetUp(f"{node.nid} refused {key}: {value}")

    def keys(self, node):
        status, _, state = http(node.port, "GET", self.path("/api/model/{M}/state"))
        if status != 200:
            raise Fail(f"{node.nid} state answered {status}: {state}")
        return sorted(state.keys() if isinstance(state, dict) else [v for v in state if isinstance(v, str)])

    def converge(self, step, nodes, want):
        want = sorted(want)
        try:
            until(lambda: all(self.keys(n) == want for n in nodes) or None, f"not converged on {want}")
        except Fail as e:
            views = ", ".join(f"{n.nid} {self.keys(n)}" for n in nodes)
            raise Fail(f"{e}: {views}")
        for n in nodes:
            self.rec(step, n, "GET", "/api/model/{M}/state")

    def mesh(self, nodes):
        def ok():
            for n in nodes:
                _, _, peers = http(n.port, "GET", "/api/peers")
                listed = {p.get("id"): p.get("status") for p in peers.get("peers", [])}
                if any(listed.get(o.nid) != "Connected" for o in nodes if o is not n):
                    return None
            return True
        try:
            until(ok, "mesh")
        except Fail as e:
            raise SetUp(str(e))

    def pause(self, a, b, c, verb):
        for node, path in [(a, f"/api/{verb}/c"), (b, f"/api/{verb}/c"), (c, f"/api/{verb}-all")]:
            status, value = self.rec(verb, node, "POST", path)
            if status != 200 or (isinstance(value, dict) and value.get("success") is False):
                raise SetUp(f"{node.nid} POST {path} answered {status}: {value}")


def online_then_paused(run):
    run.bootnode("bootnode")
    a, b, c = run.start("a"), run.start("b"), run.start("c")
    run.mesh([a, b, c])
    for n in (a, b, c):
        run.host(n)
    want = []
    for n, k in ((a, "a1"), (b, "b1"), (c, "c1")):
        if n.nid == "a":
            run.write("write", n, k)
        else:  # a joiner writes once it holds M's opening operation
            run.rec_until("write", n, "POST", "/api/model/{M}/op",
                          lambda s, v: s == 200 and isinstance(v, dict) and v.get("success") is True,
                          f"{n.nid} never wrote", run.ops["ops"][k])
        want.append(k)
    run.converge("online", [a, b, c], want)
    run.checkpoint("online", [a, b, c])
    for rnd in ("2", "3"):
        run.pause(a, b, c, "pause")
        for n in (a, b, c):
            run.write("paused write", n, n.nid + rnd)
            want.append(n.nid + rnd)
        time.sleep(2)
        run.pause(a, b, c, "resume")
        run.converge(f"returned{rnd}", [a, b, c], want)
        run.checkpoint(f"returned{rnd}", [a, b, c])
    return [a, b, c]


def fresh_late_joiner(run):
    run.bootnode("bootnode")
    a, b = run.start("a"), run.start("b")
    run.mesh([a, b])
    run.host(a)
    run.host(b)
    run.write("write", a, "a1")
    run.converge("a1", [a, b], ["a1"])
    run.write("write", b, "b1")
    run.converge("b1", [a, b], ["a1", "b1"])
    time.sleep(2)
    run.checkpoint("before_c", [a, b])
    c = run.start("c")
    run.mesh([a, b, c])
    run.host(c)
    run.converge("c joined", [a, b, c], ["a1", "b1"])
    run.write("write", c, "c1")
    run.converge("end", [a, b, c], ["a1", "b1", "c1"])
    run.checkpoint("end", [a, b, c])
    return [a, b, c]


def late_joiner_with_history(run):
    boot = run.bootnode("bootnode")
    a, b = run.start("a"), run.start("b")
    run.mesh([a, b])
    run.host(a)
    run.host(b)
    run.write("write", a, "a1")
    run.converge("a1", [a, b], ["a1"])
    run.write("write", b, "b1")
    run.converge("b1", [a, b], ["a1", "b1"])
    boot.stop()
    c = run.start("c")
    run.host(c)
    time.sleep(2)
    wrote, _ = run.try_write("c alone", c, "c1")
    run.rec("c alone", c, "GET", "/api/model/{M}/state")
    run.checkpoint("before_return", [a, b, c])
    run.bootnode("bootnode-again")
    run.mesh([a, b, c])
    run.converge("after_return", [a, b, c], ["a1", "b1", "c1"] if wrote else ["a1", "b1"])
    if not wrote:
        run.write("write", c, "c1")
        run.converge("end", [a, b, c], ["a1", "b1", "c1"])
    run.checkpoint("end", [a, b, c])
    return [a, b, c]


PORT_RE = re.compile(r"(127\.0\.0\.1|0\.0\.0\.0|localhost):\d+")


def normalise(value, key=None):
    if key in VOLATILE:
        return f"<{type(value).__name__}>"
    if isinstance(value, dict):
        return {k: normalise(v, k) for k, v in value.items()}
    if isinstance(value, list):
        return [normalise(v) for v in value]
    if isinstance(value, str):
        return BUFFERED_RE.sub("delivered <n> buffered", PORT_RE.sub(r"\1:<port>", value))
    return value


def entry_view(e, model):
    text = json.dumps(e["body"], sort_keys=True)
    body = json.loads(text.replace(model, "<M>")) if model else e["body"]
    headers = {k: v for k, v in e["headers"]}
    return {"step": e["step"], "node": e["node"], "method": e["method"], "path": e["path"], "status": e["status"],
            "header_names": sorted(headers), "content_type": headers.get("content-type"), "body": normalise(body)}


def first_difference(got, want):
    for i, (g, w) in enumerate(zip(got, want)):
        if g != w:
            keys = [k for k in w if g.get(k) != w.get(k)]
            return f"entry {i} ({w['step']}, {w['node']} {w['method']} {w['path']}) differs in {keys}: " \
                   f"{json.dumps({k: g.get(k) for k in keys})[:600]} against {json.dumps({k: w.get(k) for k in keys})[:600]}"
    if len(got) != len(want):
        return f"{len(got)} entries against {len(want)}"
    return None


def main():
    ap = argparse.ArgumentParser()
    for a in ("out", "ref", "cand", "boot", "mm", "ops"):
        ap.add_argument("--" + a, required=True, type=Path)
    ap.add_argument("--columns", default="ref,cand_unset,cand_off,mixed")
    ap.add_argument("--schedules", default=",".join(SCHEDULES))
    args = ap.parse_args()
    ops = json.loads(args.ops.read_text())
    off = {"MOIRAI_GOVERNANCE": "off"}
    columns = {"ref": {n: (args.ref, {}) for n in "abc"}, "ref2": {n: (args.ref, {}) for n in "abc"},
               "cand_unset": {n: (args.cand, {}) for n in "abc"}, "cand_off": {n: (args.cand, off) for n in "abc"},
               "mixed": {"a": (args.ref, {}), "b": (args.cand, off), "c": (args.ref, {})}}
    names = args.columns.split(",")
    failed = False
    for schedule in args.schedules.split(","):
        views = {}
        for name in names:
            folder = args.out / schedule / name
            run = Run(columns[name], folder, args, ops)
            verdict, ends = None, {}
            try:
                nodes = globals()[schedule](run)
                ends = {n.nid: run.counters(n) for n in nodes}
            except Fail as e:
                verdict = str(e)
            except SetUp as e:
                print(f"GV00 setup {schedule} {name} SETUP: {e}")
                sys.exit(2)
            except (OSError, hc.HTTPException, KeyError, AttributeError, ValueError, TypeError) as e:
                verdict = f"{type(e).__name__}: {e}"
            finally:
                for p in reversed(run.procs):
                    p.stop()
            bad = [f"{nid} {k}={v}" for nid, c in ends.items() for k, v in c.items()
                   if (k in ("foreign_log_refusals", "model_foreign_log_refusals", "refused_lines", "malformed_lines") and v != 0)
                   or (k == "frames_not_hosted" and v != run.hosted_not_hosted.get(nid))
                   or (k == "seen" and any(s != run.model for s in (v or [])))]
            facts = {"verdict": verdict or "converged", "ends": ends, "after_host": run.hosted_not_hosted, "model": run.model}
            (folder / "transcript.json").write_text(json.dumps(run.transcript, indent=1))
            (folder / "facts.json").write_text(json.dumps(facts, indent=1, sort_keys=True))
            judged = name == "mixed"
            why = verdict or ("; ".join(bad) if bad else None)
            print(f"GV00 cluster {schedule} {name} {'PASS' if not why else 'FAIL: ' + why if judged else 'REPORT: ' + why}")
            failed |= judged and why is not None
            if verdict is None:
                views[name] = [entry_view(e, run.model) for e in run.transcript]
            elif name != "mixed":
                failed = True
                print(f"GV00 http {schedule} {name} FAIL: the script did not finish: {verdict}")
        for name in names:
            if name in ("ref", "mixed") or name not in views:
                continue
            if "ref" not in views:
                print(f"GV00 http {schedule} {name} FAIL: no reference transcript")
                failed = True
                continue
            diff = first_difference(views[name], views["ref"])
            print(f"GV00 http {schedule} {name} {'PASS (' + str(len(views['ref'])) + ' entries)' if diff is None else 'FAIL: ' + diff}")
            failed |= diff is not None
    print("GV00 HTTP " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
