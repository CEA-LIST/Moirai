#!/usr/bin/env python3
"""GV.04 check 3 (vault spec/items/GV.04.md): model_node under MOIRAI_GOVERNANCE=lite admits or holds
model ops by the governance fold, on TCP with bootnode discovery, no SESSION_ID, no PEERS. One
genesis (gov_bootstrap --label gv04 --founder a); a admits b and c as members through POST before
any model exists. One model M of json.ecore created by a and joined by the others (POST /api/models),
one put per key from tests/gv00/model-ops.json. Schedules, every wait LIMIT (30 s, GV.00's):

  online_then_paused, fresh_late_joiner, late_joiner_with_history: NW.34's three churn schedules
    (tests/nw34/e2e.rs on akira/moirai-network-nw34, its model_node column) with members from the
    fold, plus: while c is paused or not yet started, a and b fold nothing c lacks (retained_ops);
    the late joiner adopts M by a snapshot from a or b; c's write while it holds only the genesis
    is refused.
  hold_then_release: a and c paused from each other, a admits e (b hears it, c does not), b writes
    b1; c delivers b1 within LIMIT with a still paused, its G now holding e, a "held" decision on
    b's op with a cause in GET /api/governance, held back to 0, and a log line with "held" and
    that cause.
  revoke_silent: c admitted and never started pins a and b (retained_ops == delivered_ops); a
    revokes c, a and b write once more, and within LIMIT both retain at most 2.

Prints "GV04 nodes <schedule> PASS" or "... FAIL: <why>", then "GV04 NODES OK|FAIL"; exit 0 when
all pass, 1 when one fails, 2 on a set-up error. Run it in a network namespace with only loopback.
"""
import argparse, json, re, subprocess, sys, time
from pathlib import Path

sys.dont_write_bytecode = True  # tests/gv00 and tests/gv02 must gain no file
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "gv00"))
sys.path.insert(0, str(HERE.parent / "gv02"))
from http_diff import LIMIT, Fail, Proc, SetUp, free_port, http, until  # noqa: E402 (GV.00's helpers)
from gov_nodes import converge as g_converge, view  # noqa: E402 (GV.02's G read-out checks)

LOG_ID = "000000000000000000000000000047a4"
FOLD = {"a": "admin", "b": "member", "c": "member"}
SCHEDULES = ["online_then_paused", "fresh_late_joiner", "late_joiner_with_history", "hold_then_release", "revoke_silent"]


class Run:
    def __init__(self, args, folder, genesis, ops):
        self.args, self.folder, self.genesis = args, folder, genesis
        self.ops, self.digest = ops["ops"], ops["digest"]
        self.boot_port, self.procs, self.model = free_port(), [], None

    def bootnode(self, name="bootnode"):
        p = Proc(self.args.boot, self.folder, name, {"BOOTNODE_PORT": str(self.boot_port)})
        self.procs.append(p)
        try:
            until(lambda: http(self.boot_port, "GET", "/health")[0] == 200 or None, "the bootnode /health")
        except Fail as e:
            raise SetUp(f"{e}\n{p.tail()}")
        return p

    def start(self, nid):
        env = {"REPLICA_ID": nid, "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID,
               "MOIRAI_TRANSPORT": "tcp", "HOSTNAME": "127.0.0.1", "RECONCILE_SECS": "1",
               "BOOTNODE_URL": f"http://127.0.0.1:{self.boot_port}", "METAMODEL_DIR": str(self.args.mm),
               "MOIRAI_GOVERNANCE": "lite", "MOIRAI_GOVERNANCE_GENESIS": str(self.genesis)}
        p = Proc(self.args.node, self.folder, nid, env)
        self.procs.append(p)
        p.nid = nid
        p.port = p.http_port()
        until(lambda: http(p.port, "GET", "/api/health")[0] == 200 or None, f"{nid} /api/health")
        return p

    def stop(self):
        for p in reversed(self.procs):
            p.stop()

    def mesh(self, nodes):
        def ok():
            for n in nodes:
                listed = {p.get("id"): p.get("status") for p in http(n.port, "GET", "/api/peers")[2].get("peers", [])}
                if any(listed.get(o.nid) != "Connected" for o in nodes if o is not n):
                    return None
            return True
        until(ok, "mesh of " + ",".join(n.nid for n in nodes))

    def link(self, n, path):
        status, _, v = http(n.port, "POST", path)
        if status != 200 or (isinstance(v, dict) and v.get("success") is False):
            raise SetUp(f"{n.nid} POST {path} answered {status}: {v}")

    def gov_op(self, n, verb, body):
        status, _, v = http(n.port, "POST", f"/api/governance/{verb}", body)
        if status != 200 or not isinstance(v, dict) or v.get("success") is not True:
            raise Fail(f"{n.nid} POST /api/governance/{verb} {body} answered {status}: {str(v)[:200]}")

    def admits(self, a, nodes):
        for who in ("b", "c"):
            self.gov_op(a, "admit", {"principal": who, "role": "member"})
        g_converge(nodes, FOLD, 1, "the admits of b and c did not reach " + ",".join(n.nid for n in nodes))

    def host(self, n):
        body = {"metamodel_id": self.digest} if self.model is None else {"model_id": self.model, "metamodel_id": self.digest}
        status, _, v = http(n.port, "POST", "/api/models", body)
        if not 200 <= status < 300:
            raise Fail(f"{n.nid} POST /api/models answered {status}: {str(v)[:200]}")
        if self.model is None:
            self.model = v["model_id"]

    def try_write(self, n, key):
        status, _, v = http(n.port, "POST", f"/api/model/{self.model}/op", self.ops[key])
        return status == 200 and isinstance(v, dict) and v.get("success") is True, v

    def write(self, n, key, wait=False):
        if wait:  # a joiner writes once it holds M's Install
            until(lambda: self.try_write(n, key)[0] or None, f"{n.nid} could not write {key}")
            return
        ok, v = self.try_write(n, key)
        if not ok:
            raise Fail(f"{n.nid} refused {key}: {str(v)[:200]}")

    def keys(self, n):
        status, _, v = http(n.port, "GET", f"/api/model/{self.model}/state")
        if status != 200:
            raise Fail(f"{n.nid} GET M state answered {status}")
        return sorted(v.keys()) if isinstance(v, dict) else []

    def converge(self, nodes, want):
        want = sorted(want)
        try:
            until(lambda: all(self.keys(n) == want for n in nodes) or None, f"not converged on {want}")
        except Fail as e:
            raise Fail(f"{e}: " + ", ".join(f"{n.nid} {self.keys(n)}" for n in nodes))

    def metrics(self, n):
        return http(n.port, "GET", f"/api/model/{self.model}/metrics")[2]


def pinned(run, nodes, why):
    for n in nodes:
        m = run.metrics(n)
        if not (isinstance(m.get("delivered_ops"), int) and m["delivered_ops"] >= 3 and m.get("retained_ops") == m["delivered_ops"]):
            raise Fail(f"{n.nid} folded ops {why}: {m}")


def online_then_paused(run):
    run.bootnode()
    a, b, c = run.start("a"), run.start("b"), run.start("c")
    run.mesh([a, b, c])
    run.admits(a, [a, b, c])
    for n in (a, b, c):
        run.host(n)
    want = []
    for n, k in ((a, "a1"), (b, "b1"), (c, "c1")):
        run.write(n, k, wait=n is not a)
        want.append(k)
    run.converge([a, b, c], want)
    for rnd in ("2", "3"):
        for n, path in ((a, "/api/pause/c"), (b, "/api/pause/c"), (c, "/api/pause-all")):
            run.link(n, path)
        for n in (a, b, c):
            run.write(n, n.nid + rnd)
            want.append(n.nid + rnd)
        time.sleep(2)
        for n in (a, b):
            m = run.metrics(n)
            if not (isinstance(m.get("retained_ops"), int) and m["retained_ops"] >= 2):
                raise Fail(f"round {rnd}: {n.nid} folded a{rnd} or b{rnd} while c, paused, lacks them: {m}")
        for n, path in ((a, "/api/resume/c"), (b, "/api/resume/c"), (c, "/api/resume-all")):
            run.link(n, path)
        run.converge([a, b, c], want)
    for n in (a, b, c):
        if n.child.poll() is not None:
            raise Fail(f"{n.nid} exited with {n.child.returncode}")


def fresh_late_joiner(run):
    run.bootnode()
    a, b = run.start("a"), run.start("b")
    run.mesh([a, b])
    run.admits(a, [a, b])
    run.host(a)
    run.host(b)
    run.write(a, "a1")
    run.converge([a, b], ["a1"])
    run.write(b, "b1", wait=True)
    run.converge([a, b], ["a1", "b1"])
    time.sleep(2)
    pinned(run, (a, b), "while the admitted member c is offline")
    c = run.start("c")
    run.mesh([a, b, c])
    g_converge([a, b, c], FOLD, 1, "the late joiner c did not take G")
    run.host(c)
    run.converge([a, b, c], ["a1", "b1"])
    if not re.search(rf"adopted state from [ab] for log {re.escape(run.model)}\b", c.log.read_text(errors="replace")):
        raise Fail("c converged on M without adopting a snapshot of it from a or b")
    run.write(c, "c1", wait=True)
    run.converge([a, b, c], ["a1", "b1", "c1"])


def late_joiner_with_history(run):
    boot = run.bootnode()
    a, b = run.start("a"), run.start("b")
    run.mesh([a, b])
    run.admits(a, [a, b])
    run.host(a)
    run.host(b)
    run.write(a, "a1")
    run.converge([a, b], ["a1"])
    run.write(b, "b1", wait=True)
    run.converge([a, b], ["a1", "b1"])
    boot.stop()
    c = run.start("c")
    run.host(c)
    time.sleep(2)
    wrote, answer = run.try_write(c, "c1")
    if wrote:
        raise Fail(f"c, holding only the genesis, wrote c1: {str(answer)[:200]}")
    if run.keys(c):
        raise Fail(f"c alone serves {run.keys(c)}")
    run.bootnode("bootnode-again")
    run.mesh([a, b, c])
    g_converge([a, b, c], FOLD, 1, "c did not take G once the bootnode returned")
    run.converge([a, b, c], ["a1", "b1"])
    run.write(c, "c1", wait=True)
    run.converge([a, b, c], ["a1", "b1", "c1"])


def hold_then_release(run):
    run.bootnode()
    a, b, c = run.start("a"), run.start("b"), run.start("c")
    run.mesh([a, b, c])
    run.admits(a, [a, b, c])
    for n in (a, b, c):
        run.host(n)
    run.write(a, "a1")
    run.converge([a, b, c], ["a1"])
    run.link(a, "/api/pause/c")
    run.link(c, "/api/pause/a")
    run.gov_op(a, "admit", {"principal": "e", "role": "member"})
    until(lambda: view(b)[1].get("e") == "member" or None, "b did not hear e's admission")
    if "e" in view(c)[1]:
        raise SetUp("c heard e's admission while paused from a")
    run.write(b, "b1")
    try:
        until(lambda: ("b1" in run.keys(c) and "e" in view(c)[1]) or None, "released")
    except Fail:
        raise Fail(f"c did not deliver b1 with its G caught up from b while a stayed paused: c serves {run.keys(c)}, "
                   f"c's fold {view(c)[1]}")
    gv = http(c.port, "GET", "/api/governance")[2]
    decisions = gv.get("decisions") if isinstance(gv, dict) else None
    held = [d for d in decisions or [] if isinstance(d, dict) and d.get("log") == run.model
            and d.get("origin") == "b" and d.get("decision") == "held"]
    if not held or not all(isinstance(d.get("cause"), str) and d["cause"] for d in held):
        raise Fail(f"c has no held decision with a cause on b's op: decisions {str(decisions)[:300]}")
    adm = (gv.get("admission") or {}).get(run.model) if isinstance(gv, dict) else None
    if not isinstance(adm, dict) or adm.get("held") != 0:
        raise Fail(f"c's admission for M after the release is {adm}, not held 0")
    cause = held[0]["cause"]
    if not any("held" in line and cause in line for line in c.log.read_text(errors="replace").splitlines()):
        raise Fail(f"c's log has no line holding 'held' and the cause {cause!r}")
    run.link(a, "/api/resume/c")
    run.link(c, "/api/resume/a")
    run.converge([a, b, c], ["a1", "b1"])


def revoke_silent(run):
    run.bootnode()
    a, b = run.start("a"), run.start("b")
    run.mesh([a, b])
    run.admits(a, [a, b])
    run.host(a)
    run.host(b)
    run.write(a, "a1")
    run.converge([a, b], ["a1"])
    run.write(b, "b1", wait=True)
    run.converge([a, b], ["a1", "b1"])
    time.sleep(2)
    pinned(run, (a, b), "while the admitted member c never started")
    run.gov_op(a, "revoke", {"principal": "c"})
    g_converge([a, b], {"a": "admin", "b": "member"}, 1, "c's revoke did not reach b")
    run.write(a, "a2")
    run.converge([a, b], ["a1", "a2", "b1"])
    run.write(b, "b2")
    run.converge([a, b], ["a1", "a2", "b1", "b2"])

    def moved():
        ms = [run.metrics(n) for n in (a, b)]
        return all(isinstance(m.get("retained_ops"), int) and m["retained_ops"] <= 2 and m.get("delivered_ops", 0) >= 5
                   for m in ms) or None
    try:
        until(moved, "frontier")
    except Fail:
        raise Fail(f"c's revoke did not move the frontier: a {run.metrics(a)}, b {run.metrics(b)}")


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--boot", "--bootstrap", "--mm", "--ops"):
        ap.add_argument(flag, type=Path, required=True)
    ap.add_argument("--only", default="")
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    minted = subprocess.run([str(args.bootstrap), "--label", "gv04", "--founder", "a"], capture_output=True, text=True)
    if minted.returncode != 0:
        print(f"GV04 setup SETUP: gov_bootstrap: {minted.stderr[-300:]}")
        sys.exit(2)
    genesis = args.out / "genesis.json"
    genesis.write_text(json.dumps(json.loads(minted.stdout)["genesis"]))
    ops = json.loads(args.ops.read_text())
    failed = False
    for schedule in SCHEDULES:
        if args.only and schedule not in args.only.split(","):
            continue
        run = Run(args, args.out / schedule, genesis, ops)
        why = None
        try:
            globals()[schedule](run)
        except Fail as e:
            why = str(e)
        except SetUp as e:
            run.stop()
            print(f"GV04 setup {schedule} SETUP: {e}")
            sys.exit(2)
        except (OSError, KeyError, AttributeError, ValueError, TypeError) as e:
            why = f"{type(e).__name__}: {e}"
        finally:
            run.stop()
        print(f"GV04 nodes {schedule} {'PASS' if why is None else 'FAIL: ' + why[:700]}", flush=True)
        failed |= why is not None
    print("GV04 NODES " + ("FAIL" if failed or args.only else "OK"))
    sys.exit(1 if failed or args.only else 0)


if __name__ == "__main__":
    main()
