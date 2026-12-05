#!/usr/bin/env python3
"""GV.22 end to end (vault spec/items/GV.22.md): governance catch-up of a signed model_node in Zenoh client mode.
Three model_node processes, MOIRAI_GOVERNANCE=signed, MOIRAI_TRANSPORT=zenoh, ZENOH_MODE=client, each a client of one
in-tree moirai-router (multicast scouting off), all on loopback. Keys from gov_bootstrap seeds (test seeds only). One
model M of json.ecore, one put per key from tests/gv00/model-ops.json. BOUND is 10 s (ten GOV_RETRY intervals).

  frontier_gap: genesis founder a, members b and c, M with a1 on all three. a pauses c on its side and admits e;
    b stores it, c does not (else SETUP). a resumes c, which asks c for a delta of every log with a history, its
    governance frontier with it. Within BOUND of that resume, c lists e a member.
  relay_absent (R6 (d)): as frontier_gap up to e's admission, a still pausing c. c pauses b on its side, b writes b1
    (whose cut names e's admission), a serves it, c keeps it buffered. b is stopped with SIGSTOP (its Zenoh token
    stays, so a send to it succeeds and nothing answers), then c resumes b and holds b1 awaiting governance ops
    (admission held >= 1 and e unknown, else SETUP). a resumes c. Within BOUND of that resume: c lists e a member,
    c's admission for M has held 0 and fenced 0, and c's state, delivered frontier (GET /api/model/M/version) and
    delivered_ops equal a's; 2 s later they still do and c holds nothing (b1 delivered once).
  late_approved (R6 (b)): genesis founder a, member b; c holds no admission in it. M with a1 and b1 on a and b. a
    admits c while c is not running (b stores it). c starts from that genesis and joins M by id. Within BOUND of the
    join: c lists itself a member; within BOUND after: c serves M as a does; then c's write c1 is accepted within 2 s
    of tries, and a and b serve c1 within BOUND.

Prints "GV22 nodes <case> PASS (...)" or "... FAIL: <why>", then "GV22 NODES OK|FAIL"; exit 0 when all pass, 1 when
one fails, 2 on a set-up error. --cases runs a comma list only and never exits 0 (arms). Run it in a network namespace
with only loopback.
"""
import argparse, json, os, signal, subprocess, sys, time
from pathlib import Path

sys.dont_write_bytecode = True  # the earlier items' folders must gain no file
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "gv00"))
from http_diff import Fail, Proc, SetUp, free_port, http, until  # noqa: E402 (GV.00's helpers)

LOG_ID = "00000000000000000000000000006022"
BOUND = 10.0
CASES = ["frontier_gap", "relay_absent", "late_approved"]
ID = {}  # seed -> the display id its key answers to


def need(ok, why):
    if not ok:
        raise Fail(why)


def within(probe, seconds, why):
    """probe() until it is not None, for at most seconds; its value and the time taken."""
    start, last = time.monotonic(), "no answer yet"
    while True:
        try:
            got = probe()
            if got is not None:
                return got, time.monotonic() - start
        except (OSError, ValueError, KeyError, TypeError, AttributeError, Fail) as e:
            last = str(e)
        if time.monotonic() - start > seconds:
            raise Fail(f"{why} within {seconds:.0f} s: {last}")
        time.sleep(0.1)


class Run:
    def __init__(self, args, folder, genesis):
        self.args, self.folder, self.genesis = args, folder, genesis
        self.procs, self.model = [], None
        self.ops, self.digest = args.ops_doc["ops"], args.ops_doc["digest"]
        self.router = Proc(args.router, folder, "router", {"LISTEN_PORT": str(free_port())})
        self.procs.append(self.router)
        try:
            self.router_port = until(lambda: int(json.loads(self.router.ports.read_text())["listen_port"]), "the router's PORTS_FILE")
        except Fail as e:
            raise SetUp(f"{e}\n{self.router.tail()}")

    def start(self, seed):
        env = {"REPLICA_ID": ID[seed], "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID,
               "MOIRAI_TRANSPORT": "zenoh", "ZENOH_ROUTER": f"tcp/127.0.0.1:{self.router_port}", "ZENOH_MODE": "client",
               "METAMODEL_DIR": str(self.args.mm), "MOIRAI_GOVERNANCE": "signed",
               "MOIRAI_GOVERNANCE_GENESIS": str(self.genesis), "MOIRAI_GOV_SEED": seed, "LISTEN_PORT": str(free_port())}  # a client binds none, yet must be given one
        p = Proc(self.args.node, self.folder, seed, env)
        self.procs.append(p)
        p.seed, p.wire = seed, ID[seed]
        p.port = p.http_port()
        until(lambda: http(p.port, "GET", "/api/health")[0] == 200 or None, f"{seed} /api/health")
        return p

    def stop(self):
        for p in reversed(self.procs):
            if p.child.poll() is None:
                os.kill(p.child.pid, signal.SIGCONT)
            p.stop()

    def mesh(self, nodes):
        def ok():
            for n in nodes:
                listed = {p.get("id"): p.get("status") for p in http(n.port, "GET", "/api/peers")[2].get("peers", [])}
                if any(listed.get(o.wire) != "Connected" for o in nodes if o is not n):
                    return None
            return True
        try:
            until(ok, "mesh of " + ",".join(n.seed for n in nodes))
        except Fail as e:
            raise SetUp(str(e))

    def post(self, n, path, body=None, setup=True):
        status, _, v = http(n.port, "POST", path, body)
        if status != 200 or (isinstance(v, dict) and v.get("success") is False):
            raise (SetUp if setup else Fail)(f"{n.seed} POST {path} answered {status}: {str(v)[:300]}")
        return v

    def host(self, n):
        body = {"metamodel_id": self.digest} if self.model is None else {"model_id": self.model, "metamodel_id": self.digest}
        status, _, v = http(n.port, "POST", "/api/models", body)
        if not 200 <= status < 300:
            raise SetUp(f"{n.seed} POST /api/models answered {status}: {str(v)[:200]}")
        if self.model is None:
            self.model = v["model_id"]

    def try_write(self, n, key):
        status, _, v = http(n.port, "POST", f"/api/model/{self.model}/op", self.ops[key])
        return status == 200 and isinstance(v, dict) and v.get("success") is True, f"{status} {str(v)[:200]}"

    def write(self, n, key):
        try:
            until(lambda: self.try_write(n, key)[0] or None, f"{n.seed} writing {key}")
        except Fail as e:
            raise SetUp(str(e))

    def state(self, n):
        status, _, v = http(n.port, "GET", f"/api/model/{self.model}/state")
        need(status == 200, f"{n.seed} GET M state answered {status}")
        return v

    def keys(self, n):
        v = self.state(n)
        return sorted(v) if isinstance(v, dict) else []

    def converge(self, nodes, want):
        try:
            until(lambda: all(self.keys(n) == sorted(want) for n in nodes) or None, f"converging on {want}")
        except Fail as e:
            raise SetUp(f"{e}: " + ", ".join(f"{n.seed} {self.keys(n)}" for n in nodes))

    def reads(self, n):
        """What n has delivered of M: its state, its delivered frontier, its delivered_ops."""
        status, _, frontier = http(n.port, "GET", f"/api/model/{self.model}/version")
        need(status == 200, f"{n.seed} GET M version answered {status}: {str(frontier)[:200]}")
        metrics = http(n.port, "GET", f"/api/model/{self.model}/metrics")[2]
        return self.state(n), frontier, metrics.get("delivered_ops")


def gov(n):
    status, _, v = http(n.port, "GET", "/api/governance")
    need(status == 200 and isinstance(v, dict) and v.get("mode") == "signed", f"{n.seed} GET /api/governance answered {status}: {str(v)[:200]}")
    return v


def members(n):
    return {m["id"]: str(m["role"]).lower() for m in gov(n).get("members") or []}


def admission(n, model):
    entry = (gov(n).get("admission") or {}).get(model)
    return entry if isinstance(entry, dict) else {}


def buffered(n, peer):
    peers = http(n.port, "GET", "/api/peers")[2].get("peers", [])
    return next((p.get("buffered", 0) for p in peers if p.get("id") == peer), 0)


def founded(run):
    """a, b and c of the genesis that admits b and c, meshed, with M and a1 on all three."""
    a, b, c = run.start("a"), run.start("b"), run.start("c")
    run.mesh([a, b, c])
    for n in (a, b, c):
        try:
            until(lambda: members(n) == {ID["a"]: "admin", ID["b"]: "member", ID["c"]: "member"} or None, f"{n.seed}'s fold")
        except Fail as e:
            raise SetUp(str(e))
    run.host(a)
    run.host(b)
    run.host(c)
    run.write(a, "a1")
    run.converge([a, b, c], ["a1"])
    return a, b, c


def g_prime(run, a, b, c):
    """G': a, with c paused on its side, admits e; b stores it, c does not."""
    run.post(a, f"/api/pause/{c.wire}")
    run.post(a, "/api/governance/admit", {"principal": ID["e"], "role": "member"})
    try:
        until(lambda: ID["e"] in members(b) or None, "b storing e's admission")
    except Fail as e:
        raise SetUp(str(e))
    if ID["e"] in members(c):
        raise SetUp("c stored e's admission while a had it paused")


def frontier_gap(run):
    a, b, c = founded(run)
    g_prime(run, a, b, c)
    run.post(a, f"/api/resume/{c.wire}")
    try:
        _, took = within(lambda: ID["e"] in members(c) or None, BOUND, "c taking e's admission once a resumed it")
    except Fail as e:
        raise Fail(f"{e}; c's members {sorted(members(c).values())}")
    return f"c lists e {took:.1f} s after a resumed it"


def relay_absent(run):
    a, b, c = founded(run)
    g_prime(run, a, b, c)
    # b1 names G'; c keeps it buffered while b is reachable, then b is stopped.
    run.post(c, f"/api/pause/{b.wire}")
    run.write(b, "b1")
    run.converge([a], ["a1", "b1"])
    try:
        until(lambda: buffered(c, b.wire) >= 1 or None, "c buffering b's frames")
    except Fail as e:
        raise SetUp(str(e))
    os.kill(b.child.pid, signal.SIGSTOP)
    run.post(c, f"/api/resume/{b.wire}")
    try:
        until(lambda: (admission(c, run.model).get("held") or 0) >= 1 or None, "c holding b1")
    except Fail as e:
        raise SetUp(f"{e}; c's admission {admission(c, run.model)}, c serves {run.keys(c)}")
    if ID["e"] in members(c):
        raise SetUp("c stored e's admission before a resumed it")
    run.post(a, f"/api/resume/{c.wire}")

    def caught_up():
        adm = admission(c, run.model)
        if ID["e"] not in members(c) or adm.get("held") != 0 or adm.get("fenced") != 0:
            return None
        mine, theirs = run.reads(c), run.reads(a)
        return mine if mine == theirs else None
    try:
        _, took = within(caught_up, BOUND, "c taking e's admission and delivering b1 once a resumed it")
    except Fail as e:
        raise Fail(f"{e}; c's fold has e: {ID['e'] in members(c)}, c's admission {admission(c, run.model)}, "
                   f"c reads {run.reads(c)}, a reads {run.reads(a)}")
    time.sleep(2)
    mine, theirs = run.reads(c), run.reads(a)
    need(mine == theirs, f"2 s after the catch-up c reads {mine}, a reads {theirs}")
    need(admission(c, run.model).get("held") == 0, f"c holds again: {admission(c, run.model)}")
    return f"caught up {took:.1f} s after a resumed c; c reads {mine}"


def late_approved(run):
    a, b = run.start("a"), run.start("b")
    run.mesh([a, b])
    for n in (a, b):
        try:
            until(lambda: members(n) == {ID["a"]: "admin", ID["b"]: "member"} or None, f"{n.seed}'s fold")
        except Fail as e:
            raise SetUp(str(e))
    run.host(a)
    run.host(b)
    run.write(a, "a1")
    run.write(b, "b1")
    run.converge([a, b], ["a1", "b1"])
    run.post(a, "/api/governance/admit", {"principal": ID["c"], "role": "member"})
    try:
        until(lambda: members(b).get(ID["c"]) == "member" or None, "b storing c's admission")
    except Fail as e:
        raise SetUp(str(e))
    c = run.start("c")
    run.host(c)
    try:
        _, t_member = within(lambda: members(c).get(ID["c"]) == "member" or None, BOUND, "c listing itself a member")
        _, t_state = within(lambda: run.state(c) == run.state(a) or None, BOUND, "c serving M as a does")
    except Fail as e:
        raise Fail(f"{e}; c's fold {members(c)}, c serves {run.keys(c)}")
    tries = []
    _, t_write = within(lambda: (tries.append(run.try_write(c, "c1")) or tries[-1][0]) or None, 2, "c's write c1 accepted")
    try:
        _, t_reach = within(lambda: ("c1" in run.keys(a) and "c1" in run.keys(b)) or None, BOUND, "a and b serving c1")
    except Fail as e:
        raise Fail(f"{e}; a serves {run.keys(a)}, b serves {run.keys(b)}")
    return (f"member after {t_member:.1f} s, M after {t_state:.1f} s more, c1 accepted after {len(tries)} tries, "
            f"at a and b {t_reach:.1f} s later")


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--router", "--bootstrap", "--mm", "--ops"):
        ap.add_argument(flag, type=Path, required=True)
    ap.add_argument("--cases", default="")
    args = ap.parse_args()
    cases = [c for c in args.cases.split(",") if c] or CASES
    if any(c not in CASES for c in cases):
        print(f"GV22 setup SETUP: unknown case in {cases}")
        sys.exit(2)
    args.out.mkdir(parents=True, exist_ok=True)
    args.ops_doc = json.loads(args.ops.read_text())

    def mint(*flags):
        out = subprocess.run([str(args.bootstrap), "--mode", "signed", "--label", "gv22", "--founder", "a", *flags],
                             capture_output=True, text=True)
        try:
            doc = json.loads(out.stdout)
            ID["a"] = doc["founder"]
            ID.update({row["seed"]: row["id"] for row in doc["members"]})
            if out.returncode != 0:
                raise ValueError(out.stderr[-300:])
        except (ValueError, KeyError, TypeError) as e:
            print(f"GV22 setup SETUP: gov_bootstrap {flags}: {e}")
            sys.exit(2)
        return doc
    mint("--member", "b", "--member", "c", "--member", "e")  # the ids only
    if sorted(ID) != ["a", "b", "c", "e"] or any(len(v) != 64 for v in ID.values()):
        print(f"GV22 setup SETUP: ids {ID}")
        sys.exit(2)
    genesis = {}
    for case, flags in (("frontier_gap", ("--member", "b", "--member", "c")), ("relay_absent", ("--member", "b", "--member", "c")),
                        ("late_approved", ("--member", "b"))):
        doc = mint(*flags)
        path = args.out / f"{case}.genesis.json"
        path.write_text(json.dumps({"genesis": doc["genesis"], "ops": doc["ops"]}))
        genesis[case] = path
    failed = False
    for case in cases:
        run = None
        why = detail = None
        try:
            run = Run(args, args.out / case, genesis[case])
            detail = globals()[case](run)
        except Fail as e:
            why = str(e)
        except SetUp as e:
            if run:
                run.stop()
            print(f"GV22 setup {case} SETUP: {str(e)[:900]}", flush=True)
            sys.exit(2)
        except (OSError, KeyError, AttributeError, ValueError, TypeError) as e:
            why = f"{type(e).__name__}: {e}"
        finally:
            if run:
                run.stop()
        print(f"GV22 nodes {case} " + (f"PASS ({detail})" if why is None else "FAIL: " + why[:900]), flush=True)
        failed |= why is not None
    print("GV22 NODES " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed or args.cases else 0)


if __name__ == "__main__":
    main()
