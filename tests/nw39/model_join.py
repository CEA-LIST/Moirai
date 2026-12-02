#!/usr/bin/env python3
"""NW.39 model_join (vault spec/items/NW.39.md): a model_node started with BOOTNODE_URL and no PEERS
(nor PEERS_FILE) refuses every local write on its hosted model logs, with a cause naming the
session join that its log also carries, until it joins by NW.37's rule (J1: three rosters naming no
other peer; J2: it adopted a peer's state or had a delta request answered, on any hosted log).

The rig is GV.00's (tests/gv00/http_diff.py, imported, its text unchanged): model_node on TCP,
RECONCILE_SECS=1, a real moirai-bootnode, M of json.ecore created by POST /api/models, one put per
key from tests/gv00/model-ops.json. Probes of a local write: create (POST /api/models with the
metamodel id only, the Install of a new log), op (POST /api/model/M/op) and ops (POST
/api/model/M/ops). A join by id (POST /api/models with model_id) writes nothing and must be
accepted while unjoined. A refusal "names the join" when its message (or error) holds both "join"
and "session" (any case) and that text is, verbatim, in a line of the node's log.

Schedules, every wait LIMIT (30 s) unless stated:
  lone_first        a alone: its create of M and its write a1 accepted within 5 s of its
                    /api/health answer; every refusal on the way names the join.
  held_peer         a creates M, writes a1 and is stopped (SIGSTOP); c starts and lists a; c's join
                    of M by id is accepted; 1.5 s and 3 s later c's create, op c1 and ops c1 are each
                    refused naming the join; a continues; c writes c1; a and c serve {a1, c1}.
  race              10 trials: a and b started at once on a fresh bootnode; a creates M, b joins it
                    by id, a writes a1 and b b1 (each retried), both serve {a1, b1}.
  bootnode_restart  3 trials: a and b hold M with {a1, b1}; the bootnode stops; c starts, finds
                    nobody, joins M by id; a and b are held just before their next re-registration
                    (NW.37's hold: the next "bootnode register failed" line, 900 ms, SIGSTOP); the
                    bootnode restarts empty; once its roster names c (and neither a nor b), 200 ms
                    later c's create is refused naming the join; a and b continue; c writes c1; a,
                    b and c serve {a1, b1, c1}.
  with_peers        PEERS set (b at a closed port) beside BOOTNODE_URL, and a node with neither: the
                    first create and the first write a1 are accepted, no retry.
  modes             held_peer's create probe with MOIRAI_GOVERNANCE off, lite and signed (genesis
                    from gov_bootstrap --label nw39 --founder a --member c, signed with --mode
                    signed and deterministic test seeds): refused naming the join while a is
                    stopped; within LIMIT of a's return c's create is no longer refused naming it.

Prints "NW39 <schedule> PASS <n>/<N>" or "NW39 <schedule> FAIL <n>/<N>: <why>", then
"NW39 MODEL_JOIN OK|FAIL"; facts to <out>/facts.json. Exit 0 when all pass, 1 when one fails, 2 on a
set-up error. Run it in a network namespace with only loopback (the bootnode binds 0.0.0.0).
"""
import argparse, json, signal, subprocess, sys, time
from pathlib import Path

sys.dont_write_bytecode = True  # tests/gv00 must gain no file
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "gv00"))
from http_diff import LIMIT, Fail, Proc, SetUp, free_port, http, until  # noqa: E402 (GV.00's rig)

LOG_ID = "000000000000000000000000000003a9"
SESSION = "nw39"
LONE = 5.0
SCHEDULES = ["lone_first", "held_peer", "race", "bootnode_restart", "with_peers", "modes"]


class Rig:
    def __init__(self, args, folder, boot_port=None):
        self.args, self.folder, self.procs = args, folder, []
        self.boot_port = boot_port or free_port()
        self.ops, self.digest = args.model_ops["ops"], args.model_ops["digest"]

    def bootnode(self, name="bootnode"):
        p = Proc(self.args.boot, self.folder, name, {"BOOTNODE_PORT": str(self.boot_port)})
        self.procs.append(p)
        try:
            until(lambda: http(self.boot_port, "GET", "/health")[0] == 200 or None, "the bootnode /health")
        except Fail as e:
            raise SetUp(f"{e}\n{p.tail()}")
        return p

    def launch(self, nid, extra=None, boot=True):
        env = {"REPLICA_ID": nid, "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID,
               "MOIRAI_TRANSPORT": "tcp", "HOSTNAME": "127.0.0.1", "RECONCILE_SECS": "1", "SESSION_ID": SESSION,
               "METAMODEL_DIR": str(self.args.mm)}
        if boot:
            env["BOOTNODE_URL"] = f"http://127.0.0.1:{self.boot_port}"
        env.update(extra or {})
        env = {k: v for k, v in env.items() if v is not None}  # None unsets (SESSION_ID under governance)
        p = Proc(self.args.node, self.folder, nid, env)
        self.procs.append(p)
        p.nid, p.wire = nid, env["REPLICA_ID"]
        return p

    def ready(self, p):
        p.port = p.http_port()
        try:
            until(lambda: http(p.port, "GET", "/api/health")[0] == 200 or None, f"{p.nid} /api/health")
        except Fail as e:
            raise SetUp(str(e))
        p.health_at = time.monotonic()
        return p

    def start(self, nid, extra=None, boot=True):
        return self.ready(self.launch(nid, extra, boot))

    def stop(self):
        for p in reversed(self.procs):
            if p.child.poll() is None:
                p.child.send_signal(signal.SIGCONT)
            p.stop()

    # -- writes: each returns (accepted, answer)
    def create(self, n):
        status, _, v = http(n.port, "POST", "/api/models", {"metamodel_id": self.digest})
        return 200 <= status < 300, v

    def op(self, n, m, key):
        status, _, v = http(n.port, "POST", f"/api/model/{m}/op", self.ops[key])
        return status == 200 and isinstance(v, dict) and v.get("success") is True, v

    def batch(self, n, m, key):
        status, _, v = http(n.port, "POST", f"/api/model/{m}/ops", {"ops": [self.ops[key]]})
        return status == 200, v

    def join_by_id(self, n, m):
        status, _, v = http(n.port, "POST", "/api/models", {"model_id": m, "metamodel_id": self.digest})
        if not 200 <= status < 300:
            raise Fail(f"{n.nid}'s join of M by id (no write) answered {status}: {str(v)[:300]}")

    def keys(self, n, m):
        status, _, v = http(n.port, "GET", f"/api/model/{m}/state")
        if status != 200:
            raise Fail(f"{n.nid} GET M state answered {status}")
        return sorted(v.keys()) if isinstance(v, dict) else []

    def converge(self, nodes, m, want):
        want = sorted(want)
        try:
            until(lambda: all(self.keys(n, m) == want for n in nodes) or None, f"not converged on {want}")
        except Fail as e:
            raise Fail(f"{e}: " + ", ".join(f"{n.nid} {self.keys(n, m)}" for n in nodes))

    def lists(self, n, wire):
        def probe():
            peers = http(n.port, "GET", "/api/peers")[2].get("peers", [])
            return True if any(p.get("id") == wire for p in peers) else None
        try:
            until(probe, f"{n.nid} never listed {wire[:12]} on /api/peers")
        except Fail as e:
            raise SetUp(str(e))

    def roster(self):
        return [p.get("id") for p in http(self.boot_port, "GET", f"/session/{SESSION}/peers")[2].get("peers", [])]


def cause(v):
    return str(v.get("message") or v.get("error") or "") if isinstance(v, dict) else str(v)


def names_join(v):
    c = cause(v).lower()
    return "join" in c and "session" in c


def join_refused(n, what, accepted, v):
    """A refused write whose cause names the session join, and that cause in the node's log."""
    if accepted:
        raise Fail(f"{n.nid}'s {what} was accepted, not refused: {str(v)[:300]}")
    if not names_join(v):
        raise Fail(f"{n.nid}'s refusal of {what} does not name the session join: {str(v)[:300]}")
    time.sleep(0.2)
    if cause(v) not in n.log.read_text(errors="replace"):
        raise Fail(f"{n.nid}'s log does not carry the refusal of {what}: {cause(v)[:200]}")


def retry(n, what, write, limit=LIMIT, judged=True, since=None):
    """Retry a write every 100 ms until accepted within limit (from since); when judged, every
    refusal on the way names the join. Returns (answer, refusals, seconds)."""
    t0 = since if since is not None else time.monotonic()
    refusals = 0
    while True:
        ok, v = write()
        if ok:
            return v, refusals, round(time.monotonic() - t0, 3)
        if judged:
            join_refused(n, what, ok, v)
        refusals += 1
        if time.monotonic() - t0 > limit:
            raise Fail(f"{n.nid} never had {what} accepted within {limit:.0f} s: {str(v)[:300]}")
        time.sleep(0.1)


def joined(n):
    for line in n.log.read_text(errors="replace").splitlines():
        if "joined:" in line:
            return line[:200]
    return None


def hold_before_register(n):
    """NW.37's hold: wait for n's next failed re-registration, 900 ms, then SIGSTOP."""
    k = n.log.read_text(errors="replace").count("bootnode register failed")
    try:
        until(lambda: n.log.read_text(errors="replace").count("bootnode register failed") > k or None,
              f"{n.nid} logged no failed re-registration")
    except Fail as e:
        raise SetUp(str(e))
    time.sleep(0.9)
    n.child.send_signal(signal.SIGSTOP)


def lone_first(rig, facts):
    rig.bootnode()
    a = rig.start("a")
    v, r1, _ = retry(a, "create of M", lambda: rig.create(a), LONE, since=a.health_at)
    m = v["model_id"]
    _, r2, s = retry(a, "op a1", lambda: rig.op(a, m, "a1"), LONE, since=a.health_at)
    facts.update(refusals=r1 + r2, seconds_from_health=s, joined=joined(a))
    rig.converge([a], m, ["a1"])


def held_peer(rig, facts):
    rig.bootnode()
    a = rig.start("a")
    m = retry(a, "create of M", lambda: rig.create(a))[0]["model_id"]
    retry(a, "op a1", lambda: rig.op(a, m, "a1"))
    a.child.send_signal(signal.SIGSTOP)
    try:
        c = rig.start("c")
        rig.lists(c, "a")
        rig.join_by_id(c, m)
        for i in (1, 2):
            time.sleep(1.5)
            for what, write in (("create", lambda: rig.create(c)), ("op c1", lambda: rig.op(c, m, "c1")),
                                ("ops c1", lambda: rig.batch(c, m, "c1"))):
                ok, v = write()
                facts[f"probe{i}/{what}"] = cause(v)[:200] if not ok else "accepted"
                join_refused(c, f"{what} while a, its only peer, was stopped", ok, v)
    finally:
        a.child.send_signal(signal.SIGCONT)
    facts["c_write"] = retry(c, "op c1", lambda: rig.op(c, m, "c1"), judged=False)[1:]
    facts["joined"] = joined(c)
    rig.converge([a, c], m, ["a1", "c1"])


def race_once(rig, facts):
    rig.bootnode()
    a, b = rig.launch("a"), rig.launch("b")
    rig.ready(a), rig.ready(b)
    m = retry(a, "create of M", lambda: rig.create(a))[0]["model_id"]
    rig.join_by_id(b, m)
    retry(a, "op a1", lambda: rig.op(a, m, "a1"))
    retry(b, "op b1", lambda: rig.op(b, m, "b1"), judged=False)
    facts.update(a_joined=joined(a), b_joined=joined(b))
    rig.converge([a, b], m, ["a1", "b1"])


def restart_once(rig, facts):
    boot = rig.bootnode()
    a = rig.start("a")
    m = retry(a, "create of M", lambda: rig.create(a))[0]["model_id"]
    b = rig.start("b")
    rig.join_by_id(b, m)
    retry(a, "op a1", lambda: rig.op(a, m, "a1"))
    retry(b, "op b1", lambda: rig.op(b, m, "b1"), judged=False)
    rig.converge([a, b], m, ["a1", "b1"])
    boot.stop()
    c = rig.start("c")
    rig.join_by_id(c, m)
    try:
        hold_before_register(a)
        hold_before_register(b)
        rig.bootnode("bootnode-again")
        try:
            first = until(lambda: (lambda r: r if "c" in r else None)(rig.roster()), "the bootnode never listed c")
        except Fail as e:
            raise SetUp(str(e))
        if "a" in first or "b" in first:
            raise SetUp(f"a or b re-registered before c: roster {first}")
        time.sleep(0.2)
        ok, v = rig.create(c)
        facts["c_first_try"] = "accepted" if ok else cause(v)[:200]
        join_refused(c, "create 200 ms after its first roster, which named nobody", ok, v)
    finally:
        for n in (a, b):
            n.child.send_signal(signal.SIGCONT)
    facts["c_write"] = retry(c, "op c1", lambda: rig.op(c, m, "c1"), judged=False)[1:]
    facts["c_joined"] = joined(c)
    rig.converge([a, b, c], m, ["a1", "b1", "c1"])


def with_peers(rig, facts):
    rig.bootnode()
    closed = free_port()
    for nid, extra, boot in (("a", {"PEERS": f"b:127.0.0.1:{closed}"}, True), ("s", {}, False)):
        n = rig.start(nid, extra, boot)
        ok, v = rig.create(n)
        if not ok:
            raise Fail(f"{nid} ({'PEERS and a bootnode' if boot else 'no bootnode, no PEERS'}) refused its first create: {str(v)[:300]}")
        ok, w = rig.op(n, v["model_id"], "a1")
        if not ok:
            raise Fail(f"{nid} refused its first write a1: {str(w)[:300]}")


def mint(tool, mode):
    cmd = [str(tool)] + (["--mode", "signed"] if mode == "signed" else []) + ["--label", "nw39", "--founder", "a", "--member", "c"]
    r = subprocess.run(cmd, capture_output=True, text=True)
    try:
        doc = json.loads(r.stdout)
        ids = {"a": doc["founder"], **{row["seed"]: row["id"] for row in doc["members"]}}
    except (ValueError, KeyError, TypeError) as e:
        raise SetUp(f"gov_bootstrap {mode}: {e}; {r.stderr[-300:]}")
    return doc["genesis"], ids


def mode_once(rig, facts, mode):
    extra = {n: {"MOIRAI_GOVERNANCE": "off"} for n in "ac"}
    if mode != "off":
        genesis, ids = mint(rig.args.bootstrap, mode)
        path = rig.folder / "genesis.json"
        rig.folder.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(genesis))
        for n in "ac":
            extra[n] = {"MOIRAI_GOVERNANCE": mode, "MOIRAI_GOVERNANCE_GENESIS": str(path), "REPLICA_ID": ids[n],
                        "SESSION_ID": None}
            if mode == "signed":
                extra[n]["MOIRAI_GOV_SEED"] = n
    rig.bootnode()
    a = rig.start("a", extra["a"])
    retry(a, "create of M", lambda: rig.create(a))
    a.child.send_signal(signal.SIGSTOP)
    try:
        c = rig.start("c", extra["c"])
        rig.lists(c, a.wire)
        for i in (1, 2):
            time.sleep(1.5)
            ok, v = rig.create(c)
            facts[f"probe{i}"] = "accepted" if ok else cause(v)[:200]
            join_refused(c, f"create while a, its only peer, was stopped ({mode})", ok, v)
    finally:
        a.child.send_signal(signal.SIGCONT)
    last = until(lambda: (lambda w: None if names_join(w[1]) and not w[0] else w)(rig.create(c)),
                 f"c ({mode}) still refused its create naming the join")
    facts["after"] = "accepted" if last[0] else cause(last[1])[:200]


def main():
    ap = argparse.ArgumentParser()
    for flag in ("out", "node", "boot", "bootstrap", "mm", "ops"):
        ap.add_argument("--" + flag, type=Path, required=True)
    ap.add_argument("--schedules", default=",".join(SCHEDULES))
    args = ap.parse_args()
    args.model_ops = json.loads(args.ops.read_text())
    plan = {"lone_first": [("", lone_first)], "held_peer": [("", held_peer)],
            "race": [(f"/{i}", race_once) for i in range(1, 11)],
            "bootnode_restart": [(f"/{i}", restart_once) for i in range(1, 4)],
            "with_peers": [("", with_peers)],
            "modes": [(f"/{m}", lambda r, f, m=m: mode_once(r, f, m)) for m in ("off", "lite", "signed")]}
    all_facts, failed = {}, False
    for name in args.schedules.split(","):
        passed, whys = 0, []
        for tag, fn in plan[name]:
            rig = Rig(args, args.out / (name + tag.replace("/", "-")))
            facts, why = {}, None
            t0 = time.monotonic()
            try:
                fn(rig, facts)
            except Fail as e:
                why = str(e)
            except SetUp as e:
                rig.stop()
                print(f"NW39 {name}{tag} SETUP: {e}", flush=True)
                (args.out / "facts.json").write_text(json.dumps(all_facts, indent=1, sort_keys=True))
                sys.exit(2)
            except (OSError, KeyError, AttributeError, ValueError, TypeError) as e:
                why = f"{type(e).__name__}: {e}"
            finally:
                rig.stop()
            facts.update(verdict=why or "PASS", seconds=round(time.monotonic() - t0, 1))
            all_facts[name + tag] = facts
            if why is None:
                passed += 1
            else:
                whys.append(f"{name}{tag}: {why[:500]}")
                print(f"  NW39 {name}{tag} FAIL: {why[:700]}", flush=True)
        n = len(plan[name])
        print(f"NW39 {name} {'PASS' if passed == n else 'FAIL'} {passed}/{n}" + ("" if passed == n else ": " + whys[0][:600]), flush=True)
        failed |= passed != n
    (args.out / "facts.json").write_text(json.dumps(all_facts, indent=1, sort_keys=True))
    print("NW39 MODEL_JOIN " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
