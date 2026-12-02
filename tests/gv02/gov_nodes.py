#!/usr/bin/env python3
"""GV.02 checks 2 to 4 (vault spec/items/GV.02.md): model_node hosts the governance log G when
MOIRAI_GOVERNANCE=lite, and refuses every configuration error at start.

cluster: three lite nodes a, b, c with one genesis (founder a, minted by gov_bootstrap), TCP and
bootnode discovery, no SESSION_ID. Script, all through POST /api/governance/{admit,revoke}: a admits
b admin, c member, e member (e has no node); then, with a and b partitioned from each other (and c
paused from both in the first schedule), a admits d member and b revokes e. The fold is written by
hand (quorum 1, distinct subjects, so nothing to arbitrate): before the pair {a admin, b admin,
c member, e member} on one head, after it {a admin, b admin, c member, d member} on two heads, parked
0. Each POST is read back at once on the node that made it. Schedules: offline_during_concurrent (c
paused through the pair; an off node x in the same session throughout) and late_joiner (c starts
holding nothing once a and b converged). Every wait is LIMIT (30 s, GV.00's).
offnode: x stays up, answers GET /api/governance 404, keeps its /api/state and /api/operations,
sees frames_not_hosted grow and logs no refused remote input.
config: each case starts one model_node and requires it to end by itself within END_S, non-zero,
with one output line holding every word of the case; the accepted case (SESSION_ID equal to the
derived session) must serve /api/health and that session on GET /api/governance.
Prints "GV02 <part> <case> PASS" or "... FAIL: <why>", then "GV02 NODES OK|FAIL"; exit 0 when all
pass, 1 when one fails, 2 on a set-up error. Run it in a network namespace with only loopback.
"""
import argparse, json, re, subprocess, sys, time
from pathlib import Path

sys.dont_write_bytecode = True  # no __pycache__ in tests/gv00: G0's oracle_unchanged counts untracked files
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "gv00"))
from http_diff import LIMIT, Fail, Proc, SetUp, free_port, http, until  # noqa: E402 (GV.00's helpers)

LOG_ID = "000000000000000000000000000047a2"
HEX64 = re.compile(r"^[0-9a-f]{64}$")
END_S = 20.0
SETUP_FOLD = {"a": "admin", "b": "admin", "c": "member", "e": "member"}
END_FOLD = {"a": "admin", "b": "admin", "c": "member", "d": "member"}


def node_env(nid, extra):
    env = {"REPLICA_ID": nid, "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID,
           "MOIRAI_TRANSPORT": "tcp", "HOSTNAME": "127.0.0.1", "RECONCILE_SECS": "1"}
    env.update(extra)
    return env


class Cluster:
    def __init__(self, args, folder, genesis):
        self.args, self.folder, self.genesis = args, folder, genesis
        self.boot_port, self.procs, self.session = free_port(), [], None

    def bootnode(self):
        p = Proc(self.args.boot, self.folder, "bootnode", {"BOOTNODE_PORT": str(self.boot_port)})
        self.procs.append(p)
        try:
            until(lambda: http(self.boot_port, "GET", "/health")[0] == 200 or None, "the bootnode /health")
        except Fail as e:
            raise SetUp(f"{e}\n{p.tail()}")

    def start(self, nid, governed=True):
        extra = {"BOOTNODE_URL": f"http://127.0.0.1:{self.boot_port}"}
        if governed:
            extra.update({"MOIRAI_GOVERNANCE": "lite", "MOIRAI_GOVERNANCE_GENESIS": str(self.genesis)})
        else:  # off, in the governed nodes' session
            extra["SESSION_ID"] = self.session
        p = Proc(self.args.node, self.folder, nid, node_env(nid, extra))
        self.procs.append(p)
        p.nid = nid
        try:
            p.port = p.http_port()
            until(lambda: http(p.port, "GET", "/api/health")[0] == 200 or None, f"{nid} /api/health")
        except (Fail, SetUp) as e:
            raise Fail(f"{nid} did not start: {e}")
        if governed:
            got = gov(p)["session"]
            if self.session is None:
                self.session = got
            elif got != self.session:
                raise Fail(f"{nid} derived session {got}, the first node {self.session}")
        return p

    def mesh(self, nodes):
        def ok():
            for n in nodes:
                peers = http(n.port, "GET", "/api/peers")[2].get("peers", [])
                listed = {p.get("id"): p.get("status") for p in peers}
                if any(listed.get(o.nid) != "Connected" for o in nodes if o is not n):
                    return None
            return True
        until(ok, "mesh of " + ",".join(n.nid for n in nodes))

    def stop(self):
        for p in reversed(self.procs):
            p.stop()


def gov(n):
    status, _, v = http(n.port, "GET", "/api/governance")
    if status != 200 or not isinstance(v, dict):
        raise Fail(f"{n.nid} GET /api/governance answered {status}: {str(v)[:200]}")
    if v.get("mode") != "lite":
        raise Fail(f"{n.nid} mode is {v.get('mode')!r}, not 'lite'")
    if not isinstance(v.get("session"), str) or not HEX64.match(v["session"]):
        raise Fail(f"{n.nid} session {v.get('session')!r} is not 64 lowercase hex")
    heads = v.get("heads")
    if not isinstance(heads, list) or not all(isinstance(h, str) and HEX64.match(h) for h in heads):
        raise Fail(f"{n.nid} heads {str(heads)[:200]} are not 64-hex strings")
    members = v.get("members")
    if not isinstance(members, list) or not all(isinstance(m, dict) and isinstance(m.get("id"), str)
                                                and isinstance(m.get("role"), str) for m in members):
        raise Fail(f"{n.nid} members {str(members)[:200]} are not [{{id, role}}]")
    if not isinstance(v.get("parked"), int):
        raise Fail(f"{n.nid} parked {v.get('parked')!r} is not a count")
    return v


def view(n):
    v = gov(n)
    return sorted(v["heads"]), {m["id"]: m["role"].lower() for m in v["members"]}, v["parked"]


def converge(nodes, fold, n_heads, why):
    def probe():
        views = [view(n) for n in nodes]
        first = views[0]
        if all(v == first for v in views) and first[1] == fold and len(first[0]) == n_heads and first[2] == 0:
            return first
        return None
    try:
        return until(probe, why)
    except Fail as e:
        raise Fail(f"{e}; " + "; ".join(f"{n.nid} {view(n)}" for n in nodes))


def post(n, verb, body, holds, lacks):
    """One governance op through n's HTTP API, read back at once on n."""
    before = view(n)[0]
    status, _, v = http(n.port, "POST", f"/api/governance/{verb}", body)
    if status != 200 or not isinstance(v, dict) or v.get("success") is not True:
        raise Fail(f"{n.nid} POST /api/governance/{verb} {body} answered {status}: {str(v)[:200]}")
    heads, fold, _ = view(n)
    if heads == before or len(heads) != 1:
        raise Fail(f"{n.nid} heads after {verb} {body}: {heads}, before {before}")
    for p, role in holds.items():
        if fold.get(p) != role:
            raise Fail(f"{n.nid} does not show {p} as {role} right after {verb} {body}: {fold}")
    for p in lacks:
        if p in fold:
            raise Fail(f"{n.nid} still shows {p} right after {verb} {body}: {fold}")


def link(n, verb, path):
    status, _, v = http(n.port, "POST", path)
    if status != 200 or (isinstance(v, dict) and v.get("success") is False):
        raise SetUp(f"{n.nid} POST {path} answered {status}: {v}")


def admits(a, b, others):
    post(a, "admit", {"principal": "b", "role": "admin"}, {"a": "admin", "b": "admin"}, [])
    post(a, "admit", {"principal": "c", "role": "member"}, {"c": "member"}, [])
    post(a, "admit", {"principal": "e", "role": "member"}, SETUP_FOLD, [])
    converge([a, b] + others, SETUP_FOLD, 1, "the admits did not reach every node")


def pair(a, b):
    """The concurrent admit and revoke, a and b partitioned from each other."""
    post(a, "admit", {"principal": "d", "role": "member"}, {"d": "member", "e": "member"}, [])
    post(b, "revoke", {"principal": "e"}, {"b": "admin"}, ["e", "d"])
    time.sleep(2)


def offline_during_concurrent(run):
    run.bootnode()
    a, b, c = run.start("a"), run.start("b"), run.start("c")
    x = run.start("x", governed=False)
    run.mesh([a, b, c, x])
    x_before = off_facts(x)
    admits(a, b, [c])
    for n, path in ((a, "/api/pause/b"), (a, "/api/pause/c"), (b, "/api/pause/a"), (b, "/api/pause/c"),
                    (c, "/api/pause-all")):
        link(n, "pause", path)
    pair(a, b)
    for n, path in ((a, "/api/resume/b"), (a, "/api/resume/c"), (b, "/api/resume/a"), (b, "/api/resume/c"),
                    (c, "/api/resume-all")):
        link(n, "resume", path)
    converge([a, b, c], END_FOLD, 2, "a, b and c did not converge after the pair")
    return x, x_before


def late_joiner(run):
    run.bootnode()
    a, b = run.start("a"), run.start("b")
    run.mesh([a, b])
    admits(a, b, [])
    link(a, "pause", "/api/pause/b")
    link(b, "pause", "/api/pause/a")
    pair(a, b)
    link(a, "resume", "/api/resume/b")
    link(b, "resume", "/api/resume/a")
    converge([a, b], END_FOLD, 2, "a and b did not converge after the pair")
    c = run.start("c")
    converge([a, b, c], END_FOLD, 2, "the late joiner c did not reach a and b")
    return None


def off_facts(x):
    out = {path: http(x.port, "GET", path)[::2] for path in ("/api/state", "/api/operations")}
    out["frames_not_hosted"] = http(x.port, "GET", "/api/metrics")[2].get("frames_not_hosted")
    return out


def judge_off(x, before):
    if x.child.poll() is not None:
        return f"x exited with {x.child.returncode}"
    why = []
    status = http(x.port, "GET", "/api/governance")[0]
    if status != 404:
        why.append(f"GET /api/governance answered {status}, not 404")
    after = off_facts(x)
    for path in ("/api/state", "/api/operations"):
        if after[path] != before[path]:
            why.append(f"{path} changed: {str(before[path])[:120]} -> {str(after[path])[:120]}")
    fb, fa = before["frames_not_hosted"], after["frames_not_hosted"]
    if not (isinstance(fa, int) and isinstance(fb, int) and fa > fb):
        why.append(f"frames_not_hosted {fb} -> {fa} did not grow")
    text = x.log.read_text(errors="replace")
    why += [f"its log has '{w}'" for w in ("refused remote input", "panicked") if w in text]
    return "; ".join(why) or None


def config(args, folder, genesis, session):
    missing = str(folder / "no-such-genesis.json")
    lite = {"MOIRAI_GOVERNANCE": "lite", "MOIRAI_GOVERNANCE_GENESIS": genesis}
    cases = [  # name, environment, words one output line must hold (None: must start)
        ("unknown_value", {"MOIRAI_GOVERNANCE": "lit"}, ["MOIRAI_GOVERNANCE", "off", "lite", "signed"]),
        ("signed_without_gov_crypto", {**lite, "MOIRAI_GOVERNANCE": "signed"}, ["signed", "gov-crypto"]),
        ("lite_genesis_unset", {"MOIRAI_GOVERNANCE": "lite"}, ["MOIRAI_GOVERNANCE_GENESIS"]),
        ("lite_genesis_file_missing", {**lite, "MOIRAI_GOVERNANCE_GENESIS": missing}, ["MOIRAI_GOVERNANCE_GENESIS"]),
        ("genesis_set_mode_unset", {"MOIRAI_GOVERNANCE_GENESIS": genesis}, ["MOIRAI_GOVERNANCE_GENESIS"]),
        ("genesis_set_mode_off", {**lite, "MOIRAI_GOVERNANCE": "off"}, ["MOIRAI_GOVERNANCE_GENESIS"]),
        ("session_id_mismatch", {**lite, "SESSION_ID": "gv02-not-the-genesis"}, ["SESSION_ID"]),
        ("session_id_equal_accepted", {**lite, "SESSION_ID": session or "none-derived"}, None),
    ]
    failed = False
    for name, extra, words in cases:
        p = Proc(args.node, folder / "config", name, node_env("a", extra))
        p.nid, why = name, None
        try:
            if words is None:
                if session is None:
                    why = "no derived session to give it (no cluster read one)"
                else:
                    p.port = p.http_port()
                    until(lambda: http(p.port, "GET", "/api/health")[0] == 200 or None, "/api/health")
                    got = gov(p)["session"]
                    why = None if got == session else f"session {got}, not {session}"
            else:
                try:
                    code = p.child.wait(timeout=END_S)
                except subprocess.TimeoutExpired:
                    code = None
                lines = p.log.read_text(errors="replace").splitlines()
                if code is None:
                    why = f"still running after {END_S:.0f} s"
                elif code == 0:
                    why = "ended with exit 0"
                elif not any(all(w in line for w in words) for line in lines):
                    why = f"exit {code}, no line holds all of {words}: {' | '.join(lines[-3:])[:300]}"
        except (Fail, SetUp, OSError) as e:
            why = str(e)[:300]
        finally:
            p.stop()
        print(f"GV02 config {name} {'PASS' if why is None else 'FAIL: ' + why}", flush=True)
        failed |= why is not None
    return failed


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--boot", "--bootstrap"):
        ap.add_argument(flag, type=Path, required=True)
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    minted = subprocess.run([str(args.bootstrap), "--label", "gv02", "--founder", "a"], capture_output=True, text=True)
    if minted.returncode != 0:
        print(f"GV02 setup SETUP: gov_bootstrap: {minted.stderr[-300:]}")
        sys.exit(2)
    doc = json.loads(minted.stdout)
    genesis = args.out / "genesis.json"
    genesis.write_text(json.dumps(doc["genesis"]))
    (args.out / "bootstrap.json").write_text(minted.stdout)
    failed, session = False, None
    for schedule in ("offline_during_concurrent", "late_joiner"):
        run = Cluster(args, args.out / schedule, genesis)
        why, off = None, None
        try:
            off = globals()[schedule](run)
            if not run.session.startswith(doc["session"]):
                why = f"session {run.session} does not start with the genesis hash prefix {doc['session']}"
            session = session or run.session
        except Fail as e:
            why = str(e)
        except SetUp as e:
            run.stop()
            print(f"GV02 setup {schedule} SETUP: {e}")
            sys.exit(2)
        except (OSError, KeyError, AttributeError, ValueError, TypeError) as e:
            why = f"{type(e).__name__}: {e}"
        try:
            if schedule == "offline_during_concurrent":
                off_why = judge_off(*off) if off else "the schedule did not reach the off node's check"
                print(f"GV02 offnode {schedule} {'PASS' if off_why is None else 'FAIL: ' + off_why}")
                failed |= off_why is not None
        finally:
            run.stop()
        print(f"GV02 cluster {schedule} {'PASS' if why is None else 'FAIL: ' + why[:700]}", flush=True)
        failed |= why is not None
    failed |= config(args, args.out, str(genesis), session)
    print("GV02 NODES " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
