#!/usr/bin/env python3
"""GV.07 check nodes (vault spec/items/GV.07.md): lite model_node schedules on GV.04's rig
(tests/gv04/lite_nodes.py Run: TCP, bootnode discovery, one model M of json.ecore, GV.00's op
script), each genesis a gov_bootstrap document listing the replicas that start the session.

  revoke_unstarted: genesis founder a, admins b and c; c never starts. a and b host M and write a1,
    b1: on both stable_prefix stays 0 (c pins), and GET /api/governance's "pinning" names c for M and
    names neither the node itself nor a non-member. a revokes c (POST /api/governance/revoke), a and
    b write a2, b2; within LIMIT (30 s) of the revoke stable_prefix is above 0 on both, and neither
    names c for M any more.
  joiner_admitted: genesis founder a, admin b. a and b host M, a writes a1. The operator admits c
    as member on a (tests/gv07/session.py admit_joiner, the editor harness's own call); c starts on
    the same genesis, its own G lists it within LIMIT, it hosts M and writes c1, and a, b and c serve
    {a1, c1}, each with refused 0 for M.

Prints "GV07 nodes <schedule> PASS" or "... FAIL: <why>", then "GV07 NODES OK|FAIL"; exit 0, 1, or
2 on a set-up error. Run it in a network namespace with only loopback.
"""
import argparse, json, subprocess, sys, time
from pathlib import Path

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
for d in ("gv00", "gv02", "gv04"):
    sys.path.insert(0, str(HERE.parent / d))
sys.path.insert(0, str(HERE))
from http_diff import LIMIT, Fail, SetUp, http, until  # noqa: E402 (GV.00's helpers)
from gov_nodes import converge as g_converge, view  # noqa: E402 (GV.02's)
from lite_nodes import Run  # noqa: E402 (GV.04's rig)
from session import admit_joiner  # noqa: E402

SCHEDULES = ["revoke_unstarted", "joiner_admitted"]


def mint(args, label, founder, admins):
    cmd = [str(args.bootstrap), "--label", label, "--founder", founder]
    for a in admins:
        cmd += ["--admin", a]
    done = subprocess.run(cmd, capture_output=True, text=True)
    if done.returncode != 0:
        raise SetUp(f"gov_bootstrap: {done.stderr[-300:]}")
    path = args.out / f"{label}.json"
    path.write_text(done.stdout)
    return path


def gv(n):
    status, _, v = http(n.port, "GET", "/api/governance")
    if status != 200 or not isinstance(v, dict):
        raise Fail(f"{n.nid} GET /api/governance answered {status}: {str(v)[:200]}")
    return v


def pinning(run, n):
    v = gv(n)
    pin = v.get("pinning")
    if not isinstance(pin, dict) or not isinstance(pin.get(run.model), list):
        raise Fail(f"{n.nid}'s GET /api/governance names no pinning list for M: pinning {str(pin)[:200]}")
    members = {m.get("id") for m in v.get("members") or []}
    named = set(pin[run.model])
    if n.nid in named or not named <= members:
        raise Fail(f"{n.nid}'s pinning for M names {sorted(named)}: itself or a non-member (members {sorted(members)})")
    return named


def stable(run, n):
    m = run.metrics(n)
    return m.get("stable_prefix"), m


def revoke_unstarted(run):
    run.bootnode()
    a, b = run.start("a"), run.start("b")
    run.mesh([a, b])
    g_converge([a, b], {"a": "admin", "b": "admin", "c": "admin"}, 1, "a and b do not hold the genesis' admissions")
    run.host(a)
    run.host(b)
    run.write(a, "a1")
    run.converge([a, b], ["a1"])
    run.write(b, "b1", wait=True)
    run.converge([a, b], ["a1", "b1"])
    time.sleep(2)
    for n in (a, b):
        sp, m = stable(run, n)
        if sp != 0 or not (isinstance(m.get("delivered_ops"), int) and m["delivered_ops"] >= 3):
            raise Fail(f"premise: {n.nid} is not pinned by the never-started c (stable_prefix {sp}): {m}")
        if "c" not in pinning(run, n):
            raise Fail(f"{n.nid}'s pinning for M does not name c, the never-started member: {pinning(run, n)}")
    t0 = time.monotonic()
    run.gov_op(a, "revoke", {"principal": "c"})
    g_converge([a, b], {"a": "admin", "b": "admin"}, 1, "c's revoke did not reach b")
    run.write(a, "a2")
    run.write(b, "b2", wait=True)
    run.converge([a, b], ["a1", "a2", "b1", "b2"])
    while not all((stable(run, n)[0] or 0) > 0 for n in (a, b)):
        if time.monotonic() - t0 > LIMIT:
            raise Fail(f"stable_prefix did not move within {LIMIT:.0f} s of c's revoke: a {run.metrics(a)}, b {run.metrics(b)}")
        time.sleep(0.1)
    took = time.monotonic() - t0
    for n in (a, b):
        if "c" in pinning(run, n):
            raise Fail(f"{n.nid} still names the revoked c as pinning M")
    print(f"GV07 nodes revoke_unstarted stable_prefix moved {took:.1f} s after the revoke: "
          f"a {stable(run, a)[0]}, b {stable(run, b)[0]}", flush=True)


def joiner_admitted(run):
    run.bootnode()
    a, b = run.start("a"), run.start("b")
    run.mesh([a, b])
    g_converge([a, b], {"a": "admin", "b": "admin"}, 1, "a and b do not hold the genesis' admission")
    run.host(a)
    run.host(b)
    run.write(a, "a1")
    run.converge([a, b], ["a1"])
    ok, answer = admit_joiner(a.port, "c")
    if not ok:
        raise Fail(f"the operator's admit of c on a answered {answer}")
    c = run.start("c")
    run.mesh([a, b, c])
    try:
        until(lambda: view(c)[1].get("c") == "member" or None, "c's own G listing c")
    except Fail as e:
        raise Fail(f"{e}: c's fold {view(c)[1]}")
    run.host(c)
    run.write(c, "c1", wait=True)
    run.converge([a, b, c], ["a1", "c1"])
    for n in (a, b, c):
        adm = (gv(n).get("admission") or {}).get(run.model) or {}
        if adm.get("refused") != 0:
            raise Fail(f"{n.nid}'s admission for M is {adm}, not refused 0")


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--boot", "--bootstrap", "--mm", "--ops"):
        ap.add_argument(flag, type=Path, required=True)
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    ops = json.loads(args.ops.read_text())
    failed = False
    for schedule in SCHEDULES:
        try:
            genesis = (mint(args, "gv07-revoke", "a", ["b", "c"]) if schedule == "revoke_unstarted"
                       else mint(args, "gv07-joiner", "a", ["b"]))
        except SetUp as e:
            print(f"GV07 setup {schedule} SETUP: {e}")
            sys.exit(2)
        run = Run(args, args.out / schedule, genesis, ops)
        why = None
        try:
            globals()[schedule](run)
        except Fail as e:
            why = str(e)
        except SetUp as e:
            run.stop()
            print(f"GV07 setup {schedule} SETUP: {e}")
            sys.exit(2)
        except (OSError, KeyError, AttributeError, ValueError, TypeError) as e:
            why = f"{type(e).__name__}: {e}"
        finally:
            run.stop()
        print(f"GV07 nodes {schedule} {'PASS' if why is None else 'FAIL: ' + why[:700]}", flush=True)
        failed |= why is not None
    print("GV07 NODES " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
