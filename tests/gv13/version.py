#!/usr/bin/env python3
"""GV.13 oracle (vault spec/items/GV.13.md): model_node serves GET /api/model/{id}/version as the
hosted log's delivered frontier, RFC 8785 (JCS) bytes of {replica id: events of that replica the log
has delivered}, zero entries omitted, in each governance mode (off, lite, signed). DT.03's route
(moirai-detune archive/detune-integration-d300ea1, moirai-interp/tests/dt03_frontier_l3.rs)
re-pointed to the model store, without its delayed-event relay.

Per mode, one bootnode and two nodes a and b on loopback (GV.04's Run, tests/gv04/lite_nodes.py,
imported; GV.06's signed rig for ids): a creates M of json.ecore (n0 = a's delivered_ops then, all
a's own), lite and signed a admits b, b joins M, a writes a1 and a2, b writes b1 (GV.00's op script).
  <mode> converged  (instrument) both serve keys {a1, a2, b1}, pending_ops 0 at both, a's
                    delivered_ops n0 + 3
  <mode> a, <mode> b  status 200 and the body byte-equal to JCS({id(a): n0 + 2, id(b): 1}),
                    built here by hand
  <mode> equal      both 200 and byte-equal bodies
  <mode> unhosted   GET /api/model/<UNHOSTED>/version on a: 404 and the body names UNHOSTED
id(x) is x off and lite, its key's display id signed. Prints "GV13 CHECK <mode> <check> PASS|FAIL
<detail>" for every registered check (a check a failed step keeps from running fails by name), then
"GV13 VERSION OK|FAIL"; exit 0 when all pass, 1 when one fails, 2 on a set-up error. Run it in a
network namespace with only loopback.
"""
import argparse, http.client as hc, json, subprocess, sys
from pathlib import Path

sys.dont_write_bytecode = True  # tests/gv00, gv02 and gv04 must gain no file
HERE = Path(__file__).resolve().parent
for d in ("gv00", "gv02", "gv04"):
    sys.path.insert(0, str(HERE.parent / d))
import lite_nodes as L  # noqa: E402 (GV.04's Run)
from http_diff import Fail, Proc, SetUp, http, until  # noqa: E402 (GV.00's helpers)

MODES = ["off", "lite", "signed"]
CHECKS = ["converged", "a", "b", "equal", "unhosted"]
LOG_ID = "0000000000000000000000000000471d"
UNHOSTED = "0000000000000000000000000000713d"


def jcs(frontier):
    """RFC 8785 for the one shape a frontier has: string keys in UTF-16 code-unit order, values
    non-negative integers in decimal, no whitespace, zero entries left out, {} when empty."""
    keys = sorted((k for k, v in frontier.items() if v > 0), key=lambda k: k.encode("utf-16-be"))
    return ("{" + ",".join(json.dumps(k, ensure_ascii=False) + ":" + str(frontier[k]) for k in keys) + "}").encode()


def raw_get(port, path):
    conn = hc.HTTPConnection("127.0.0.1", port, timeout=15)
    conn.request("GET", path, headers={"Connection": "close"})
    r = conn.getresponse()
    status, body = r.status, r.read()
    conn.close()
    return status, body


class Run(L.Run):
    def __init__(self, args, folder, mode, genesis, ids, ops):
        super().__init__(args, folder, genesis, ops)
        self.mode, self.ids = mode, ids

    def start(self, nid):
        env = {"REPLICA_ID": self.ids[nid], "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID,
               "MOIRAI_TRANSPORT": "tcp", "HOSTNAME": "127.0.0.1", "RECONCILE_SECS": "1",
               "BOOTNODE_URL": f"http://127.0.0.1:{self.boot_port}", "METAMODEL_DIR": str(self.args.mm),
               "MOIRAI_GOVERNANCE": self.mode}
        if self.mode != "off":
            env["MOIRAI_GOVERNANCE_GENESIS"] = str(self.genesis)
        if self.mode == "signed":
            env["MOIRAI_GOV_SEED"] = nid
        p = Proc(self.args.node, self.folder, nid, env)
        self.procs.append(p)
        p.nid, p.wire = nid, self.ids[nid]
        p.port = p.http_port()
        until(lambda: http(p.port, "GET", "/api/health")[0] == 200 or None, f"{nid} /api/health")
        return p

    def mesh(self, nodes):
        def ok():
            for n in nodes:
                listed = {p.get("id"): p.get("status") for p in http(n.port, "GET", "/api/peers")[2].get("peers", [])}
                if any(listed.get(o.wire) != "Connected" for o in nodes if o is not n):
                    return None
            return True
        until(ok, "mesh of " + ",".join(n.nid for n in nodes))


def mint(args, out, mode):
    if mode == "off":
        return None, {"a": "a", "b": "b"}
    cmd = [str(args.bootstrap)] + (["--mode", "signed"] if mode == "signed" else []) + \
        ["--label", "gv13", "--founder", "a", "--member", "b"]
    r = subprocess.run(cmd, capture_output=True, text=True)
    try:
        doc = json.loads(r.stdout)
        ids = {"a": doc["founder"], **{row["seed"]: row["id"] for row in doc["members"]}}
        if r.returncode != 0 or sorted(ids) != ["a", "b"]:
            raise ValueError(f"ids {ids}")
    except (ValueError, KeyError, TypeError) as e:
        raise SetUp(f"gov_bootstrap {' '.join(cmd[1:])}: {e}; {r.stderr[-300:]}")
    if mode == "lite" and ids != {"a": "a", "b": "b"}:
        raise SetUp(f"lite ids {ids}, not a and b")
    if mode == "signed" and not all(len(v) == 64 for v in ids.values()):
        raise SetUp(f"signed ids {ids} are not 64-hex key ids")
    out.mkdir(parents=True, exist_ok=True)
    genesis = out / "genesis.json"
    genesis.write_text(json.dumps(doc["genesis"]))
    return genesis, ids


def schedule(run, check):
    run.bootnode()
    a = run.start("a")
    until(lambda: run.host(a) or True, "a could not create M")
    m = until(lambda: (lambda v: v if isinstance(v.get("delivered_ops"), int) and v.get("pending_ops") == 0 else None)(run.metrics(a)),
              "a's M metrics")
    n0 = m["delivered_ops"]
    if run.mode != "off":
        run.gov_op(a, "admit", {"principal": run.ids["b"], "role": "member"})
    b = run.start("b")
    run.mesh([a, b])
    until(lambda: run.host(b) or True, "b could not join M")
    for n, key in ((a, "a1"), (a, "a2"), (b, "b1")):
        run.write(n, key, wait=True)
    run.converge([a, b], ["a1", "a2", "b1"])

    def settled():
        ma, mb = run.metrics(a), run.metrics(b)
        return (ma, mb) if ma.get("pending_ops") == 0 and mb.get("pending_ops") == 0 and ma.get("delivered_ops") == n0 + 3 else None
    try:
        until(settled, "not settled")
        check("converged", True, f"keys a1 a2 b1 at both, pending 0, a delivered {n0}+3")
    except Fail as e:
        check("converged", False, f"{e}: a {run.metrics(a)}; b {run.metrics(b)}")
        return
    want = jcs({run.ids["a"]: n0 + 2, run.ids["b"]: 1})
    path = f"/api/model/{run.model}/version"
    got = {}
    for n in (a, b):
        got[n.nid] = raw_get(n.port, path)
        status, body = got[n.nid]
        check(n.nid, status == 200 and body == want, f"{status} {body[:300]!r}; expected 200 {want!r}")
    (sa, ba), (sb, bb) = got["a"], got["b"]
    check("equal", sa == 200 and sb == 200 and ba == bb, f"a {sa} {ba[:200]!r}; b {sb} {bb[:200]!r}")
    status, body = raw_get(a.port, f"/api/model/{UNHOSTED}/version")
    check("unhosted", status == 404 and UNHOSTED.encode() in body, f"{status} {body[:300]!r}")


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--boot", "--bootstrap", "--mm", "--ops"):
        ap.add_argument(flag, type=Path, required=True)
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    ops = json.loads(args.ops.read_text())
    failed = False
    for mode in MODES:
        done = set()

        def check(name, ok, detail):
            nonlocal failed
            assert name in CHECKS and name not in done, name
            done.add(name)
            failed |= not ok
            print(f"GV13 CHECK {mode} {name} {'PASS' if ok else 'FAIL'} {str(detail)[:900]}", flush=True)
        run, why = None, "the schedule ended before this check"
        try:
            genesis, ids = mint(args, args.out / mode, mode)
            run = Run(args, args.out / mode, mode, genesis, ids, ops)
            schedule(run, check)
        except SetUp as e:
            if run:
                run.stop()
            print(f"GV13 setup {mode} SETUP: {e}")
            sys.exit(2)
        except Fail as e:
            why = str(e)[:600]
        except (OSError, KeyError, AttributeError, ValueError, TypeError) as e:
            why = f"{type(e).__name__}: {e}"[:600]
        finally:
            if run:
                run.stop()
        for name in CHECKS:
            if name not in done:
                check(name, False, f"not reached: {why}")
    print("GV13 VERSION " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
