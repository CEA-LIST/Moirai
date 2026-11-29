#!/usr/bin/env python3
"""GV.06 check 5 (vault spec/items/GV.06.md): two of GV.04's lite node schedules, online_then_paused
and revoke_silent (tests/gv04/lite_nodes.py, imported, its text unchanged), run as signed nodes on
the gov-crypto build. Only the rig changes: each node gets MOIRAI_GOVERNANCE=signed, the signed
genesis of gov_bootstrap --label gv06 --founder a --member b --member c (deterministic test seeds,
never a real key), MOIRAI_GOV_SEED=<its seed> and REPLICA_ID=<its key's id>, and every replica id
the schedules name (peers, pause paths, principals, the fold) is that id. The fold is read from
GET /api/governance with mode signed. Prints "GV06 nodes <schedule> PASS" or "... FAIL: <why>",
then "GV06 NODES OK|FAIL"; exit 0 when all pass, 1 when one fails, 2 on a set-up error. Run it in
a network namespace with only loopback.
"""
import argparse, json, subprocess, sys
from pathlib import Path

sys.dont_write_bytecode = True  # tests/gv00, gv02 and gv04 must gain no file
HERE = Path(__file__).resolve().parent
for d in ("gv00", "gv02", "gv04"):
    sys.path.insert(0, str(HERE.parent / d))
import lite_nodes as L  # noqa: E402 (GV.04's schedules)
from http_diff import Fail, Proc, SetUp, http, until  # noqa: E402 (GV.00's helpers)

SCHEDULES = ["online_then_paused", "revoke_silent"]
ID = {}  # seed -> the id its key answers to


def start(self, nid):
    env = {"REPLICA_ID": ID[nid], "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": L.LOG_ID,
           "MOIRAI_TRANSPORT": "tcp", "HOSTNAME": "127.0.0.1", "RECONCILE_SECS": "1",
           "BOOTNODE_URL": f"http://127.0.0.1:{self.boot_port}", "METAMODEL_DIR": str(self.args.mm),
           "MOIRAI_GOVERNANCE": "signed", "MOIRAI_GOVERNANCE_GENESIS": str(self.genesis), "MOIRAI_GOV_SEED": nid}
    p = Proc(self.args.node, self.folder, nid, env)
    self.procs.append(p)
    p.nid, p.wire = nid, ID[nid]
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


link0, gov_op0 = L.Run.link, L.Run.gov_op


def link(self, n, path):
    head, _, last = path.rpartition("/")
    return link0(self, n, f"{head}/{ID[last]}" if last in ID else path)


def gov_op(self, n, verb, body):
    return gov_op0(self, n, verb, {**body, "principal": ID[body["principal"]]})


def fold(n):
    status, _, v = http(n.port, "GET", "/api/governance")
    if status != 200 or not isinstance(v, dict) or v.get("mode") != "signed":
        raise Fail(f"{n.nid} GET /api/governance answered {status}: {str(v)[:200]}, not mode signed")
    return sorted(v.get("heads") or []), {m["id"]: str(m["role"]).lower() for m in v.get("members") or []}, v.get("parked")


def g_converge(nodes, roles, n_heads, why):
    want = {ID[k]: r for k, r in roles.items()}

    def probe():
        views = [fold(n) for n in nodes]
        first = views[0]
        ok = all(v == first for v in views) and first[1] == want and len(first[0]) == n_heads and first[2] == 0
        return first if ok else None
    try:
        return until(probe, why)
    except Fail as e:
        raise Fail(f"{e}; " + "; ".join(f"{n.nid} {fold(n)}" for n in nodes))


L.Run.start, L.Run.mesh, L.Run.link, L.Run.gov_op, L.g_converge = start, mesh, link, gov_op, g_converge


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--boot", "--bootstrap", "--mm", "--ops"):
        ap.add_argument(flag, type=Path, required=True)
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    minted = subprocess.run([str(args.bootstrap), "--label", "gv06", "--founder", "a", "--member", "b", "--member", "c"],
                            capture_output=True, text=True)
    try:
        doc = json.loads(minted.stdout)
        ID["a"] = doc["founder"]
        ID.update({row["seed"]: row["id"] for row in doc["members"]})
        if minted.returncode != 0 or sorted(ID) != ["a", "b", "c"] or any(len(v) != 64 for v in ID.values()):
            raise ValueError(f"ids {ID}")
    except (ValueError, KeyError, TypeError) as e:
        print(f"GV06 setup SETUP: gov_bootstrap: {e}; {minted.stderr[-300:]}")
        sys.exit(2)
    genesis = args.out / "genesis.json"
    genesis.write_text(json.dumps(doc["genesis"]))
    ops = json.loads(args.ops.read_text())
    failed = False
    for schedule in SCHEDULES:
        run = L.Run(args, args.out / schedule, genesis, ops)
        why = None
        try:
            getattr(L, schedule)(run)
        except Fail as e:
            why = str(e)
        except SetUp as e:
            run.stop()
            print(f"GV06 setup {schedule} SETUP: {e}")
            sys.exit(2)
        except (OSError, KeyError, AttributeError, ValueError, TypeError) as e:
            why = f"{type(e).__name__}: {e}"
        finally:
            run.stop()
        print(f"GV06 nodes {schedule} {'PASS' if why is None else 'FAIL: ' + why[:700]}", flush=True)
        failed |= why is not None
    print("GV06 NODES " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
