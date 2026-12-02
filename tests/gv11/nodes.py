#!/usr/bin/env python3
"""GV.11 checks on model_node (vault spec/items/GV.11.md): the rules digest a join names reaches the
governed replica (moirai-interp/examples/model_node.rs register), over real frames. Per mode (lite,
signed): one bootnode, node a (the founder, its model M of json.ecore holding a1), b, c and d
admitted; each joiner starts alone with a, joins M and is killed before the next starts, so a, in
every fold from its genesis, is the only donor (GV.13's Run, tests/gv13/version.py, imported).
  <mode> named  b joins naming another digest: within LIMIT b's GET /api/governance has
                admission[M].transfers.refused >= 1 and a last naming rules_mismatch and a; b's log has
                a line naming both, and no "adopted state" line for M. (What b asks a for next, a delta,
                is NW.47's: what M holds at b afterwards is not checked.)
  <mode> same   c joins naming json's digest: M's keys a1, its log has "adopted state from <a> for log
                <M>", nothing refused
  <mode> bare   d joins M by its id alone: as same
Prints "GV11 nodes <mode> <case> PASS" or "... FAIL: <why>", then "GV11 NODES OK|FAIL"; exit 0 when all
pass, 1 when one fails, 2 on a set-up error. Run it in a network namespace with only loopback.
"""
import argparse, hashlib, json, subprocess, sys
from pathlib import Path

sys.dont_write_bytecode = True  # the earlier items' folders must gain no file
HERE = Path(__file__).resolve().parent
for d in ("gv00", "gv02", "gv04", "gv13"):
    sys.path.insert(0, str(HERE.parent / d))
import version as V  # noqa: E402 (GV.13's two-mode Run)
from http_diff import Fail, SetUp, http, until  # noqa: E402 (GV.00's helpers)

OTHER = hashlib.sha256(b"gv11 other rules").hexdigest()


def mint(args, out, mode):
    cmd = [str(args.bootstrap), "--mode", mode, "--label", "gv11", "--founder", "a"]
    for who in "bcd":
        cmd += ["--member", who]
    r = subprocess.run(cmd, capture_output=True, text=True)
    try:
        doc = json.loads(r.stdout)
        ids = {"a": doc["founder"], **{row["seed"]: row["id"] for row in doc["members"]}}
        if r.returncode != 0 or sorted(ids) != list("abcd"):
            raise ValueError(f"ids {ids}")
    except (ValueError, KeyError, TypeError) as e:
        raise SetUp(f"gov_bootstrap {' '.join(cmd[1:])}: {e}; {r.stderr[-300:]}")
    out.mkdir(parents=True, exist_ok=True)
    (out / "genesis.json").write_text(json.dumps(doc["genesis"]))
    return out / "genesis.json", ids


def transfers(run, n):
    st, _, v = http(n.port, "GET", "/api/governance")
    if st != 200:
        raise Fail(f"{n.nid} GET /api/governance answered {st}")
    return ((v.get("admission") or {}).get(run.model) or {}).get("transfers") or {}


def lines(n, *words):
    return [x for x in n.log.read_text(errors="replace").splitlines() if all(w in x for w in words)]


def join(run, a, nid, body):
    n = run.start(nid)
    run.mesh([a, n])
    def held():  # its own admission has arrived, so the gate reads a's fold
        v = http(n.port, "GET", "/api/governance")[2]
        return any(m.get("id") == n.wire for m in v.get("members", [])) or None
    until(held, f"{nid}'s G never held its admission")
    st, _, v = http(n.port, "POST", "/api/models", dict(body, model_id=run.model))
    if not 200 <= st < 300:
        raise Fail(f"{nid} POST /api/models answered {st}: {str(v)[:200]}")
    return n


def named(run, a):
    b = join(run, a, "b", {"metamodel_id": OTHER})
    def seen():
        t = transfers(run, b)
        last = str(t.get("last"))
        return (t.get("refused") or 0) >= 1 and "rules_mismatch" in last and a.wire in last or None
    try:
        until(seen, "b's read-out names no refused transfer")
    except Fail as e:
        raise Fail(f"{e}: transfers {transfers(run, b)}; log {lines(b, 'adopted state', run.model)[:1]}")
    if not lines(b, "rules_mismatch", a.wire):
        raise Fail("b's log has no line naming rules_mismatch and a")
    if lines(b, "adopted state", run.model):
        raise Fail(f"b adopted: {lines(b, 'adopted state', run.model)[0]}")


def adopts(run, a, nid, body):
    n = join(run, a, nid, body)
    run.converge([n], ["a1"])
    if not lines(n, f"adopted state from {a.wire} for log {run.model}"):
        raise Fail(f"{nid} took M without adopting a's state; transfers {transfers(run, n)}")
    if transfers(run, n).get("refused"):
        raise Fail(f"{nid} refused a transfer: {transfers(run, n)}")


CASES = [("b", "named", named),
         ("c", "same", lambda run, a: adopts(run, a, "c", {"metamodel_id": run.digest})),
         ("d", "bare", lambda run, a: adopts(run, a, "d", {}))]


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--boot", "--bootstrap", "--mm", "--ops"):
        ap.add_argument(flag, type=Path, required=True)
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    ops, failed = json.loads(args.ops.read_text()), False
    for mode in ("lite", "signed"):
        run = None
        try:
            genesis, ids = mint(args, args.out / mode, mode)
            run = V.Run(args, args.out / mode, mode, genesis, ids, ops)
            run.bootnode()
            a = run.start("a")
            until(lambda: run.host(a) or True, "a could not create M")
            for who in "bcd":
                run.gov_op(a, "admit", {"principal": ids[who], "role": "member"})
            run.write(a, "a1")
            for nid, case, check in CASES:
                try:
                    check(run, a)
                    print(f"GV11 nodes {mode} {case} PASS", flush=True)
                except (Fail, OSError, KeyError, AttributeError, ValueError, TypeError) as e:
                    failed = True
                    print(f"GV11 nodes {mode} {case} FAIL: {type(e).__name__} {str(e)[:700]}", flush=True)
                finally:
                    for p in run.procs:
                        if p.name == nid:
                            p.stop()
        except (SetUp, Fail, OSError, KeyError, ValueError) as e:
            if run:
                run.stop()
            print(f"GV11 set-up {mode} SETUP: {type(e).__name__} {e}")
            sys.exit(2)
        finally:
            if run:
                run.stop()
    print("GV11 NODES " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
