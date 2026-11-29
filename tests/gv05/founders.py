#!/usr/bin/env python3
"""GV.05 check founders (vault spec/items/GV.05.md): every group of tests/gv05/founders.tsv
(one line of ids; the group is named by its first id) has its gov_bootstrap document at
tests/gv05/genesis/<group>.json, minted as

    gov_bootstrap --label gv05-<group> --founder <group> --admin <id>...   (the other ids, in order)

byte for byte (so the fixture is deterministic and holds no secret), and a lite model_node given
that document as MOIRAI_GOVERNANCE_GENESIS, started as the group's last id, serves within LIMIT a
GET /api/governance whose members hold every id of the group as admin, with parked 0.
--write mints the documents instead of comparing them (the validator's, once).
Prints "GV05 founders <group> PASS|FAIL: <why>", then "GV05 FOUNDERS OK|FAIL"; exit 0, 1, or 2 on
a set-up error. Run it in a network namespace with only loopback.
"""
import argparse, json, subprocess, sys
from pathlib import Path

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "gv00"))
from http_diff import Fail, Proc, SetUp, http, until  # noqa: E402 (GV.00's helpers)


def groups():
    return [line.split() for line in (HERE / "founders.tsv").read_text().splitlines() if line.strip()]


def mint(bootstrap, ids):
    args = [str(bootstrap), "--label", f"gv05-{ids[0]}", "--founder", ids[0]]
    for other in ids[1:]:
        args += ["--admin", other]
    done = subprocess.run(args, capture_output=True, text=True)
    if done.returncode != 0:
        raise SetUp(f"gov_bootstrap {ids[0]}: {done.stderr[-300:]}")
    return done.stdout


def check(args, ids):
    doc = HERE / "genesis" / f"{ids[0]}.json"
    if doc.read_text() != mint(args.bootstrap, ids):
        raise Fail(f"{doc.name} is not what gov_bootstrap mints for this group")
    me = ids[-1]
    p = Proc(args.node, args.out / ids[0], me, {
        "REPLICA_ID": me, "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "MOIRAI_TRANSPORT": "tcp", "PEERS": "",
        "MOIRAI_GOVERNANCE": "lite", "MOIRAI_GOVERNANCE_GENESIS": str(doc)})
    try:
        try:
            port = p.http_port()
        except SetUp as e:  # the node refused the document at start: a verdict, not a set-up error
            raise Fail(str(e)[-600:])

        def listed():
            status, _, view = http(port, "GET", "/api/governance")
            if status != 200 or not isinstance(view, dict):
                return None
            roles = {m.get("id"): str(m.get("role")).lower() for m in view.get("members", [])}
            if all(roles.get(i) == "admin" for i in ids) and view.get("parked") == 0:
                return True
            return None

        try:
            until(listed, f"{me}'s GET /api/governance listing every id of group {ids[0]} as admin, parked 0")
        except Fail as e:
            try:
                last = http(port, "GET", "/api/governance")
            except OSError as gone:
                last = (None, None, gone)
            raise Fail(f"{e}; last answer {last[0]}: {str(last[2])[:300]}")
    finally:
        p.stop()


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--bootstrap"):
        ap.add_argument(flag, type=Path, required=flag != "--node")
    ap.add_argument("--write", action="store_true")
    args = ap.parse_args()
    try:
        rows = groups()
        if args.write:
            (HERE / "genesis").mkdir(exist_ok=True)
            for ids in rows:
                (HERE / "genesis" / f"{ids[0]}.json").write_text(mint(args.bootstrap, ids))
            print(f"GV05 founders minted {len(rows)} documents")
            return 0
        ok = True
        for ids in rows:
            try:
                check(args, ids)
                print(f"GV05 founders {ids[0]} PASS")
            except Fail as e:
                ok = False
                print(f"GV05 founders {ids[0]} FAIL: {str(e).replace(chr(10), ' | ')[:700]}")
    except SetUp as e:
        print(f"GV05 founders SETUP: {e}")
        return 2
    print("GV05 FOUNDERS " + ("OK" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
