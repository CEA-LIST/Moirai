#!/usr/bin/env python3
"""GV.05 check editor_lite (vault spec/items/GV.05.md): the two arms tests/gv05/editor_arm.sh wrote,
--off and --lite, judged by the rule the spec registers:

  1. every test (suite, file, full name) that passed at off passed at lite; a file that failed to
     load counts as one test named "<file>". REGISTERED_REFUSALS, the lite failures excused in
     advance, is empty: every replica a test starts is a founder of its group's genesis. A lite
     failure that KNOWN_RACES names, with its message, is printed as a known race, not counted.
  2. every node the lite arm started served GET /api/governance as lite (its last answer, polled
     by node.sh every 0.5 s): status 200, mode lite, parked 0, no decision, and held, fenced and
     refused 0 on every log; every off node that answered, answered 404.
Set-up errors (exit 2): an arm folder without its json, a lite start of an id no group holds, or
an id a lite node's PEERS_FILE names outside the group its genesis lists (the fixture lacks it).
Prints one "GV05 editor <file> off <p>/<n> lite <p>/<n>" line per file, "GV05 editor FAIL: ..."
per failure, then "GV05 EDITOR OK|FAIL"; exit 0 or 1. --facts writes the table as JSON.
"""
import argparse, json, sys
from pathlib import Path

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
REGISTERED_REFUSALS = []  # (suite/file, full name, cause): none, see the docstring
# A race in the editor's test, seen at off at 94f9e9b (GV.05 red run): bob writes before its log
# holds the Install. A lite failure of this test with this message is reported, not counted.
KNOWN_RACES = [("e2e/ec08eSubpackages.e2e.ts", "EC.08e: subpackage classes in the editor E1: objects of subpackage "
                "classes written from both nodes at once converge, references across subpackages included",
                "this log holds no metamodel yet")]
EXCLUDED = {
    "e2e/addMetamodel.e2e.ts": "starts no node; talks to the pair MOIRAI_LIVE_NODES names (default the docker stack on 8081/8082)",
    "e2e/ipEditor.e2e.ts": "starts no node; talks to the pair MOIRAI_LIVE_NODES names (default the docker stack on 8081/8082)",
    "e2e/sysmlEditor.e2e.ts": "starts no node; talks to the pair MOIRAI_LIVE_NODES names (default the docker stack on 8081/8082)",
}


class SetUp(Exception):
    pass


def tests(arm):
    out = {}
    for suite in ("editor", "agent"):
        path = arm / f"{suite}.json"
        if not path.is_file():
            raise SetUp(f"{path} is missing")
        for tr in json.loads(path.read_text())["testResults"]:
            name = tr["name"]
            rel = name[name.rindex("/e2e/") + 1:]
            f = rel if suite == "editor" else f"agent/{rel}"
            if not tr.get("assertionResults"):
                out[(f, f)] = (tr.get("status"), (tr.get("message") or "").replace("\n", " | ")[:400])
            for a in tr.get("assertionResults", []):
                out[(f, a["fullName"])] = (a["status"], " ".join(a.get("failureMessages") or []).replace("\n", " | ")[:400])
    return out


def nodes(arm):
    run = arm / "run"
    starts = (run / "starts.txt").read_text().split("\n") if (run / "starts.txt").exists() else []
    for line in filter(None, starts):
        nid, pid, group = line.split()
        base = run / "nodes" / f"{nid}.{pid}"
        read = lambda ext: (base.with_name(base.name + ext).read_text() if base.with_name(base.name + ext).exists() else None)
        peers = read(".peers") or ""
        ids = {p.split(":")[0] for p in peers.replace(",", "\n").split() if p}
        yield nid, pid, group, (read(".code") or "").strip(), read(".json"), ids


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--off", type=Path, required=True)
    ap.add_argument("--lite", type=Path, required=True)
    ap.add_argument("--facts", type=Path)
    args = ap.parse_args()
    groups = {row.split()[0]: set(row.split()) for row in (HERE / "founders.tsv").read_text().splitlines() if row.strip()}
    try:
        off, lite = tests(args.off), tests(args.lite)
        fails, totals = [], {"held": 0, "fenced": 0, "refused": 0}
        n_lite = n_off = 0
        for nid, pid, group, code, body, peers in nodes(args.lite):
            if group == "unmapped" or group not in groups:
                raise SetUp(f"lite started {nid}, which no group of founders.tsv holds")
            if not (peers | {nid}) <= groups[group]:
                raise SetUp(f"{nid}'s peers {sorted(peers - groups[group])} are not in group {group}")
            n_lite += 1
            try:
                view = json.loads(body or "")
            except ValueError:
                view = None
            if code != "200" or not isinstance(view, dict) or view.get("mode") != "lite":
                fails.append(f"lite node {nid} (pid {pid}) served no lite GET /api/governance: {code or 'no answer'} {str(body)[:200]}")
                continue
            adm = view.get("admission") or {}
            for k in totals:
                totals[k] += sum(int(v.get(k, 0)) for v in adm.values())
            bad = {log: v for log, v in adm.items() if any(v.get(k) for k in ("held", "fenced", "refused"))}
            if bad or view.get("parked") or view.get("decisions"):
                fails.append(f"lite node {nid} (pid {pid}) ended with admission {bad}, parked {view.get('parked')}, decisions {str(view.get('decisions'))[:300]}")
        for nid, pid, _, code, _, _ in nodes(args.off):
            n_off += 1
            if code and code != "404":
                fails.append(f"off node {nid} (pid {pid}) answered GET /api/governance with {code}")
        if n_lite == 0:
            fails.append("the lite arm recorded no node")
        excused = {(f, n) for f, n, _ in REGISTERED_REFUSALS}
        green = sorted(k for k, (s, _) in off.items() if s == "passed")
        if not green:
            raise SetUp("no test passed at off")
        races = []
        for key in green:
            status, msg = lite.get(key, ("missing", ""))
            if status == "passed" or key in excused:
                continue
            line = f"{key[0]} > {key[1]}: passed at off, {status} at lite: {msg}"
            if any(key == (f, n) and cue in msg for f, n, cue in KNOWN_RACES):
                races.append(line)
            else:
                fails.append(line)
        table = {}
        for arm, results in (("off", off), ("lite", lite)):
            for (f, _), (s, _) in results.items():
                row = table.setdefault(f, {}).setdefault(arm, {})
                row[s] = row.get(s, 0) + 1
        for f in sorted(table):
            cnt = lambda arm: f"{table[f].get(arm, {}).get('passed', 0)}/{sum(table[f].get(arm, {}).values())}"
            print(f"GV05 editor {f} off {cnt('off')} lite {cnt('lite')}")
        for line in races:
            print(f"GV05 editor KNOWN RACE: {line[:900]}")
        for line in fails:
            print(f"GV05 editor FAIL: {line[:900]}")
        if args.facts:
            args.facts.write_text(json.dumps({
                "files": table, "excluded": EXCLUDED, "registered_refusals": REGISTERED_REFUSALS,
                "green_at_off": len(green), "not_green_at_off": sorted(f"{f} > {n}: {s}" for (f, n), (s, _) in off.items() if s != "passed"),
                "regressions": fails, "known_races_seen": races, "nodes": {"lite": n_lite, "off": n_off, "lite_governance_totals": totals},
            }, indent=2))
    except SetUp as e:
        print(f"GV05 editor SETUP: {e}")
        return 2
    print("GV05 EDITOR " + ("FAIL" if fails else "OK"))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
