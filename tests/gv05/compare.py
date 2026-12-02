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
Round 2 rulings (orchestrator, 2026-11-29T14:49:13+01:00):
  R1. BY_DESIGN: ED.20 E1's lite failure with its message is a registered by-design difference
     (a, b and c are one group, E1 starts a and c only, and the admitted b that never runs pins
     the stable frontier), accepted only with its cause in the run: each of E1's a and c nodes
     lists b as a member in its last governance answer, no node b lived while they did, and
     every log counter they last served has stable_prefix 0. Else the failure counts.
  R2. A lite node that never answered GET /api/governance is exempt only if it lived under 2 s
     (node.sh's start to its watcher's .end) and every test of the file it ran in (the file
     whose vitest window holds its start) passed at off and at lite; each is listed in facts.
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
# R1: (file, full name, message cue), accepted only with the evidence ed20_evidence checks.
BY_DESIGN = [("e2e/ed20SeenOpen.e2e.ts", "ED.20: a seen model opens in one click "
              "ed20_e1_a_seen_model_opens_in_one_click_bound_to_the_language_its_history_carries",
              "waiting for a and c to compact M1's prefix (premise)")]
EXEMPT_LIFETIME_S = 2.0  # R2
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
    """(results, windows): results[(file, full name)] = (status, message); windows[file] = (start ms, end ms)."""
    out, windows = {}, {}
    for suite in ("editor", "agent"):
        path = arm / f"{suite}.json"
        if not path.is_file():
            raise SetUp(f"{path} is missing")
        for tr in json.loads(path.read_text())["testResults"]:
            name = tr["name"]
            rel = name[name.rindex("/e2e/") + 1:]
            f = rel if suite == "editor" else f"agent/{rel}"
            windows[f] = (tr.get("startTime"), tr.get("endTime"))
            if not tr.get("assertionResults"):
                out[(f, f)] = (tr.get("status"), (tr.get("message") or "").replace("\n", " | ")[:400])
            for a in tr.get("assertionResults", []):
                out[(f, a["fullName"])] = (a["status"], " ".join(a.get("failureMessages") or []).replace("\n", " | ")[:400])
    return out, windows


def nodes(arm):
    run = arm / "run"
    starts = (run / "starts.txt").read_text().split("\n") if (run / "starts.txt").exists() else []
    for line in filter(None, starts):
        nid, pid, group, start = line.split()
        base = run / "nodes" / f"{nid}.{pid}"
        read = lambda ext: (base.with_name(base.name + ext).read_text() if base.with_name(base.name + ext).exists() else None)
        peers = read(".peers") or ""
        ids = {p.split(":")[0] for p in peers.replace(",", "\n").split() if p}
        end = (read(".end") or "").strip()
        metrics = {m.name[len(base.name) + 9:-5]: m.read_text() for m in base.parent.glob(base.name + ".metrics.*.json")}
        yield {"id": nid, "pid": pid, "group": group, "code": (read(".code") or "").strip(), "body": read(".json"),
               "peers": ids, "start": int(start), "end": int(end) if end else None, "metrics": metrics}


def file_of(node, windows):
    return next((f for f, (s, e) in windows.items() if s is not None and e is not None and s <= node["start"] <= e), None)


def view_of(node):
    try:
        view = json.loads(node["body"] or "")
    except ValueError:
        return None
    return view if node["code"] == "200" and isinstance(view, dict) and view.get("mode") == "lite" else None


def ed20_evidence(file, lite_nodes, windows):
    """R1's three conditions on the run, or the first that does not hold."""
    pair = [n for n in lite_nodes if n["group"] == "a" and n["id"] in ("a", "c") and file_of(n, windows) == file]
    if sorted(n["id"] for n in pair) != ["a", "c"]:
        return None, f"E1's nodes in {file} are {sorted(n['id'] for n in pair)}, not a and c once each"
    for n in pair:
        members = [m.get("id") for m in ((view_of(n) or {}).get("members") or [])]
        if "b" not in members:
            return None, f"{n['id']} (pid {n['pid']}) does not list b as a member: {members}"
    lo, hi = min(n["start"] for n in pair), max(n["end"] or 2**62 for n in pair)
    ran = [n for n in lite_nodes if n["id"] == "b" and n["start"] <= hi and (n["end"] or 2**62) >= lo]
    if ran:
        return None, f"a node b (pid {ran[0]['pid']}) lived while E1's a and c did"
    stable = {}
    for n in pair:
        if not n["metrics"]:
            return None, f"{n['id']} (pid {n['pid']}) served no log counters"
        for log, body in n["metrics"].items():
            try:
                stable[f"{n['id']}:{log}"] = json.loads(body).get("stable_prefix")
            except ValueError:
                return None, f"{n['id']}'s counters of {log} are not JSON"
    if any(v != 0 for v in stable.values()):
        return None, f"stability moved: stable_prefix {stable}"
    return {"members_list_b": True, "b_ran": False, "stable_prefix": stable,
            "nodes": [{"id": n["id"], "pid": n["pid"], "lifetime_s": ((n["end"] or n["start"]) - n["start"]) / 1000} for n in pair]}, None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--off", type=Path, required=True)
    ap.add_argument("--lite", type=Path, required=True)
    ap.add_argument("--facts", type=Path)
    args = ap.parse_args()
    groups = {row.split()[0]: set(row.split()) for row in (HERE / "founders.tsv").read_text().splitlines() if row.strip()}
    try:
        (off, _), (lite, windows) = tests(args.off), tests(args.lite)
        fails, totals, exempt = [], {"held": 0, "fenced": 0, "refused": 0}, []
        n_lite = n_off = 0
        lite_nodes = list(nodes(args.lite))
        for node in lite_nodes:
            nid, pid, group, code, body, peers = (node[k] for k in ("id", "pid", "group", "code", "body", "peers"))
            if group == "unmapped" or group not in groups:
                raise SetUp(f"lite started {nid}, which no group of founders.tsv holds")
            if not (peers | {nid}) <= groups[group]:
                raise SetUp(f"{nid}'s peers {sorted(peers - groups[group])} are not in group {group}")
            n_lite += 1
            view = view_of(node)
            if view is None and not code:
                f = file_of(node, windows)
                life = (node["end"] - node["start"]) / 1000 if node["end"] else None
                keys = [k for k in set(off) | set(lite) if k[0] == f]
                if f and life is not None and life < EXEMPT_LIFETIME_S and keys and all(
                        off.get(k, ("",))[0] == "passed" and lite.get(k, ("",))[0] == "passed" for k in keys):
                    exempt.append({"node": nid, "pid": pid, "lifetime_s": life, "file": f, "tests": sorted(k[1] for k in keys)})
                    continue
            if view is None:
                fails.append(f"lite node {nid} (pid {pid}) served no lite GET /api/governance: {code or 'no answer'} {str(body)[:200]}")
                continue
            adm = view.get("admission") or {}
            for k in totals:
                totals[k] += sum(int(v.get(k, 0)) for v in adm.values())
            bad = {log: v for log, v in adm.items() if any(v.get(k) for k in ("held", "fenced", "refused"))}
            if bad or view.get("parked") or view.get("decisions"):
                fails.append(f"lite node {nid} (pid {pid}) ended with admission {bad}, parked {view.get('parked')}, decisions {str(view.get('decisions'))[:300]}")
        for node in nodes(args.off):
            n_off += 1
            if node["code"] and node["code"] != "404":
                fails.append(f"off node {node['id']} (pid {node['pid']}) answered GET /api/governance with {node['code']}")
        if n_lite == 0:
            fails.append("the lite arm recorded no node")
        excused = {(f, n) for f, n, _ in REGISTERED_REFUSALS}
        green = sorted(k for k, (s, _) in off.items() if s == "passed")
        if not green:
            raise SetUp("no test passed at off")
        races, by_design = [], []
        for key in green:
            status, msg = lite.get(key, ("missing", ""))
            if status == "passed" or key in excused:
                continue
            line = f"{key[0]} > {key[1]}: passed at off, {status} at lite: {msg}"
            if any(key == (f, n) and cue in msg for f, n, cue in KNOWN_RACES):
                races.append(line)
            elif any(key == (f, n) and cue in msg for f, n, cue in BY_DESIGN):
                evidence, why = ed20_evidence(key[0], lite_nodes, windows)
                if evidence:
                    by_design.append({"test": f"{key[0]} > {key[1]}", "message": msg, "evidence": evidence})
                else:
                    fails.append(f"{line} (registered by design, cause not shown: {why})")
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
        for seen in by_design:
            print(f"GV05 editor BY DESIGN: {seen['test']}: {json.dumps(seen['evidence'])[:600]}")
        for e in exempt:
            print(f"GV05 editor EXEMPT: lite node {e['node']} (pid {e['pid']}) never answered, lived {e['lifetime_s']:.3f} s in {e['file']}, whose tests passed at off and lite")
        for line in fails:
            print(f"GV05 editor FAIL: {line[:900]}")
        if args.facts:
            args.facts.write_text(json.dumps({
                "files": table, "excluded": EXCLUDED, "registered_refusals": REGISTERED_REFUSALS,
                "green_at_off": len(green), "not_green_at_off": sorted(f"{f} > {n}: {s}" for (f, n), (s, _) in off.items() if s != "passed"),
                "regressions": fails, "known_races_seen": races, "registered_by_design": BY_DESIGN,
                "by_design_seen": by_design, "exempt_nodes": exempt,
                "findings": ["Under governance a group's compaction waits for every founder, including one that never "
                             "comes online: ED.20 E1 starts a and c of the founders a, b, c, and M1's prefix never "
                             "becomes stable (stable_prefix 0) while b has not run."] if by_design else [],
                "nodes": {"lite": n_lite, "off": n_off, "lite_governance_totals": totals},
            }, indent=2))
    except SetUp as e:
        print(f"GV05 editor SETUP: {e}")
        return 2
    print("GV05 EDITOR " + ("FAIL" if fails else "OK"))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
