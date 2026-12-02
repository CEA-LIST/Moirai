#!/usr/bin/env python3
"""GV.07 checks editor_lite and readout (vault spec/items/GV.07.md), on the arms tests/gv07/editor_arm.sh
wrote. GV.05's readers (tests/gv05/compare.py: tests, nodes, file_of, view_of) by import.

editor_lite (--off, --lite): the rule of GV.05's check, with the per-session genesis of
tests/gv07/session.py and no excuse but GV.05's known race:
  1. every test (suite, file, full name) that passed at off passed at lite; a file that failed to load
     counts as one test. REGISTERED_REFUSALS and BY_DESIGN are empty. ED.20 E1 (ED20_E1) passed at
     off and at lite. A lite failure KNOWN_RACES names, with its message, is printed, not counted.
  2. every lite node served GET /api/governance as lite (its last answer): status 200, parked 0, no
     decision, held, fenced and refused 0 on every log; its members are its session's start list as
     admins, plus none, some or all of the session's joiners as members, and a joiner lists itself;
     every off node that answered, answered 404. GV.05's R2 holds: a lite node that never answered is
     exempt only if it lived under 2 s and every test of its file passed at off and at lite.
  3. every joiner was listed by its own G before its ports file was released (.admitted, no
     .admit_timeout), and the lite arm saw at least one joiner (ED.20 E1's b).
  Round 2 paired-rerun rule (orchestrator ruling, 2026-11-30T14:04:10+01:00; no test is excused by
  name): a test of rule 1 that passed at off and failed at lite is rerun with its file alone,
  RERUN_PAIRS pairs alternating off then lite (tests/gv07/editor_arm.sh, GV07_FILES, the same
  model_node and gov_bootstrap, --node and --bootstrap). It is a regression if any pair is not
  "passed at off and at lite" (a lite failure beside an off pass, or mixed outcomes; a pair whose
  off fails is no result for that pair, so it cannot make a flake), and a recorded flake (file,
  test, first message, rerun outcomes, in facts) if all pairs passed in both arms. Rule 2 holds
  for every rerun lite node too. ED20_E1's own check (passed in both main arms) is not relaxed.
readout (--readout): the lite arm of ED.20's file alone with b put back into the genesis of a and c
(GV07_EXTRA=a,c:b): ED20_E1 fails with its compaction premise, b never started, and on each of E1's a
and c the last GET /api/governance answer lists b as a member and its "pinning" names b for some
model log, every id it names being a member of the fold other than the node itself.
Set-up errors (exit 2): an arm folder without its json, a lite start session.py could not place, a
lite node whose PEERS_FILE names an id outside its session. Prints "GV07 editor ..." lines, then
"GV07 EDITOR OK|FAIL" (or "GV07 READOUT OK|FAIL"); exit 0 or 1. --facts writes the table as JSON.
"""
import argparse, json, os, subprocess, sys
from pathlib import Path

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "gv05"))
from compare import EXCLUDED, EXEMPT_LIFETIME_S, KNOWN_RACES, SetUp, file_of, nodes, tests, view_of  # noqa: E402

REGISTERED_REFUSALS = []
BY_DESIGN = []
ED20 = "e2e/ed20SeenOpen.e2e.ts"
ED20_E1 = (ED20, "ED.20: a seen model opens in one click "
           "ed20_e1_a_seen_model_opens_in_one_click_bound_to_the_language_its_history_carries")
PREMISE = "waiting for a and c to compact M1's prefix (premise)"
RERUN_PAIRS = 3


def pair_outcome(off_status, lite_status):
    return "no result" if off_status != "passed" else "pass" if lite_status == "passed" else "regression"


def is_flake(outcomes):
    return len(outcomes) == RERUN_PAIRS and all(o == "pass" for o in outcomes)


def rerun(args, candidates, fails, exempt):
    """The paired-rerun rule on candidates [(key, status, msg)]; returns the recorded flakes."""
    if not (args.node and args.bootstrap):
        raise SetUp("a test passed at off and failed at lite, and the paired rerun needs --node and --bootstrap")
    flakes, by_file = [], {}
    for key, status, msg in candidates:
        by_file.setdefault(key[0], []).append((key, status, msg))
    for f, rows in sorted(by_file.items()):
        stem = f.replace("e2e/", "", 1).removesuffix(".e2e.ts")  # e2e/x.e2e.ts -> x, agent/e2e/x.e2e.ts -> agent/x
        seen = {key: [] for key, _, _ in rows}
        for i in range(1, RERUN_PAIRS + 1):
            arms = {}
            for mode in ("off", "lite"):
                out = args.lite.parent / "rerun" / f"{stem.replace('/', '-')}-{i}-{mode}"
                env = {**os.environ, "GV07_FILES": stem, "GV07_EXTRA": "", "GV07_AGENT": "1"}
                r = subprocess.run(["bash", str(HERE / "editor_arm.sh"), mode, str(out), str(args.node), str(args.bootstrap)],
                                   env=env, capture_output=True, text=True)
                if r.returncode:
                    raise SetUp(f"editor_arm.sh {mode}, rerun {i} of {f}: {r.stdout[-300:]}")
                arms[mode] = (out, *tests(out))
            (_, off, _), (lite_dir, lite, windows) = arms["off"], arms["lite"]
            node_fails = []
            node_checks(lite_dir, off, lite, windows, node_fails, exempt)
            fails.extend(f"rerun {i} of {f}: {line}" for line in node_fails)
            for key in seen:
                o, l = off.get(key, ("missing", ""))[0], lite.get(key, ("missing", ""))[0]
                seen[key].append((o, l, pair_outcome(o, l)))
        for key, status, msg in rows:
            outcomes = [p[2] for p in seen[key]]
            entry = {"file": key[0], "test": key[1], "first_message": msg[:400], "first_lite_status": status,
                     "reruns": [{"off": o, "lite": l, "outcome": x} for o, l, x in seen[key]]}
            if is_flake(outcomes):
                flakes.append(entry)
            else:
                fails.append(f"{key[0]} > {key[1]}: passed at off, {status} at lite: {msg} (paired reruns off/lite: "
                             f"{', '.join(f'{o}/{l}' for o, l, _ in seen[key])})")
    return flakes


def sessions(arm):
    out = {}
    for sdir in sorted((arm / "run" / "sessions").glob("*")):
        if sdir.is_dir():
            read = lambda n: (sdir / n).read_text().split() if (sdir / n).exists() else []
            out[sdir.name] = {"ids": read("ids"), "extra": read("extra"), "joiners": read("joiners")[0::2]}
    return out


def members_of(view):
    return {m.get("id"): str(m.get("role")).lower() for m in (view or {}).get("members") or []}


def lite_nodes(arm):
    """GV.05's node reader; group is "<session key>:<role>" here."""
    found = []
    for n in nodes(arm):
        key, _, role = n["group"].partition(":")
        n["session"], n["role"] = key, role
        base = arm / "run" / "nodes" / f"{n['id']}.{n['pid']}"
        n["admitted"] = base.with_name(base.name + ".admitted").exists()
        n["admit_timeout"] = base.with_name(base.name + ".admit_timeout").exists()
        found.append(n)
    return found


def node_checks(arm, off, lite, windows, fails, exempt):
    sess, totals, joiners_seen, n_lite = sessions(arm), {"held": 0, "fenced": 0, "refused": 0}, [], 0
    for node in lite_nodes(arm):
        nid, pid, code, body, peers = (node[k] for k in ("id", "pid", "code", "body", "peers"))
        s = sess.get(node["session"])
        if node["role"] not in ("founder", "restart", "joiner") or s is None:
            raise SetUp(f"session.py could not place lite {nid} (pid {pid}): {node['group']}")
        allowed = set(s["ids"]) | set(s["extra"]) | set(s["joiners"])
        if not (peers | {nid}) <= allowed:
            raise SetUp(f"{nid}'s peers {sorted(peers - allowed)} are not in its session {sorted(allowed)}")
        n_lite += 1
        if node["role"] == "joiner":
            joiners_seen.append(f"{nid} (pid {pid})")
            if not node["admitted"] or node["admit_timeout"]:
                fails.append(f"lite joiner {nid} (pid {pid}) was handed to the test before its own G listed it")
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
        roles = members_of(view)
        admins = {i: r for i, r in roles.items() if i in s["ids"] or i in s["extra"]}
        rest = {i: r for i, r in roles.items() if i not in admins}
        if admins != {i: "admin" for i in s["ids"] + s["extra"]} or any(i not in s["joiners"] or r != "member" for i, r in rest.items()) \
                or (node["role"] == "joiner" and nid not in roles):
            fails.append(f"lite node {nid} (pid {pid}) lists members {roles}; its session starts {s['ids']} (extra {s['extra']}), joiners {s['joiners']}")
    if n_lite == 0:
        fails.append("the lite arm recorded no node")
    return totals, joiners_seen, n_lite, sess


def editor(args):
    (off, _), (lite, windows) = tests(args.off), tests(args.lite)
    fails, exempt = [], []
    totals, joiners_seen, n_lite, sess = node_checks(args.lite, off, lite, windows, fails, exempt)
    if not joiners_seen:
        fails.append("the lite arm admitted no joiner (ED.20 E1's b)")
    n_off = 0
    for node in nodes(args.off):
        n_off += 1
        if node["code"] and node["code"] != "404":
            fails.append(f"off node {node['id']} (pid {node['pid']}) answered GET /api/governance with {node['code']}")
    green = sorted(k for k, (s, _) in off.items() if s == "passed")
    if not green:
        raise SetUp("no test passed at off")
    for arm, results in (("off", off), ("lite", lite)):
        if results.get(ED20_E1, ("missing",))[0] != "passed":
            fails.append(f"{ED20_E1[0]} > {ED20_E1[1]}: {results.get(ED20_E1, ('missing',))[0]} at {arm}")
    excused = {(f, n) for f, n, _ in REGISTERED_REFUSALS}
    races, candidates = [], []
    for key in green:
        status, msg = lite.get(key, ("missing", ""))
        if status == "passed" or key in excused:
            continue
        line = f"{key[0]} > {key[1]}: passed at off, {status} at lite: {msg}"
        if any(key == (f, n) and cue in msg for f, n, cue in KNOWN_RACES):
            races.append(line)
        else:
            candidates.append((key, status, msg))
    flakes = rerun(args, candidates, fails, exempt) if candidates else []
    table = {}
    for arm, results in (("off", off), ("lite", lite)):
        for (f, _), (s, _) in results.items():
            row = table.setdefault(f, {}).setdefault(arm, {})
            row[s] = row.get(s, 0) + 1
    for f in sorted(table):
        cnt = lambda arm: f"{table[f].get(arm, {}).get('passed', 0)}/{sum(table[f].get(arm, {}).values())}"
        print(f"GV07 editor {f} off {cnt('off')} lite {cnt('lite')}")
    for line in races:
        print(f"GV07 editor KNOWN RACE: {line[:900]}")
    for e in exempt:
        print(f"GV07 editor EXEMPT: lite node {e['node']} (pid {e['pid']}) never answered, lived {e['lifetime_s']:.3f} s in {e['file']}, whose tests passed at off and lite")
    for j in joiners_seen:
        print(f"GV07 editor JOINER: {j} admitted before its ports were released")
    for fl in flakes:
        print(f"GV07 editor FLAKE: {fl['file']} > {fl['test']}: {fl['first_lite_status']} at lite, then passed in both arms "
              f"of {RERUN_PAIRS} paired reruns: {fl['first_message'][:400]}")
    for line in fails:
        print(f"GV07 editor FAIL: {line[:900]}")
    if args.facts:
        args.facts.write_text(json.dumps({
            "files": table, "excluded": EXCLUDED, "registered_refusals": REGISTERED_REFUSALS,
            "registered_by_design": BY_DESIGN, "green_at_off": len(green),
            "not_green_at_off": sorted(f"{f} > {n}: {s}" for (f, n), (s, _) in off.items() if s != "passed"),
            "regressions": fails, "known_races_seen": races, "exempt_nodes": exempt, "joiners": joiners_seen,
            "rerun_rule": {"pairs": RERUN_PAIRS, "candidates": [f"{k[0]} > {k[1]}" for k, _, _ in candidates], "flakes": flakes},
            "sessions": {"lite": len(sess)}, "nodes": {"lite": n_lite, "off": n_off, "lite_governance_totals": totals},
        }, indent=2))
    print("GV07 EDITOR " + ("FAIL" if fails else "OK"))
    return 1 if fails else 0


def readout(args):
    (lite, windows) = tests(args.readout)
    fails, evidence = [], {}
    status, msg = lite.get(ED20_E1, ("missing", ""))
    if status != "failed" or PREMISE not in msg:
        fails.append(f"ED.20 E1 with b in a and c's genesis is {status}, not failed on its premise: {msg[:300]}")
    found = [n for n in lite_nodes(args.readout) if file_of(n, windows) == ED20]
    if any(n["id"] == "b" for n in found):
        fails.append("b started, so its row is not a never-started member's")
    for nid in ("a", "c"):
        mine = [n for n in found if n["id"] == nid]
        if len(mine) != 1:
            fails.append(f"{len(mine)} lite nodes {nid} in {ED20}, not one")
            continue
        view = view_of(mine[0])
        roles = members_of(view)
        pin = (view or {}).get("pinning")
        evidence[nid] = {"members": roles, "pinning": pin}
        if roles.get("b") is None:
            fails.append(f"{nid} does not list b as a member: {roles}")
        if not isinstance(pin, dict) or not all(isinstance(v, list) for v in pin.values()):
            fails.append(f"{nid}'s GET /api/governance has no per-log pinning lists: pinning {str(pin)[:200]}")
            continue
        named = {i for ids in pin.values() for i in ids}
        if not any("b" in ids for ids in pin.values()):
            fails.append(f"{nid}'s pinning names b for no model log: {pin}")
        if nid in named or not named <= set(roles):
            fails.append(f"{nid}'s pinning names {sorted(named)}: itself or a non-member (members {sorted(roles)})")
    for line in fails:
        print(f"GV07 readout FAIL: {line[:900]}")
    print(f"GV07 readout evidence: {json.dumps(evidence)[:900]}")
    if args.facts:
        args.facts.write_text(json.dumps({"ed20_e1": [status, msg[:400]], "evidence": evidence, "failures": fails}, indent=2))
    print("GV07 READOUT " + ("FAIL" if fails else "OK"))
    return 1 if fails else 0


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--off", "--lite", "--readout", "--facts", "--node", "--bootstrap"):
        ap.add_argument(flag, type=Path)
    args = ap.parse_args()
    try:
        return readout(args) if args.readout else editor(args)
    except SetUp as e:
        print(f"GV07 editor SETUP: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
