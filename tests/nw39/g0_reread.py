#!/usr/bin/env python3
"""NW.39's reading of G0's HTTP part (vault spec/items/NW.39.md, the G0 re-ruling, Cam's YES of
2026-12-01): G0 (tests/gv00/gate.sh) prints only the first difference of each transcript, so this
reads every entry of the transcripts G0 left in <g0 out>/http/<schedule>/<column>/transcript.json,
with GV.00's own normalisation (tests/gv00/http_diff.py entry_view, imported, its text unchanged).

For each schedule and each candidate column (cand_unset, cand_off) against ref: both runs finished
(facts.json verdict "converged"), the transcripts have the same length and the same (step, node,
method, path) at every index, and every entry is equal after normalisation except an entry that is
a local write (POST /api/model/{M}/op or /ops, /api/op or /api/ops) answered, by the candidate, with
a refusal (not status 200 with success true, and for a batch not status 200) whose message or error
holds both "join" and "session". Anything else is a difference and fails.

Prints "NW39 g0_http <schedule> <column> PASS (<n> entries, <k> join refusals)" or "... FAIL: <why>",
then "NW39 G0_HTTP OK|FAIL"; exit 0, 1, or 2 when a transcript is missing. --self-check runs the
reading on synthetic transcripts and exits 0 when it accepts and refuses what it should.
"""
import json, sys
from pathlib import Path

sys.dont_write_bytecode = True  # tests/gv00 must gain no file
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "gv00"))
from http_diff import SCHEDULES, entry_view  # noqa: E402 (GV.00's normalisation)

WRITES = {"/api/model/{M}/op", "/api/model/{M}/ops", "/api/op", "/api/ops"}
KEY = ("step", "node", "method", "path")


def join_refusal(e):
    if e["method"] != "POST" or e["path"] not in WRITES or not isinstance(e["body"], dict):
        return False
    accepted = e["status"] == 200 and (e["path"].endswith("/ops") or e["body"].get("success") is True)
    text = str(e["body"].get("message") or e["body"].get("error") or "").lower()
    return not accepted and "join" in text and "session" in text


def compare(ref, ref_model, cand, cand_model):
    """None and the count of accepted join refusals, or the first difference."""
    if len(ref) != len(cand):
        return f"{len(cand)} entries against {len(ref)}", 0
    want = [entry_view(e, ref_model) for e in ref]
    got = [entry_view(e, cand_model) for e in cand]
    joins = 0
    for i, (g, w, raw) in enumerate(zip(got, want, cand)):
        if g == w:
            continue
        if all(g[k] == w[k] for k in KEY) and join_refusal(raw):
            joins += 1
            continue
        keys = [k for k in w if g.get(k) != w.get(k)]
        return (f"entry {i} ({w['step']}, {w['node']} {w['method']} {w['path']}) differs in {keys}: "
                f"{json.dumps({k: g.get(k) for k in keys})[:500]} against {json.dumps({k: w.get(k) for k in keys})[:500]}"), joins
    return None, joins


def load(folder):
    t, f = folder / "transcript.json", folder / "facts.json"
    if not t.is_file() or not f.is_file():
        return None
    return json.loads(t.read_text()), json.loads(f.read_text())


def self_check():
    def entry(step, path, status, body, node="c", method="POST"):
        return {"step": step, "node": node, "method": method, "path": path, "status": status,
                "headers": [["content-type", "application/json"]], "body": body}
    op = "/api/model/{M}/op"
    ref = [entry("write", op, 200, {"success": True, "message": "Applied"}),
           entry("c alone", op, 200, {"success": False, "message": "this log holds no metamodel yet"}),
           entry("end", "/api/health", 200, {"ok": True}, method="GET")]
    join = {"success": False, "message": "this node has not joined its session yet; nothing was applied"}
    cases = [(ref, None, 0), ([ref[0], entry("c alone", op, 200, join), ref[2]], None, 1),
             ([ref[0], entry("c alone", op, 409, {"error": "not joined to its session"}), ref[2]], None, 1),
             ([entry("write", op, 200, join), ref[1], ref[2]], None, 1),
             ([ref[0], entry("c alone", op, 200, {"success": False, "message": "was joined by its id alone"}), ref[2]], "differs", 0),
             ([ref[0], entry("c alone", op, 200, {"success": True, "message": "joined session"}), ref[2]], "differs", 0),
             ([ref[0], ref[1], entry("end", "/api/health", 200, {"ok": True, "joined": False}, method="GET")], "differs", 0),
             ([ref[0], ref[1]], "entries", 0)]
    bad = []
    for i, (cand, want_diff, want_joins) in enumerate(cases):
        diff, joins = compare(ref, "M1", cand, "M1")
        if (diff is None) != (want_diff is None) or (want_diff and want_diff not in diff) or (diff is None and joins != want_joins):
            bad.append(f"case {i}: {diff} {joins}")
    print("NW39 G0_REREAD SELF-CHECK " + ("OK" if not bad else "FAIL " + "; ".join(bad)))
    return 0 if not bad else 1


def main():
    if sys.argv[1:] == ["--self-check"]:
        sys.exit(self_check())
    if len(sys.argv) != 2:
        print("SETUP: usage: g0_reread.py <g0 out> | --self-check")
        sys.exit(2)
    http = Path(sys.argv[1]) / "http"
    failed = False
    for schedule in SCHEDULES:
        ref = load(http / schedule / "ref")
        if ref is None:
            print(f"NW39 g0_http {schedule} SETUP: no reference transcript under {http / schedule}")
            sys.exit(2)
        for column in ("cand_unset", "cand_off"):
            cand = load(http / schedule / column)
            if cand is None:
                why = "no transcript"
            elif ref[1].get("verdict") != "converged" or cand[1].get("verdict") != "converged":
                why = f"a run did not finish: ref {ref[1].get('verdict')}, {column} {cand[1].get('verdict')}"
            else:
                why, joins = compare(ref[0], ref[1].get("model"), cand[0], cand[1].get("model"))
            if why is None:
                print(f"NW39 g0_http {schedule} {column} PASS ({len(ref[0])} entries, {joins} join refusals)")
            else:
                print(f"NW39 g0_http {schedule} {column} FAIL: {why}")
                failed = True
    print("NW39 G0_HTTP " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
