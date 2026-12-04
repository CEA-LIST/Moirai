#!/usr/bin/env python3
"""GV.18 replay (vault spec/items/GV.18.md): audit_replay over a signed history that model_node wrote, on real
processes. DT.36's dt36_audit_replay_l2 (moirai-detune archive/detune-integration-d300ea1) re-pointed at the model
store: three signed nodes a, b and c; c makes a model and records it (MOIRAI_HISTORY_DIR); a and b join; a and c
edit; c gets SIGTERM and writes its last checkpoint. GV.17's judge (tests/gv17/nodes.py) checks that history first,
and the capture c served before SIGTERM must carry the version digest of the pinned checkpoint, which is the newest,
as the launcher picks it (ledgera-detune run/participants, audit). A fault there is a SETUP, not a case.
Then audit_replay runs on it with the launcher's command line, once per case, each printed as
"GV18 replay <case> PASS" or "... FAIL: <why>":
  dt36_audit_replay_l2    the bundle as written: exit 0, "AUDIT-REPLAY: PASS steps 1-13", a report with verdict
                          pass, the record count, checkpoint_sha256 equal to the pin, replayed_export_sha256 equal
                          to the SHA-256 of the served bytes
  record_changed          one byte of a record's operation changed in its preimage: step 8
  record_removed          the second line removed: step 7
  checkpoint_changed      one byte of the checkpoint's head changed, pinned by its own digest: step 4
  signature_wrong         one byte of the checkpoint's signature changed: step 4
  pin_wrong               the pin is another digest: step 1
  recorder_wrong          the recorder is a, not c: step 3
  governance_no_genesis   the governance export without its genesis: step 10
  served_changed          one byte of the served state changed: step 13
A refusal is exit 1, the line "AUDIT-REPLAY: FAIL step <n> <code>" and a report with verdict fail and step n.
Where note 28's own script (dt28_vectors.py, steps 1 to 9 and 12) judges a case, the replayer's code must be its
code, and the script must refuse the case at the registered step or pass it when the step is 10 or 13 (else SETUP).
Prints "GV18 REPLAY PASS" or "GV18 REPLAY FAIL"; exit 0, 1, or 2 on a set-up error. Run it in a network namespace
with only loopback, as a user who is not root.
"""
import argparse, hashlib, http.client as hc, importlib.util, json, os, shutil, subprocess, sys, traceback
from pathlib import Path

sys.dont_write_bytecode = True  # the earlier items' folders must gain no file
HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("gv17_nodes", HERE.parent / "gv17" / "nodes.py")
N = importlib.util.module_from_spec(spec)
spec.loader.exec_module(N)
A, F, Fail, SetUp, claim, until, data = N.A, N.F, N.Fail, N.SetUp, N.claim, N.until, N.data
STEP = {"checkpoint-not-selected": 1, "checkpoint-malformed": 2, "checkpoint-context": 3, "checkpoint-signature": 4,
        "session-mismatch": 5, "record-unreadable": 6, "range-mismatch": 7, "chain-mismatch": 8, "sequence-mismatch": 12,
        "causal-gap": 12}
STEP.update(dict.fromkeys(("unsupported-admission", "log-binding", "digest-mismatch", "preimage-domain", "signature",
                           "origin-mismatch", "issue-origin-mismatch"), 9))
EDITS = ["gv18c0", "gv18a1", "gv18c2", "gv18a3", "gv18c4", "gv18a5", "gv18c6", "gv18a7"]


def raw(n, path):
    conn = hc.HTTPConnection("127.0.0.1", int(n.port), timeout=10)
    conn.request("GET", path)
    r = conn.getresponse()
    body = r.read()
    conn.close()
    if r.status != 200:
        raise SetUp(f"{n.name} GET {path}: {r.status} {body[:200]!r}")
    return body


def history():
    """The run: the bundle the launcher's audit would read."""
    r = N.Rig("signed")
    hist = data("history")
    with N.set_up():
        a, b = r.start("a", "bc"), r.start("b", "ac")
        c = r.start("c", "ab", data("data-c"), env={N.HISTORY: str(hist)})
        r.mesh()
        log = N.make(c)
        for n in (a, b):
            status, _, v = N.http(n.port, "POST", "/api/models", {"metamodel_id": A["ops"]["digest"], "model_id": log})
            claim(200 <= status < 300, f"{n.name} does not join: {status} {v}")
        for key in EDITS:
            if key.startswith("gv18c"):
                N.edit(c, key, log)
            else:
                until(lambda: N.rig["write_once"](a, key, log) or None, f"a cannot write {key}")
                until(lambda: key in N.keys(c, log) or None, f"c never took {key}")
        N.written(c, hist, log, "before SIGTERM")
        sess = N.session(c)
        capture = c.get(f"/api/model/{log}/capture")
        governance = raw(c, "/api/governance/export")
        N.ended(c)
        x = N.judge(hist, log, r.ids["c"], sess, c.data, whole=True)
        last = x.last()
        claim(last == len(x.recs) == len(EDITS) + 1, f"{len(x.recs)} records, checkpoints {x.pairs()}")
        files = x.numbers[last]
        cp = F.parse_checkpoint(files["bin"])
        claim(cp["version_digest"].hex() == capture["version_digest"], "the capture before SIGTERM is not the version of the newest checkpoint")
    served = N.F.base64.b64decode(capture["export"])
    return {"log": log, "recorder": r.ids["c"], "other": r.ids["a"], "genesis": sess, "records": (hist / log / "records.jsonl").read_bytes(),
            "bin": files["bin"], "sig": files["sig"], "last": last, "governance": governance, "served": served,
            "rules": A["mm"] / "json.json"}


def flip(b, at):
    return b[:at] + bytes([b[at] ^ 1]) + b[at + 1:]


def cases(h):
    """name: (bundle, registered step or None for the pass)."""
    lines = h["records"].split(b"\n")[:-1]
    i = next(k for k, line in enumerate(lines) if b'"remote"' in line and k > 1)
    rec = json.loads(lines[i])
    pre = F.base64.b64decode(rec["preimage"])
    claim(pre.count(b"gv18a") == 1, f"record {i + 1}'s preimage does not name one edit of a")
    rec["preimage"] = F.base64.b64encode(pre.replace(b"gv18a", b"gv18z")).decode()
    changed = b"\n".join(lines[:i] + [json.dumps(rec, separators=(",", ":"), sort_keys=True).encode()] + lines[i + 1:]) + b"\n"
    head = len(F.CHECKPOINT_TAG) + 1 + 4 + len(h["log"].encode()) + 32 + 8
    gov = json.loads(h["governance"])
    claim("Genesis" in gov["ops"][0]["op"] and gov["ops"][0]["predecessors"] == [], "the export's first operation is not the genesis")
    no_genesis = json.dumps({"ops": gov["ops"][1:]}).encode()
    pin = hashlib.sha256(h["bin"]).hexdigest()
    base = {"records": h["records"], "bin": h["bin"], "sig": h["sig"], "pin": pin, "recorder": h["recorder"],
            "governance": h["governance"], "served": h["served"]}
    k = h["served"].index(b'"x"') + 1
    return {
        "dt36_audit_replay_l2": (base, None),
        "record_changed": ({**base, "records": changed}, 8),
        "record_removed": ({**base, "records": b"".join(x + b"\n" for k2, x in enumerate(lines) if k2 != 1)}, 7),
        "checkpoint_changed": ({**base, "bin": flip(h["bin"], head), "pin": hashlib.sha256(flip(h["bin"], head)).hexdigest()}, 4),
        "signature_wrong": ({**base, "sig": flip(h["sig"], 10)}, 4),
        "pin_wrong": ({**base, "pin": hashlib.sha256(h["records"]).hexdigest()}, 1),
        "recorder_wrong": ({**base, "recorder": h["other"]}, 3),
        "governance_no_genesis": ({**base, "governance": no_genesis}, 10),
        "served_changed": ({**base, "served": h["served"][:k] + b"y" + h["served"][k + 1:]}, 13),
    }


def reference(h, b):
    pins = {"checkpoint_digest": bytes.fromhex(b["pin"]), "recorder": bytes.fromhex(b["recorder"]), "log_id": h["log"],
            "session": bytes.fromhex(h["genesis"])}
    return F.verify_through_step12(b["records"], b["bin"], b["sig"], pins)


def replay(replayer, h, name, b):
    d = A["out"] / "cases" / name
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir(parents=True)
    n = h["last"]
    for f, key in (("records.jsonl", "records"), (f"checkpoint-{n}.bin", "bin"), (f"checkpoint-{n}.sig", "sig"),
                   ("governance.json", "governance"), ("served.bin", "served")):
        (d / f).write_bytes(b[key])
    argv = [str(replayer), "--records", d / "records.jsonl", "--checkpoint", d / f"checkpoint-{n}.bin",
            "--signature", d / f"checkpoint-{n}.sig", "--pin", b["pin"], "--log-id", h["log"], "--recorder", b["recorder"],
            "--genesis", h["genesis"], "--steps", "1-13", "--governance", d / "governance.json", "--rules", h["rules"],
            "--served", d / "served.bin", "--producer-revision", "gv18-producer", "--replayer-revision", "gv18-replayer",
            "--report", d / "report.json"]
    try:
        p = subprocess.run([str(a) for a in argv], capture_output=True, text=True, timeout=120, env={"PATH": "/usr/bin:/bin"})
    except FileNotFoundError:
        raise Fail(f"no audit_replay at {replayer}")
    (d / "out.txt").write_text(p.stdout + p.stderr)
    try:
        report = json.loads((d / "report.json").read_text())
    except (OSError, ValueError) as e:
        report = {"unreadable": repr(e)[:200]}
    return p.returncode, p.stdout, report


def judge_case(replayer, h, name, b, step):
    ref = reference(h, b)
    if step is None or step in (10, 13):
        if ref != "causal-ok":
            raise SetUp(f"{name}: note 28's script refuses the bundle: {ref}")
    elif STEP.get(ref.split(" ")[0]) != step:
        raise SetUp(f"{name}: note 28's script says {ref}, not step {step}")
    code, out, report = replay(replayer, h, name, b)
    said = [line for line in out.splitlines() if line.startswith("AUDIT-REPLAY: ")]
    if step is None:
        want = {"verdict": "pass", "step": None, "steps": "1-13", "records": h["last"], "checkpoint_sha256": b["pin"],
                "replayed_export_sha256": hashlib.sha256(h["served"]).hexdigest()}
        got = {k: report.get(k) for k in want}
        claim(code == 0 and said == ["AUDIT-REPLAY: PASS steps 1-13"] and got == want,
              f"exit {code}, said {said}, report {got} (want {want}); {out[-300:]}")
    else:
        line = f"AUDIT-REPLAY: FAIL step {step} "
        claim(code == 1 and len(said) == 1 and said[0].startswith(line) and report.get("verdict") == "fail" and report.get("step") == step,
              f"exit {code}, said {said}, report verdict {report.get('verdict')} step {report.get('step')}; want step {step}")
        if step not in (10, 13):
            claim(said[0] == line + ref and report.get("code") == ref, f"said {said[0]!r}, report code {report.get('code')!r}; note 28's script says {ref!r}")


def main():
    p = argparse.ArgumentParser()
    for name in ("--node", "--replayer", "--out", "--ops", "--descriptor", "--bootstrap"):
        p.add_argument(name, required=True, type=Path)
    args = p.parse_args()
    if os.geteuid() == 0:
        print("GV18 REPLAY SETUP: run as a user who is not root")
        return 2
    shutil.rmtree(args.out, ignore_errors=True)
    args.out.mkdir(parents=True)
    ops = json.loads(args.ops.read_text())
    wrapper = args.out / "model_node"
    wrapper.write_text(f'#!/bin/sh\n[ "$LOG_ID" = none ] && unset LOG_ID\nexec "{args.node}"\n')
    wrapper.chmod(0o755)
    A.update(out=args.out, node=wrapper, bootstrap=args.bootstrap, reader="", ops=ops, mm=args.out / "metamodels", procs=[], small=None, check="gv18")
    A["mm"].mkdir()
    shutil.copy(args.descriptor, A["mm"] / "json.json")
    A["opening"] = {"Install": {"model_id": "gv18", "metamodel_id": ops["digest"], "descriptor": args.descriptor.read_text()}}
    try:
        h = history()
        named = cases(h)
    except (SetUp, Fail, F.Reject, OSError, hc.HTTPException, ValueError, KeyError, TypeError, StopIteration, subprocess.SubprocessError) as e:
        where = "" if isinstance(e, (SetUp, Fail)) else f" at line {traceback.extract_tb(e.__traceback__)[-1].lineno}"
        print(f"GV18 REPLAY SETUP: the history: {type(e).__name__}{where}: {str(e)[:900]}", flush=True)
        return 2
    finally:
        for proc in A["procs"]:
            proc.stop()
        A["procs"].clear()
    print(f"GV18 replay history: model {h['log']}, {h['last']} records, pin {hashlib.sha256(h['bin']).hexdigest()}", flush=True)
    failed = False
    for name, (b, step) in named.items():
        try:
            judge_case(args.replayer, h, name, b, step)
            print(f"GV18 replay {name} PASS", flush=True)
        except SetUp as e:
            print(f"GV18 replay {name} SETUP: {str(e)[:900]}", flush=True)
            return 2
        except (Fail, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as e:
            failed = True
            where = "" if isinstance(e, Fail) else f" at line {traceback.extract_tb(e.__traceback__)[-1].lineno}"
            print(f"GV18 replay {name} FAIL: {type(e).__name__}{where}: {str(e)[:700]}", flush=True)
    print("GV18 REPLAY " + ("FAIL" if failed else "PASS"))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
