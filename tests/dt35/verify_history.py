#!/usr/bin/env python3
"""DT.35 oracle, part 3: note 28's own structural verifier (steps 1 to 9 of section 5.7, then
step 12's causal predicate) run over history files the Rust writer produced, as an independent
reader. The verifier is `dt28_vectors.py` beside this file, byte-identical to the vault's
`detune/notes/attachments/dt28_vectors.py` revision 3 (sha256 5305196e...fac3); it is loaded by
path and none of it is changed here.

  python3 -I verify_history.py vectors <dir>    the L1 vector files (records.jsonl,
                                                checkpoint-2.bin, checkpoint-2.sig)
  python3 -I verify_history.py run <run.json>   dt-bob's history of the model from the L2 run,
                                                and the other captured logs it lists (R-OTHERS)

Every check prints `DT.35 CHECK PY <id> PASS|FAIL <detail>`; the exit code is 0 only when all
pass. Spec: cea-cdrt-knowledge/spec/items/DT.35.md.
"""
import hashlib
import importlib.util
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
VECTORS_SHA256 = "5305196e6929b36c0abfda91344c7fcbfbaf259467544e939d77d89fea50fac3"


def load_dt28():
    # No __pycache__ beside the oracle: the tree under test stays clean.
    sys.dont_write_bytecode = True
    path = os.path.join(HERE, "dt28_vectors.py")
    with open(path, "rb") as fh:
        digest = hashlib.sha256(fh.read()).hexdigest()
    if digest != VECTORS_SHA256:
        print("DT.35 HARNESS ERROR dt28_vectors.py sha256 %s, expected %s" % (digest, VECTORS_SHA256))
        sys.exit(2)
    spec = importlib.util.spec_from_file_location("dt28_vectors", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


FAILED = []


def check(cid, ok, detail):
    print("DT.35 CHECK PY %s %s %s" % (cid, "PASS" if ok else "FAIL", detail))
    if not ok:
        FAILED.append(cid)


def read(path):
    try:
        with open(path, "rb") as fh:
            return fh.read()
    except OSError as e:
        return None


def vectors(d, directory):
    """The files the Rust writer wrote from note 28 section 5.8's inputs, read with the
    published pins: the checkpoint digest printed in the note, dt-alice's key, F1's id and
    the test session."""
    records = read(os.path.join(directory, "records.jsonl"))
    cp = read(os.path.join(directory, "checkpoint-2.bin"))
    sig = read(os.path.join(directory, "checkpoint-2.sig"))
    if records is None or cp is None or sig is None:
        missing = "files missing in %s: %s" % (directory, sorted(os.listdir(directory)) if os.path.isdir(directory) else "no directory")
        check("V-STRUCT", False, missing)
        check("V-CAUSAL", False, missing)
        return
    _, alice = d.test_key(b"dt-alice")
    pins = {
        "checkpoint_digest": bytes.fromhex("44ef5dbbdeab555bba6a6bcb6ca753b97c8b6a384c73b68861cb5cc0dc7effba"),
        "recorder": alice,
        "log_id": "0f1e2d3c4b5a69788796a5b4c3d2e1f0_json",
        "session": d.sha(b"cea-crdt/detune-test-genesis"),
    }
    got = d.verify_structure(records, cp, sig, pins)
    check("V-STRUCT", got == "structure-ok", got)
    got = d.verify_through_step12(records, cp, sig, pins)
    check("V-CAUSAL", got == "causal-ok", got)


def others(d, cfg):
    """R-OTHERS: every other captured log the run lists (dt-bob's and dt-alice's default logs)
    passes steps 1 to 9 and step 12 over its final checkpoint, checkpoint-<expected_last>.bin,
    pinned to its own recorder and log id and the run's session."""
    listed = cfg.get("others") or []
    bad = None if listed else "the run lists no other captured log"
    for o in listed:
        directory, last = o["history_dir"], o["expected_last"]
        records = read(os.path.join(directory, "records.jsonl"))
        cp = read(os.path.join(directory, "checkpoint-%d.bin" % last))
        sig = read(os.path.join(directory, "checkpoint-%d.sig" % last))
        if records is None or cp is None or sig is None:
            listing = sorted(os.listdir(directory)) if os.path.isdir(directory) else "no directory"
            bad = "records.jsonl or checkpoint-%d.bin/.sig missing in %s: %s" % (last, directory, listing)
            break
        pins = {
            "checkpoint_digest": d.sha(cp),
            "recorder": bytes.fromhex(o["recorder"]),
            "log_id": o["log_id"],
            "session": bytes.fromhex(cfg["session"]),
        }
        got = d.verify_through_step12(records, cp, sig, pins)
        if got != "causal-ok":
            bad = "%s: %s" % (o["log_id"], got)
            break
    check("R-OTHERS", bad is None, bad or "%s each verify through step 12" % [o["log_id"] for o in listed])


def run(d, run_json):
    """dt-bob's history of the model: the final checkpoint is checkpoint-<expected_last>.bin,
    whose number the L2 test registers from its own schedule; the pin is that file's SHA-256,
    the recorder, log id and session are the ones the test minted."""
    ids = ("R-STRUCT", "R-CAUSAL", "R-JSON", "R-CKPTS")
    try:
        with open(run_json) as fh:
            cfg = json.load(fh)
    except (OSError, ValueError) as e:
        for cid in ids + ("R-OTHERS",):
            check(cid, False, "no run description %s: %s" % (run_json, e))
        return
    others(d, cfg)
    directory = cfg["history_dir"]
    last = cfg["expected_last"]
    records = read(os.path.join(directory, "records.jsonl"))
    cp = read(os.path.join(directory, "checkpoint-%d.bin" % last))
    sig = read(os.path.join(directory, "checkpoint-%d.sig" % last))
    if records is None or cp is None or sig is None:
        listing = sorted(os.listdir(directory)) if os.path.isdir(directory) else "no directory"
        for cid in ids:
            check(cid, False, "records.jsonl or checkpoint-%d.bin/.sig missing in %s: %s" % (last, directory, listing))
        return
    pins = {
        "checkpoint_digest": d.sha(cp),
        "recorder": bytes.fromhex(cfg["recorder"]),
        "log_id": cfg["log_id"],
        "session": bytes.fromhex(cfg["session"]),
    }
    got = d.verify_structure(records, cp, sig, pins)
    check("R-STRUCT", got == "structure-ok", "%s (checkpoint-%d, %d bytes of records)" % (got, last, len(records)))
    got = d.verify_through_step12(records, cp, sig, pins)
    check("R-CAUSAL", got == "causal-ok", got)

    # Each line is exactly the bytes the frozen format prints for the record it decodes to.
    lines = records.split(b"\n")
    bad = None
    for i, line in enumerate(lines[:-1], 1):
        try:
            rec = d.parse_line(line)
        except d.Reject as r:
            bad = "line %d unreadable (%s)" % (i, r)
            break
        if d.json_line(rec, rec["link"]) != line + b"\n":
            bad = "line %d is not the canonical rendering of its record" % i
            break
    if lines[-1] != b"":
        bad = bad or "the file does not end with a line feed"
    check("R-JSON", bad is None, bad or "%d lines, each canonical" % (len(lines) - 1))

    # Every checkpoint the run left verifies over the prefix of the records it covers.
    pattern = re.compile(r"^checkpoint-(\d+)\.bin$")
    found = sorted(int(m.group(1)) for m in (pattern.match(n) for n in os.listdir(directory)) if m)
    bad = None
    for n in found:
        cpn = read(os.path.join(directory, "checkpoint-%d.bin" % n))
        sgn = read(os.path.join(directory, "checkpoint-%d.sig" % n))
        if sgn is None:
            bad = "checkpoint-%d.sig missing" % n
            break
        prefix = b"".join(line + b"\n" for line in lines[:n]) if n <= len(lines) - 1 else records
        got = d.verify_structure(prefix, cpn, sgn, dict(pins, checkpoint_digest=d.sha(cpn)))
        if got != "structure-ok":
            bad = "checkpoint-%d over records 1..%d: %s" % (n, n, got)
            break
    check("R-CKPTS", bad is None and found != [], bad or "checkpoints %s each verify over their prefix" % found)


def main():
    if len(sys.argv) != 3 or sys.argv[1] not in ("vectors", "run"):
        print(__doc__)
        return 2
    d = load_dt28()
    if sys.argv[1] == "vectors":
        vectors(d, sys.argv[2])
    else:
        run(d, sys.argv[2])
    print("DT.35 PY %s: %s" % (sys.argv[1], "PASS" if not FAILED else "FAIL %s" % FAILED))
    return 0 if not FAILED else 1


if __name__ == "__main__":
    sys.exit(main())
