#!/usr/bin/env python3
"""DT.36 oracle, part 2: audit_replay against note 28's vectors and fixtures, and against a real history.

Spec: cea-cdrt-knowledge/spec/items/DT.36.md (quick lane), note 28 revision 3 sections 5.3 to 5.8,
note 25 section 1.4 (the history gate).

  python3 -I cases.py vectors --tool BIN --out DIR --revision REV
  python3 -I cases.py run     --tool BIN --out DIR --revision REV --bundle DIR

`vectors`: the bytes and fixtures of note 28 section 5.8 and revision 3, built with note 28's own
script (tests/dt35/dt28_vectors.py, loaded by path, sha256 checked), each handed to audit_replay with
`--steps 1-9,12`, as the note's verifier evaluates them (steps 10, 11 and 13 need a governance DAG and
real operations, which the synthetic vectors do not have).

`run`: dt-alice's history from tests' dt36_audit_replay_l2 run (the bundle), untampered and under
every tamper the spec registers, each handed to audit_replay with all thirteen steps.

Every case prints `DT.36 CHECK VEC|TOOL <id> PASS|FAIL <detail>`. A case passes only if the exit code,
the last stdout line and the report agree with the expectation. Seeds are read from their files and
never printed. A fault of this script is a `DT.36 HARNESS ERROR` line and exit 3.
"""
import base64, hashlib, importlib.util, json, os, subprocess, sys

HERE = os.path.dirname(os.path.abspath(__file__))
VECTORS = os.path.join(HERE, "..", "dt35", "dt28_vectors.py")
VECTORS_SHA = "5305196e6929b36c0abfda91344c7fcbfbaf259467544e939d77d89fea50fac3"
SEED_DOMAIN = b"moirai/governance/v1/seed\x00"  # moirai-governance/src/key.rs, from_phrase

# The step each note 28 code belongs to (section 5.7).
STEP = {"checkpoint-not-selected": 1, "checkpoint-malformed": 2, "checkpoint-context": 3,
        "checkpoint-signature": 4, "session-mismatch": 5, "record-unreadable": 6, "range-mismatch": 7,
        "chain-mismatch": 8, "unsupported-admission": 9, "log-binding": 9, "digest-mismatch": 9,
        "preimage-domain": 9, "signature": 9, "origin-mismatch": 9, "issue-origin-mismatch": 9,
        "genesis-mismatch": 10, "dag-invalid": 10, "head-unknown": 10, "receiver-head-unknown": 11,
        "gref-not-in-cut": 11, "not-admitted": 11, "local-author-not-writer": 11,
        "sequence-mismatch": 12, "causal-gap": 12, "replay-mismatch": 13}


def harness(why):
    print("DT.36 HARNESS ERROR %s" % why)
    sys.exit(3)


def load_vectors():
    with open(VECTORS, "rb") as fh:
        got = hashlib.sha256(fh.read()).hexdigest()
    if got != VECTORS_SHA:
        harness("dt28_vectors.py sha256 %s, registered %s" % (got, VECTORS_SHA))
    sys.dont_write_bytecode = True
    spec = importlib.util.spec_from_file_location("dt28_vectors", VECTORS)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


V = load_vectors()
sha = V.sha
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey  # noqa: E402
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat  # noqa: E402


def pub_of(key):
    return key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)


def expected_line(code, steps):
    if code is None:
        return "AUDIT-REPLAY: PASS steps %s" % steps
    return "AUDIT-REPLAY: FAIL step %d %s" % (STEP[code.split(" at ")[0]], code)


def run_tool(tool, case_dir, files, pins, steps, revision, extra=()):
    report = os.path.join(case_dir, "report.json")
    if os.path.exists(report):
        os.remove(report)
    args = [tool, "--records", files["records"], "--checkpoint", files["checkpoint"],
            "--signature", files["signature"], "--pin", pins["pin"], "--log-id", pins["log_id"],
            "--recorder", pins["recorder"], "--genesis", pins["genesis"], "--steps", steps,
            "--producer-revision", revision, "--replayer-revision", revision, "--report", report]
    args += list(extra)
    if not os.access(tool, os.X_OK):
        return None, "", None, "audit_replay not built: %s" % tool
    try:
        p = subprocess.run(args, capture_output=True, timeout=120)
    except subprocess.TimeoutExpired:
        return None, "", None, "timed out after 120 s"
    out = p.stdout.decode("utf-8", "replace").strip().splitlines()
    last = out[-1] if out else ""
    rep = None
    try:
        with open(report) as fh:
            rep = json.load(fh)
    except (OSError, ValueError):
        pass
    return p.returncode, last, rep, p.stderr.decode("utf-8", "replace")[-300:]


class Checks:
    def __init__(self, family, registered):
        self.family, self.registered, self.done, self.failed = family, registered, [], []

    def check(self, cid, ok, detail):
        if cid not in self.registered or cid in self.done:
            harness("check %s unregistered or checked twice" % cid)
        self.done.append(cid)
        print("DT.36 CHECK %s %s %s %s" % (self.family, cid, "PASS" if ok else "FAIL", str(detail)[:600]))
        if not ok:
            self.failed.append(cid)

    def finish(self):
        for cid in self.registered:
            if cid not in self.done:
                self.check(cid, False, "not reached")
        verdict = "PASS" if not self.failed else "FAIL"
        print("DT.36 CASE %s: %s (%d of %d, failed: %s)" % (self.family, verdict,
              len(self.registered) - len(self.failed), len(self.registered), self.failed))
        return 0 if not self.failed else 1


def case(checks, cid, tool, case_dir, files, pins, steps, revision, code, extra=(), more=None):
    """Run the tool once on one case; pass when exit, last line and report agree with `code`
    (None: a pass), and `more(report)` when given holds."""
    rc, last, rep, err = run_tool(tool, case_dir, files, pins, steps, revision, extra)
    want = expected_line(code, steps)
    ok = rc == (0 if code is None else 1) and last == want
    rep_ok = isinstance(rep, dict) and (
        (code is None and rep.get("verdict") == "pass" and rep.get("step") is None and rep.get("code") is None)
        or (code is not None and rep.get("verdict") == "fail"
            and rep.get("step") == STEP[code.split(" at ")[0]] and rep.get("code") == code))
    extra_ok, extra_why = True, ""
    if more is not None and ok and rep_ok:
        extra_ok, extra_why = more(rep)
    checks.check(cid, ok and rep_ok and extra_ok,
                 "want [%s] exit %d; got [%s] exit %s; report %s %s%s" % (
                     want, 0 if code is None else 1, last, rc,
                     "agrees" if rep_ok else "missing or disagrees: %s" % (json.dumps(rep)[:200] if rep else rep),
                     extra_why, ("" if ok else "; stderr " + err.replace("\n", " | "))))


def write_case(root, name, records_file, cp, sig):
    d = os.path.join(root, name)
    os.makedirs(d, exist_ok=True)
    files = {"records": os.path.join(d, "records.jsonl"), "checkpoint": os.path.join(d, "checkpoint.bin"),
             "signature": os.path.join(d, "checkpoint.sig")}
    for k, b in (("records", records_file), ("checkpoint", cp), ("signature", sig)):
        with open(files[k], "wb") as fh:
            fh.write(b)
    return d, files


# ---------------------------------------------------------------------------------------------------
# vectors: note 28 section 5.8 and revision 3's fixtures, rebuilt as dt28_vectors.main() builds them
# ---------------------------------------------------------------------------------------------------

VEC_IDS = ["VEC-C2", "VEC-H1", "VEC-H5", "VEC-H6", "VEC-H7", "VEC-H7s", "VEC-H11", "VEC-H1s",
           "VEC-H1s2", "VEC-H10s", "VEC-H13s", "VEC-H17s", "VEC-H18s", "VEC-C3", "VEC-H14s", "VEC-H15s",
           "VEC-H16s"]


def vectors(tool, out, revision):
    checks = Checks("VEC", VEC_IDS)
    alice_key, alice = V.test_key(b"dt-alice")
    bob_key, bob = V.test_key(b"dt-bob")
    session = sha(b"cea-crdt/detune-test-genesis")
    h1, h2 = sha(b"cea-crdt/detune-test-head/1"), sha(b"cea-crdt/detune-test-head/2")
    rules = bytes.fromhex("b3ee4308f9789314083f42e4798718e2f5d9c0961acf290c39317798eeafa5c7")
    f1 = "0f1e2d3c4b5a69788796a5b4c3d2e1f0_json"
    f2 = "00112233445566778899aabbccddeeff_json"
    version_stand_in = sha(b"cea-crdt/detune-test-version-digest")

    def make_record(index, issue, key, pub, seq, lamport, version, gref, preds, op, rheads, log_id=f1,
                    admission=None):
        pre = V.model_preimage(log_id, pub, seq, lamport, version, gref, preds, op)
        return {"log_id": f1, "index": index, "issue": issue,
                "admission": admission or ("gate-admit" if issue == "remote" else "local-ungated"),
                "author": pub, "signature": key.sign(pre), "preimage": pre, "op_digest": sha(pre),
                "receiver_heads": rheads}

    r1 = make_record(1, "local", alice_key, alice, 1, 1, {alice: 1}, [h1], [],
                     b'{"synthetic":"dt34 vector, record 1"}', [h1])
    r2 = make_record(2, "remote", bob_key, bob, 1, 2, {alice: 1, bob: 1}, [h1], [r1["op_digest"]],
                     b'{"synthetic":"dt34 vector, record 2"}', [h2])

    def build(recs, signer=alice_key, recorder=alice):
        records_file, links = V.chain_file(recs, recorder)
        cp = {"log_id": f1, "recorder": recorder, "last": len(recs), "head": links[-1],
              "frontier": {alice: 1, bob: 1} if len(recs) == 2 else {alice: 1},
              "version_digest": version_stand_in, "rules_digest": rules, "session": session, "gov_heads": [h2]}
        cpb = V.checkpoint_bytes(cp)
        return records_file, links, cpb, signer.sign(cpb)

    records_file, links, cpb, cpsig = build([r1, r2])
    # The files are note 28 section 5.8's, byte for byte.
    if (sha(records_file).hex() != "70692454654671cd556f9e791c743832d214bda71fd52af0127e85275681a7e4"
            or sha(cpb).hex() != "44ef5dbbdeab555bba6a6bcb6ca753b97c8b6a384c73b68861cb5cc0dc7effba"
            or cpsig.hex() != "434b7c399c6a078225fdb6a62f4e44ad7c3e3561cb99b9cc187798deef1d348d"
                              "d68ff7e382cac8b3471fbec8d86f35c436c67ccdf8c686c97f98f00e1bb8020e"):
        harness("the rebuilt vector files are not note 28 section 5.8's")
    base = {"log_id": f1, "recorder": alice.hex(), "genesis": session.hex(), "pin": sha(cpb).hex()}
    S = "1-9,12"

    def run(cid, rf, cp, sig, pins, code):
        d, files = write_case(out, cid, rf, cp, sig)
        case(checks, cid, tool, d, files, pins, S, revision, code)

    def fixture(recs):
        f, _, c, s = build(recs)
        return f, c, s, dict(base, pin=sha(c).hex())

    def flip(rec):
        pre = bytearray(rec["preimage"])
        pre[-3] ^= 0x01
        return dict(rec, preimage=bytes(pre))

    run("VEC-C2", records_file, cpb, cpsig, base, None)
    tampered, _ = V.chain_file([r1, r2], alice)
    lines = tampered.split(b"\n")
    o = json.loads(lines[1])
    o["preimage"] = base64.b64encode(flip(r2)["preimage"]).decode()
    lines[1] = json.dumps(o, separators=(",", ":"), sort_keys=True).encode()
    run("VEC-H1", b"\n".join(lines), cpb, cpsig, base, "chain-mismatch at 2")
    run("VEC-H5", records_file.split(b"\n", 1)[0] + b"\n", cpb, cpsig, base, "range-mismatch")
    r1_heads = dict(r1, receiver_heads=[h2])
    h6_file, _ = V.chain_file([r1_heads, r2], alice)
    run("VEC-H6", h6_file, cpb, cpsig, base, "chain-mismatch at final head")
    _, _, h7_cp, h7_sig = build([r1_heads, r2], signer=bob_key)
    run("VEC-H7", h6_file, h7_cp, h7_sig, base, "checkpoint-not-selected")
    run("VEC-H7s", h6_file, h7_cp, h7_sig, dict(base, pin=sha(h7_cp).hex()), "checkpoint-signature")
    old_file, _, old_cp, old_sig = build([r1])
    run("VEC-H11", old_file, old_cp, old_sig, base, "checkpoint-not-selected")
    run("VEC-H1s", *fixture([r1, flip(r2)]), "digest-mismatch at 2")
    r2_flip = flip(r2)
    r2_flip["op_digest"] = sha(r2_flip["preimage"])
    run("VEC-H1s2", *fixture([r1, r2_flip]), "signature at 2")
    r2_b = make_record(2, "remote", bob_key, bob, 1, 2, {alice: 1, bob: 1}, [h1], [r1["op_digest"]],
                       b'{"synthetic":"dt34 vector, record 2"}', [h2], log_id=f2)
    run("VEC-H10s", *fixture([r1, r2_b]), "log-binding at 2")
    run("VEC-H13s", *fixture([r1, dict(r2, admission="fence-admit")]), "unsupported-admission at 2")
    run("VEC-H17s", *fixture([r1, dict(r2, issue="local", admission="local-ungated")]),
        "issue-origin-mismatch at 2")
    run("VEC-H18s", *fixture([dict(r1, issue="remote", admission="gate-admit"), r2]),
        "issue-origin-mismatch at 1")
    run("VEC-C3", *fixture([r1]), None)

    def bob_record(seq, version):
        return make_record(2, "remote", bob_key, bob, seq, 2, version, [h1], [r1["op_digest"]],
                           b'{"synthetic":"dt34 vector, record 2"}', [h2])

    run("VEC-H14s", *fixture([r1, bob_record(2, {alice: 1, bob: 2})]), "causal-gap at 2")
    run("VEC-H15s", *fixture([r1, bob_record(2, {alice: 1, bob: 1})]), "sequence-mismatch at 2")
    run("VEC-H16s", *fixture([r1, bob_record(1, {alice: 2, bob: 1})]), "causal-gap at 2")
    return checks.finish()


# ---------------------------------------------------------------------------------------------------
# run: dt-alice's real history
# ---------------------------------------------------------------------------------------------------

TOOL_IDS = ["TOOL-C2", "TOOL-REPORT", "TOOL-H1", "TOOL-H2a", "TOOL-H2b", "TOOL-H5", "TOOL-H6", "TOOL-H4",
            "TOOL-H3", "TOOL-H3s", "TOOL-H8", "TOOL-H9a", "TOOL-H9b", "TOOL-H12s", "TOOL-CUTs", "TOOL-E1s",
            "TOOL-R13", "TOOL-R13d", "TOOL-C1"]


def read(path):
    with open(path, "rb") as fh:
        return fh.read()


def u32(n):
    return n.to_bytes(4, "big")


def u64(n):
    return n.to_bytes(8, "big")


def frontier_of(cpb):
    """The delivered frontier of a checkpoint (note 28 section 5.4, field 6), which
    dt28_vectors.parse_checkpoint checks but does not return."""
    r = V.Reader(cpb)
    r.take(len(V.CHECKPOINT_TAG) + 1)
    r.sstr()
    r.take(32 + 8 + 32)
    return {r.take(32): r.u64() for _ in range(r.u32())}


def reencode_op(pre):
    """The same preimage with its operation bytes (field 9) written as another JSON text of the same
    value: a space after every comma and colon outside strings. Every other byte is kept."""
    p = V.parse_preimage(pre)
    op = p["op"]
    value = json.loads(op)
    alt = json.dumps(value, separators=(", ", ": "), ensure_ascii=False).encode()
    if alt == op or json.loads(alt) != value:
        harness("the operation's alternative encoding is not a distinct text of the same value")
    head = pre[:len(pre) - 4 - len(op)]
    if pre[len(head):] != u32(len(op)) + op:
        harness("operation bytes are not the preimage's last field")
    return head + u32(len(alt)) + alt


def run_cases(tool, out, revision, bundle):
    checks = Checks("TOOL", TOOL_IDS)
    with open(os.path.join(bundle, "run.json")) as fh:
        run = json.load(fh)
    hist = os.path.join(bundle, "history")
    records_file = read(os.path.join(hist, "records.jsonl"))
    cpb = read(os.path.join(hist, run["checkpoint"]))
    cpsig = read(os.path.join(hist, run["signature"]))
    if sha(cpb).hex() != run["pin"]:
        harness("the bundle's checkpoint is not the pinned one")
    recorder = bytes.fromhex(run["recorder"])
    with open(run["recorder_seed_file"]) as fh:
        alice_key = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(fh.read().strip()))
    if pub_of(alice_key) != recorder:
        harness("the recorder's seed file does not hold the recorder's key")
    xavier_key = Ed25519PrivateKey.from_private_bytes(sha(SEED_DOMAIN + b"dt-xavier"))
    xavier = pub_of(xavier_key)
    if xavier.hex() != run["keys"]["xavier"]:
        harness("dt-xavier's test key does not match the run's")
    recs = [V.parse_line(l) for l in records_file.split(b"\n")[:-1]]
    cp = V.parse_checkpoint(cpb)
    cp["frontier"] = frontier_of(cpb)
    if V.checkpoint_bytes(cp) != cpb:
        harness("the bundle's checkpoint does not re-encode to its own bytes")
    if len(recs) != run["last"] or cp["last"] != run["last"]:
        harness("the bundle does not hold %d records and their checkpoint" % run["last"])
    log_id, last = run["log_id"], run["last"]
    keys = {k: bytes.fromhex(v) for k, v in run["keys"].items()}
    inv, apv = bytes.fromhex(run["roster_head"]), bytes.fromhex(run["approve_jo"])
    markers = run["markers"]

    def idx(marker):
        return markers.index(marker) + 1

    pins = {"log_id": log_id, "recorder": run["recorder"], "genesis": run["session"], "pin": run["pin"]}
    gov = os.path.join(bundle, "governance.json")
    rest = ["--governance", gov, "--rules", os.path.join(bundle, "rules.json"),
            "--served", os.path.join(bundle, "served.bin")]
    S = "1-13"

    def with_gov(path):
        r = list(rest)
        r[1] = os.path.join(bundle, path)
        return r

    def renumber(rs):
        return [dict(r, index=i) for i, r in enumerate(rs, 1)]

    def chain(rs):
        return V.chain_file(rs, recorder)

    def resign(rs, **changes):
        """Receiver-signed fixture: re-chained, a consistent checkpoint signed with the recording key,
        and the pin set to it (note 28 section 5.7, `s` fixtures)."""
        f, links = chain(rs)
        c = dict(cp, last=len(rs), head=links[-1])
        c.update(changes)
        cb = V.checkpoint_bytes(c)
        return f, cb, alice_key.sign(cb), dict(pins, pin=sha(cb).hex())

    def go(cid, rf, c, s, p, code, extra=None, more=None):
        d, files = write_case(out, cid, rf, c, s)
        case(checks, cid, tool, d, files, p, S, revision, code, extra if extra is not None else rest, more)

    # xavier's held write as a format-1 record, at the position dt-alice received it, carrying a
    # valid K_xavier signature: his sequence 1, every count dt-alice had delivered, the roster head
    # as his cut and as dt-alice's heads when it arrived.
    xr = run["x_received_after"]
    counts = {}
    for r in recs[:xr]:
        counts[r["author"]] = counts.get(r["author"], 0) + 1
    version = dict(counts)
    version[xavier] = 1
    x_pre = V.model_preimage(log_id, xavier, 1, 100, version, [inv], [recs[xr - 1]["op_digest"]],
                             read(os.path.join(bundle, "xavier-op.json")))
    x_rec = {"log_id": log_id, "index": xr + 1, "issue": "remote", "admission": "gate-admit", "author": xavier,
             "signature": xavier_key.sign(x_pre), "preimage": x_pre, "op_digest": sha(x_pre),
             "receiver_heads": [inv]}
    with_x = renumber(recs[:xr] + [x_rec] + recs[xr:])

    # C2 and the report.
    local = [r["index"] for r in recs if r["author"] == recorder]

    def report_ok(rep):
        got_local = rep.get("local")
        ok = (rep.get("records") == last and rep.get("producer_revision") == revision
              and rep.get("replayer_revision") == revision
              and isinstance(rep.get("admission_rule"), str) and rep.get("admission_rule") != ""
              and isinstance(got_local, list)
              and [x.get("index") for x in got_local] == local
              and all(x.get("gate_asked") is False and x.get("author_writer_at_heads") is True for x in got_local)
              and rep.get("replayed_export_sha256") == run["served_sha256"])
        return ok, "; report records %s, local %s (want %s, gate not asked, writer at heads), revisions %s/%s, " \
                   "rule %r, replayed export %s" % (rep.get("records"), got_local, local,
                                                     rep.get("producer_revision"), rep.get("replayer_revision"),
                                                     rep.get("admission_rule"), rep.get("replayed_export_sha256"))

    go("TOOL-C2", records_file, cpb, cpsig, pins, None)
    d, files = write_case(out, "TOOL-REPORT", records_file, cpb, cpsig)
    case(checks, "TOOL-REPORT", tool, d, files, pins, S, revision, None, rest, report_ok)

    # Note 25 section 1.4's six negative controls, file only: the original checkpoint and pin.
    k = idx("DT36-B2")
    lines = records_file.split(b"\n")
    o = json.loads(lines[k - 1])
    pre = bytearray(base64.b64decode(o["preimage"]))
    pre[-3] ^= 0x01
    o["preimage"] = base64.b64encode(bytes(pre)).decode()
    lines[k - 1] = json.dumps(o, separators=(",", ":"), sort_keys=True).encode()
    go("TOOL-H1", b"\n".join(lines), cpb, cpsig, pins, "chain-mismatch at %d" % k)
    k2 = idx("DT36-B3")
    lines = records_file.split(b"\n")
    go("TOOL-H2a", b"\n".join(lines[:k2 - 1] + lines[k2:]), cpb, cpsig, pins, "range-mismatch")
    f, _ = chain(renumber(recs[:k2 - 1] + recs[k2:]))
    go("TOOL-H2b", f, cpb, cpsig, pins, "range-mismatch")
    go("TOOL-H5", b"\n".join(lines[:last - 1]) + b"\n", cpb, cpsig, pins, "range-mismatch")
    rewritten = list(recs)
    rewritten[k - 1] = dict(recs[k - 1], receiver_heads=[apv])
    f, _ = chain(rewritten)
    go("TOOL-H6", f, cpb, cpsig, pins, "chain-mismatch at final head")
    f, _ = chain(with_x)
    go("TOOL-H4", f, cpb, cpsig, pins, "range-mismatch")
    swapped = renumber(recs[:k - 1] + [recs[k], recs[k - 1]] + recs[k + 1:])
    f, _ = chain(swapped)
    go("TOOL-H3", f, cpb, cpsig, pins, "chain-mismatch at final head")

    # The deeper checks, each with a receiver-signed fixture or another governance export.
    go("TOOL-H3s", *resign(swapped), "causal-gap at %d" % k)
    go("TOOL-H8", records_file, cpb, cpsig, pins, "genesis-mismatch", with_gov("governance-h8.json"))
    go("TOOL-H9a", records_file, cpb, cpsig, pins, "dag-invalid", with_gov("governance-h9a.json"))
    go("TOOL-H9b", records_file, cpb, cpsig, pins, "head-unknown", with_gov("governance-h9b.json"))
    kb4 = idx("DT36-B4")
    if V.parse_preimage(recs[kb4 - 1]["preimage"])["gref"] != [apv]:
        harness("DT36-B4 was not issued at Approve(jo)")
    h12 = list(recs)
    h12[kb4 - 1] = dict(recs[kb4 - 1], receiver_heads=[inv])
    go("TOOL-H12s", *resign(h12), "gref-not-in-cut at %d" % kb4)
    kj = idx("JO-EARLY")
    if V.parse_preimage(recs[kj - 1]["preimage"])["gref"] != [inv]:
        harness("JO-EARLY was not issued at the roster head")
    cut = list(recs)
    cut[kj - 1] = dict(recs[kj - 1], receiver_heads=[inv])
    go("TOOL-CUTs", *resign(cut), "not-admitted at %d" % kj)
    e1 = list(recs)
    alt = reencode_op(recs[k - 1]["preimage"])
    e1[k - 1] = dict(recs[k - 1], preimage=alt, op_digest=sha(alt))
    go("TOOL-E1s", *resign(e1), "signature at %d" % k)
    served = bytearray(read(os.path.join(bundle, "served.bin")))
    at = bytes(served).find(b"DT36-A1")
    if at < 0:
        harness("served bytes without DT36-A1")
    served[at + 5] = ord("Z")
    bad_served = os.path.join(out, "served-r13.bin")
    os.makedirs(out, exist_ok=True)
    with open(bad_served, "wb") as fh:
        fh.write(bytes(served))
    r13 = list(rest)
    r13[5] = bad_served
    go("TOOL-R13", records_file, cpb, cpsig, pins, "replay-mismatch", r13)
    vd = bytearray(cp["version_digest"])
    vd[-1] ^= 0x01
    go("TOOL-R13d", *resign(recs, version_digest=bytes(vd)), "replay-mismatch")

    # C1: the raw operation stream as a history: xavier's held write where dt-alice received it,
    # consistently chained, counted and signed by the recorder.
    frontier = dict(cp["frontier"])
    frontier[xavier] = 1
    go("TOOL-C1", *resign(with_x, frontier=frontier), "not-admitted at %d" % (xr + 1))
    return checks.finish()


def main():
    a = sys.argv[1:]
    if not a or a[0] not in ("vectors", "run"):
        harness("usage: cases.py vectors|run --tool BIN --out DIR --revision REV [--bundle DIR]")

    def opt(name):
        if name not in a:
            harness("missing %s" % name)
        return a[a.index(name) + 1]

    tool, out, revision = opt("--tool"), opt("--out"), opt("--revision")
    os.makedirs(out, exist_ok=True)
    if a[0] == "vectors":
        return vectors(tool, out, revision)
    return run_cases(tool, out, revision, opt("--bundle"))


if __name__ == "__main__":
    sys.exit(main())
