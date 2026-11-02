#!/usr/bin/env python3
"""Note 28 revision 3 exact-bytes vectors: the DT.34 history record, chain and checkpoint,
and the DT.20 transfer statement.

Run: python3 -I dt28_vectors.py [--json OUT]
Needs Python 3.10+ and the `cryptography` package (Ed25519 only).
Prints every vector, runs the structural verifier on the untampered files and on each
tampered variant, evaluates the causal predicate of step 12 on its own fixtures, and exits
1 if any expectation fails.

Revision 3 (note 33 findings 1 and 3) changes no vector byte: step 9 now reads the whole
v2 preimage and requires a record to be local exactly when its author is the recording
principal (issue-origin-mismatch); step 12's predicate is stated per origin and evaluated
here directly after step 9, on fixtures for which steps 10 and 11 would pass.

What this is not: the model preimages are laid out as note 28 section 2.2 lists the v2
fields, but their operation bytes are synthetic and no Rust writer produced them (DT.18's
validator produces the authoritative v2 preimage vector). The verifier here covers the
checkpoint, the chain, the per-record checks and the causal predicate; it does not
validate a governance DAG, re-decide admission or replay operations (steps 10, 11, 13).
The final version digest and the transfer's snapshot and log bytes are labelled stand-ins.
"""
import base64, hashlib, json, sys
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

RECORD_TAG = b"cea-crdt/detune-history-record\n"
CHAIN_TAG = b"cea-crdt/detune-history-chain\n"
CHECKPOINT_TAG = b"cea-crdt/detune-history-checkpoint\n"
MODEL_V2_DOMAIN = b"moirai/model/v2\x00"
TRANSFER_DOMAIN = b"moirai/state-transfer/v1\x00"
FORMAT_VERSION = 1
ISSUE = {"remote": 1, "local": 2}
ADMISSION = {"gate-admit": 1, "local-ungated": 2, "fence-admit": 3}  # 3 is encoded but unsupported in v1
SUPPORTED_PAIRS = {(1, 1), (2, 2)}


class Reject(Exception):
    pass


# The self-delimiting writer of moirai-governance/src/encoding.rs at eab1c73: big-endian
# integers, u32 length prefixes, fixed 32-byte hashes and keys.
def u8(n):
    return bytes([n])


def u32(n):
    if not 0 <= n < 2**32:
        raise Reject("length-out-of-range")
    return n.to_bytes(4, "big")


def u64(n):
    return n.to_bytes(8, "big")


def bstr(b):
    return u32(len(b)) + b


def sstr(s):
    return bstr(s.encode("utf-8"))


def hashes(hs):
    hs = sorted(hs)
    if len(set(hs)) != len(hs):
        raise Reject("duplicate-hash")
    return u32(len(hs)) + b"".join(hs)


class Reader:
    def __init__(self, data):
        self.d, self.i = data, 0

    def take(self, n):
        if self.i + n > len(self.d):
            raise Reject("truncated")
        out = self.d[self.i:self.i + n]
        self.i += n
        return out

    def u8(self):
        return self.take(1)[0]

    def u32(self):
        return int.from_bytes(self.take(4), "big")

    def u64(self):
        return int.from_bytes(self.take(8), "big")

    def bstr(self):
        return self.take(self.u32())

    def sstr(self):
        try:
            return self.bstr().decode("utf-8")
        except UnicodeDecodeError:
            raise Reject("bad-utf8")

    def hashes(self, nonempty=True):
        hs = [self.take(32) for _ in range(self.u32())]
        if hs != sorted(set(hs)) or (nonempty and not hs):
            raise Reject("hash-set-not-canonical")
        return hs

    def end(self):
        if self.i != len(self.d):
            raise Reject("trailing-bytes")


def sha(b):
    return hashlib.sha256(b).digest()


def test_key(name):
    k = Ed25519PrivateKey.from_private_bytes(sha(b"cea-crdt/detune-test-seed/" + name))
    return k, k.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)


# ---- A model operation preimage laid out as note 28 section 2.2 (synthetic operation bytes).
def model_preimage(log_id, origin_key, seq, lamport, version, gref, preds, op):
    out = MODEL_V2_DOMAIN + u8(1) + sstr(log_id) + sstr(origin_key.hex()) + u64(seq) + u64(lamport)
    entries = sorted((k.hex(), n) for k, n in version.items() if n > 0)
    out += u32(len(entries)) + b"".join(sstr(k) + u64(n) for k, n in entries)
    return out + hashes(gref) + hashes(preds) + bstr(op)


def parse_preimage(pre):
    """Every field of a v2 preimage (note 28 section 2.2), read to its last byte; any other
    shape is refused, which step 9 reports as preimage-domain."""
    r = Reader(pre)
    if r.take(len(MODEL_V2_DOMAIN)) != MODEL_V2_DOMAIN or r.u8() != 1:
        raise Reject("preimage-domain")
    out = {"log_id": r.sstr(), "origin": r.sstr(), "seq": r.u64(), "lamport": r.u64()}
    entries = [(r.sstr(), r.u64()) for _ in range(r.u32())]
    ids = [k for k, _ in entries]
    if ids != sorted(set(ids)) or any(n == 0 for _, n in entries):
        raise Reject("preimage-domain")
    out["version"] = dict(entries)
    out.update(gref=r.hashes(nonempty=False), preds=r.hashes(nonempty=False), op=r.bstr())
    r.end()
    return out


# ---- DT.34 record, chain and checkpoint (note 28 sections 5.3 and 5.4, revision 2).
def record_bytes(rec):
    return (RECORD_TAG + u8(FORMAT_VERSION) + sstr(rec["log_id"]) + u64(rec["index"])
            + u8(ISSUE[rec["issue"]]) + u8(ADMISSION[rec["admission"]]) + rec["author"] + rec["signature"]
            + bstr(rec["preimage"]) + rec["op_digest"] + hashes(rec["receiver_heads"]))


def link0(log_id, recorder):
    return sha(CHAIN_TAG + u8(FORMAT_VERSION) + u8(0) + sstr(log_id) + recorder)


def link_next(prev, rbytes):
    return sha(CHAIN_TAG + u8(FORMAT_VERSION) + u8(1) + prev + rbytes)


def json_line(rec, link):
    return json.dumps({"log_id": rec["log_id"], "index": rec["index"], "issue": rec["issue"],
                       "admission": rec["admission"], "author": rec["author"].hex(),
                       "signature": rec["signature"].hex(),
                       "preimage": base64.b64encode(rec["preimage"]).decode(),
                       "op_digest": rec["op_digest"].hex(),
                       "receiver_heads": [h.hex() for h in sorted(rec["receiver_heads"])],
                       "link": link.hex()}, separators=(",", ":"), sort_keys=True).encode() + b"\n"


def chain_file(recs, recorder):
    link, lines, links = link0(recs[0]["log_id"], recorder), [], []
    for rec in recs:
        link = link_next(link, record_bytes(rec))
        links.append(link)
        lines.append(json_line(rec, link))
    return b"".join(lines), links


def checkpoint_bytes(cp):
    frontier = sorted(cp["frontier"].items())
    return (CHECKPOINT_TAG + u8(FORMAT_VERSION) + sstr(cp["log_id"]) + cp["recorder"] + u64(cp["last"])
            + cp["head"] + u32(len(frontier)) + b"".join(k + u64(n) for k, n in frontier)
            + cp["version_digest"] + cp["rules_digest"] + cp["session"] + hashes(cp["gov_heads"]))


def parse_checkpoint(data):
    r = Reader(data)
    if r.take(len(CHECKPOINT_TAG)) != CHECKPOINT_TAG or r.u8() != FORMAT_VERSION:
        raise Reject("checkpoint-malformed")
    cp = {"log_id": r.sstr(), "recorder": r.take(32), "last": r.u64(), "head": r.take(32)}
    keys = []
    for _ in range(r.u32()):
        k, n = r.take(32), r.u64()
        if n == 0:
            raise Reject("checkpoint-malformed")
        keys.append(k)
    if keys != sorted(set(keys)):
        raise Reject("checkpoint-malformed")
    cp.update(version_digest=r.take(32), rules_digest=r.take(32), session=r.take(32), gov_heads=r.hashes())
    r.end()
    return cp


def parse_line(line):
    try:
        o = json.loads(line)
        rec = {"log_id": o["log_id"], "index": o["index"], "issue": o["issue"], "admission": o["admission"],
               "author": bytes.fromhex(o["author"]), "signature": bytes.fromhex(o["signature"]),
               "preimage": base64.b64decode(o["preimage"], validate=True),
               "op_digest": bytes.fromhex(o["op_digest"]),
               "receiver_heads": [bytes.fromhex(h) for h in o["receiver_heads"]], "link": bytes.fromhex(o["link"])}
    except (ValueError, KeyError, TypeError, AttributeError):
        raise Reject("record-unreadable")
    if (set(o) != {"log_id", "index", "issue", "admission", "author", "signature", "preimage", "op_digest",
                   "receiver_heads", "link"} or type(rec["index"]) is not int
            or len(rec["author"]) != 32 or len(rec["signature"]) != 64 or len(rec["op_digest"]) != 32
            or any(len(h) != 32 for h in rec["receiver_heads"]) or len(rec["link"]) != 32
            or base64.b64encode(rec["preimage"]).decode() != o["preimage"]):
        raise Reject("record-unreadable")
    if (rec["issue"] not in ISSUE or rec["admission"] not in ADMISSION
            or rec["receiver_heads"] != sorted(set(rec["receiver_heads"])) or not rec["receiver_heads"]):
        raise Reject("record-unreadable")
    return rec


def verify_structure(records_file, cp_file, sig, pins, issue_check=True):
    """Steps 1 to 9 of note 28 section 5.7 (revision 3); returns 'structure-ok' or the first failure.
    issue_check=False is a mutation arm that drops the issue-origin check."""
    try:
        structure(records_file, cp_file, sig, pins, issue_check)
        return "structure-ok"
    except Reject as r:
        return str(r)


def verify_through_step12(records_file, cp_file, sig, pins, **mutation):
    """Steps 1 to 9, then step 12's causal predicate. Steps 10 and 11 need a governance DAG
    and are skipped: use only on fixtures whose admission would pass."""
    try:
        recs = structure(records_file, cp_file, sig, pins)
    except Reject as r:
        return str(r)
    return causal_check(recs, **mutation)


def causal_check(recs, seq_conjunct=True, origin_next=True, dependencies=True, literal_rev2=False):
    """Step 12 (revision 3, note 33 finding 1). For record i with origin p, sequence s and
    version v, and delivered[] the counts of records 1 to i-1 (absent is zero):
    s == v[p], else sequence-mismatch; v[p] == delivered[p] + 1 and v[q] <= delivered[q]
    for every q != p, else causal-gap. Checked before record i advances delivered[].
    The keyword flags are mutation arms: each drops one conjunct, and literal_rev2 applies
    revision 2's wording, under which no count may exceed delivered, the origin's included."""
    delivered = {}
    for rec in recs:
        i, pre = rec["index"], parse_preimage(rec["preimage"])
        p, v = pre["origin"], pre["version"]
        if literal_rev2:
            if any(n > delivered.get(q, 0) for q, n in v.items()):
                return "causal-gap at %d" % i
        else:
            if seq_conjunct and pre["seq"] != v.get(p, 0):
                return "sequence-mismatch at %d" % i
            if origin_next and v.get(p, 0) != delivered.get(p, 0) + 1:
                return "causal-gap at %d" % i
            if dependencies and any(n > delivered.get(q, 0) for q, n in v.items() if q != p):
                return "causal-gap at %d" % i
        delivered[p] = v.get(p, 0)
    return "causal-ok"


def structure(records_file, cp_file, sig, pins, issue_check=True):
    """Steps 1 to 9; returns the decoded records or raises the first failure."""
    if sha(cp_file) != pins["checkpoint_digest"]:
        raise Reject("checkpoint-not-selected")
    cp = parse_checkpoint(cp_file)
    if cp["log_id"] != pins["log_id"] or cp["recorder"] != pins["recorder"]:
        raise Reject("checkpoint-context")
    try:
        Ed25519PublicKey.from_public_bytes(cp["recorder"]).verify(sig, cp_file)
    except (InvalidSignature, ValueError):
        raise Reject("checkpoint-signature")
    if cp["session"] != pins["session"]:
        raise Reject("session-mismatch")
    lines = records_file.split(b"\n")
    if lines[-1] != b"":
        raise Reject("record-unreadable")
    recs = []
    for i, line in enumerate(lines[:-1], 1):
        try:
            recs.append(parse_line(line))
        except Reject:
            raise Reject("record-unreadable at %d" % i)
    if [r["index"] for r in recs] != list(range(1, len(recs) + 1)) or len(recs) != cp["last"]:
        raise Reject("range-mismatch")
    link = link0(cp["log_id"], cp["recorder"])
    for rec in recs:
        link = link_next(link, record_bytes(rec))
        if link != rec["link"]:
            raise Reject("chain-mismatch at %d" % rec["index"])
    if link != cp["head"]:
        raise Reject("chain-mismatch at final head")
    for rec in recs:
        i = rec["index"]
        if (ISSUE[rec["issue"]], ADMISSION[rec["admission"]]) not in SUPPORTED_PAIRS:
            raise Reject("unsupported-admission at %d" % i)
        if rec["log_id"] != cp["log_id"]:
            raise Reject("log-binding at %d" % i)
        if sha(rec["preimage"]) != rec["op_digest"]:
            raise Reject("digest-mismatch at %d" % i)
        try:
            pre = parse_preimage(rec["preimage"])
        except Reject:
            raise Reject("preimage-domain at %d" % i)
        if pre["log_id"] != cp["log_id"]:
            raise Reject("log-binding at %d" % i)
        try:
            Ed25519PublicKey.from_public_bytes(rec["author"]).verify(rec["signature"], rec["preimage"])
        except (InvalidSignature, ValueError):
            raise Reject("signature at %d" % i)
        if pre["origin"] != rec["author"].hex():
            raise Reject("origin-mismatch at %d" % i)
        # Revision 3, note 33 finding 3: local exactly when the author is the recording principal.
        if issue_check and (rec["issue"] == "local") != (rec["author"] == cp["recorder"]):
            raise Reject("issue-origin-mismatch at %d" % i)
    return recs


# ---- DT.20 transfer statement (note 28 section 3.4, revision 2).
def transfer_statement(st):
    frontier = sorted(st["frontier"].items())
    return (TRANSFER_DOMAIN + u8(1) + st["requester"] + st["donor"] + st["nonce"] + sstr(st["log_id"])
            + st["rules_digest"] + st["session"] + hashes(st["donor_heads"])
            + u32(len(frontier)) + b"".join(k + u64(n) for k, n in frontier)
            + sha(st["snapshot"]) + u64(len(st["snapshot"])) + sha(st["log"]) + u64(len(st["log"])))


def main():
    args = sys.argv[1:]
    failures = []

    def expect(label, got, want):
        ok = got == want
        print(("ok   " if ok else "FAIL ") + label + ": " + str(got))
        if not ok:
            failures.append(label)

    alice_key, alice = test_key(b"dt-alice")
    bob_key, bob = test_key(b"dt-bob")
    jo_key, jo = test_key(b"dt-jo")
    expect("dt-alice key as in DT.19", alice.hex(), "fcdaf72d142c59255e95b7e7a13cf0641aa92cd606ded2b9f0385409c13c54af")
    session = sha(b"cea-crdt/detune-test-genesis")
    h1, h2 = sha(b"cea-crdt/detune-test-head/1"), sha(b"cea-crdt/detune-test-head/2")
    rules = bytes.fromhex("b3ee4308f9789314083f42e4798718e2f5d9c0961acf290c39317798eeafa5c7")
    f1 = "0f1e2d3c4b5a69788796a5b4c3d2e1f0_json"
    f2 = "00112233445566778899aabbccddeeff_json"
    version_stand_in = sha(b"cea-crdt/detune-test-version-digest")

    def make_record(index, issue, key, pub, seq, lamport, version, gref, preds, op, rheads, log_id=f1,
                    admission=None):
        pre = model_preimage(log_id, pub, seq, lamport, version, gref, preds, op)
        return {"log_id": f1, "index": index, "issue": issue,
                "admission": admission or ("gate-admit" if issue == "remote" else "local-ungated"),
                "author": pub, "signature": key.sign(pre), "preimage": pre, "op_digest": sha(pre),
                "receiver_heads": rheads}

    r1 = make_record(1, "local", alice_key, alice, 1, 1, {alice: 1}, [h1], [],
                     b'{"synthetic":"dt34 vector, record 1"}', [h1])
    r2 = make_record(2, "remote", bob_key, bob, 1, 2, {alice: 1, bob: 1}, [h1], [r1["op_digest"]],
                     b'{"synthetic":"dt34 vector, record 2"}', [h2])

    def build(recs, signer=alice_key, recorder=alice):
        records_file, links = chain_file(recs, recorder)
        cp = {"log_id": f1, "recorder": recorder, "last": len(recs), "head": links[-1],
              "frontier": {alice: 1, bob: 1} if len(recs) == 2 else {alice: 1},
              "version_digest": version_stand_in, "rules_digest": rules, "session": session, "gov_heads": [h2]}
        cpb = checkpoint_bytes(cp)
        return records_file, links, cpb, signer.sign(cpb)

    records_file, links, cpb, cpsig = build([r1, r2])
    pins = {"checkpoint_digest": sha(cpb), "recorder": alice, "log_id": f1, "session": session}

    print("\nDT.34 record 1 (%d bytes): %s" % (len(record_bytes(r1)), record_bytes(r1).hex()))
    print("DT.34 record 2 (%d bytes): %s" % (len(record_bytes(r2)), record_bytes(r2).hex()))
    print("link(0) %s\nlink(1) %s\nlink(2) %s" % (link0(f1, alice).hex(), links[0].hex(), links[1].hex()))
    print("records.jsonl (%d bytes, sha256 %s):\n%s" % (len(records_file), sha(records_file).hex(),
                                                        records_file.decode()))
    print("checkpoint-2.bin (%d bytes): %s" % (len(cpb), cpb.hex()))
    print("checkpoint digest (HistoryCheckpointDigest): %s" % sha(cpb).hex())
    print("checkpoint-2.sig (dt-alice): %s\n" % cpsig.hex())

    expect("C2 untampered files", verify_structure(records_file, cpb, cpsig, pins), "structure-ok")

    # File-only tampering: the original checkpoint and pin stay; the earliest failing check answers.
    def flip(rec):
        pre = bytearray(rec["preimage"])
        pre[-3] ^= 0x01  # one byte of the synthetic operation
        return dict(rec, preimage=bytes(pre))

    tampered, _ = chain_file([r1, r2], alice)
    lines = tampered.split(b"\n")
    o = json.loads(lines[1])
    o["preimage"] = base64.b64encode(flip(r2)["preimage"]).decode()
    lines[1] = json.dumps(o, separators=(",", ":"), sort_keys=True).encode()
    expect("H1 one operation byte flipped in record 2", verify_structure(b"\n".join(lines), cpb, cpsig, pins),
           "chain-mismatch at 2")
    expect("H5 final record truncated", verify_structure(records_file.split(b"\n", 1)[0] + b"\n", cpb, cpsig, pins),
           "range-mismatch")
    r1_heads = dict(r1, receiver_heads=[h2])
    h6_file, _ = chain_file([r1_heads, r2], alice)
    expect("H6 record 1 receiver heads rewritten, later links recomputed", verify_structure(h6_file, cpb, cpsig, pins),
           "chain-mismatch at final head")
    _, _, h7_cp, h7_sig = build([r1_heads, r2], signer=bob_key)
    expect("H7 H6 plus a checkpoint signed by dt-bob, original pin", verify_structure(h6_file, h7_cp, h7_sig, pins),
           "checkpoint-not-selected")
    expect("H7s the same, pin set to the forged checkpoint (signature oracle)",
           verify_structure(h6_file, h7_cp, h7_sig, dict(pins, checkpoint_digest=sha(h7_cp))),
           "checkpoint-signature")
    old_file, _, old_cp, old_sig = build([r1])
    expect("H11 an older valid pair (records 1..1 and its checkpoint)",
           verify_structure(old_file, old_cp, old_sig, pins), "checkpoint-not-selected")

    # Receiver-signed fixtures: internally consistent chain and checkpoint, re-signed with the
    # fixture recording key and pinned, so that a deeper check is the first to fail.
    def fixture(recs):
        f, _, c, s = build(recs)
        return f, c, s, dict(pins, checkpoint_digest=sha(c))

    f, c, s, p = fixture([r1, flip(r2)])
    expect("H1s fixture: operation byte flipped, chain and checkpoint consistent", verify_structure(f, c, s, p),
           "digest-mismatch at 2")
    r2_flip = flip(r2)
    r2_flip["op_digest"] = sha(r2_flip["preimage"])
    f, c, s, p = fixture([r1, r2_flip])
    expect("H1s' fixture: flipped byte with its digest recomputed", verify_structure(f, c, s, p), "signature at 2")
    r2_b = make_record(2, "remote", bob_key, bob, 1, 2, {alice: 1, bob: 1}, [h1], [r1["op_digest"]],
                       b'{"synthetic":"dt34 vector, record 2"}', [h2], log_id=f2)
    f, c, s, p = fixture([r1, r2_b])
    expect("H10s fixture: record 2 signed for log B, spliced into F1's file", verify_structure(f, c, s, p),
           "log-binding at 2")
    f, c, s, p = fixture([r1, dict(r2, admission="fence-admit")])
    expect("H13s fixture: a fence admission", verify_structure(f, c, s, p), "unsupported-admission at 2")

    # Revision 3, note 33 finding 3: issue identity. Re-chained, re-signed and pinned fixtures.
    h17 = fixture([r1, dict(r2, issue="local", admission="local-ungated")])
    expect("H17s fixture: dt-bob's operation labelled local in dt-alice's recording", verify_structure(*h17),
           "issue-origin-mismatch at 2")
    expect("MUT without the issue-origin check passes H17s", verify_structure(*h17, issue_check=False),
           "structure-ok")
    h18 = fixture([dict(r1, issue="remote", admission="gate-admit"), r2])
    expect("H18s fixture: dt-alice's own operation labelled remote", verify_structure(*h18),
           "issue-origin-mismatch at 1")
    expect("MUT without the issue-origin check passes H18s", verify_structure(*h18, issue_check=False),
           "structure-ok")

    # Revision 3, note 33 finding 1: step 12's causal predicate, evaluated after steps 1 to 9.
    expect("C2 untampered files through step 12", verify_through_step12(records_file, cpb, cpsig, pins), "causal-ok")
    f, c, s, p = fixture([r1])
    expect("C3 positive first record: dt-alice's sequence 1, version {dt-alice: 1}",
           verify_through_step12(f, c, s, p), "causal-ok")
    expect("MUT revision 2's literal predicate rejects C3's first record",
           verify_through_step12(f, c, s, p, literal_rev2=True), "causal-gap at 1")

    def bob_record(seq, version):
        return make_record(2, "remote", bob_key, bob, seq, 2, version, [h1], [r1["op_digest"]],
                           b'{"synthetic":"dt34 vector, record 2"}', [h2])

    h14 = fixture([r1, bob_record(2, {alice: 1, bob: 2})])
    expect("H14s fixture: dt-bob's origin sequence skipped (sequence 2, count 2, none delivered)",
           verify_through_step12(*h14), "causal-gap at 2")
    expect("MUT without the origin-next conjunct passes H14s", verify_through_step12(*h14, origin_next=False),
           "causal-ok")
    h15 = fixture([r1, bob_record(2, {alice: 1, bob: 1})])
    expect("H15s fixture: dt-bob's sequence 2 against his version count 1",
           verify_through_step12(*h15), "sequence-mismatch at 2")
    expect("MUT without the sequence conjunct passes H15s", verify_through_step12(*h15, seq_conjunct=False),
           "causal-ok")
    h16 = fixture([r1, bob_record(1, {alice: 2, bob: 1})])
    expect("H16s fixture: dt-bob's version names dt-alice's undelivered 2",
           verify_through_step12(*h16), "causal-gap at 2")
    expect("MUT without the dependency conjunct passes H16s", verify_through_step12(*h16, dependencies=False),
           "causal-ok")

    # DT.20 transfer statement.
    nonce = sha(b"cea-crdt/detune-test-nonce/1")
    snapshot, log = b'{"synthetic":"dt20 snapshot bytes"}', b'{"synthetic":"dt20 uncompressed log bytes"}'
    st = transfer_statement({"requester": jo, "donor": alice, "nonce": nonce, "log_id": f1, "rules_digest": rules,
                             "session": session, "donor_heads": [h1, h2], "frontier": {alice: 9, bob: 5},
                             "snapshot": snapshot, "log": log})
    st_sig = alice_key.sign(st)
    print("\nDT.20 statement (%d bytes): %s" % (len(st), st.hex()))
    print("DT.20 statement signature (dt-alice): %s" % st_sig.hex())
    Ed25519PublicKey.from_public_bytes(alice).verify(st_sig, st)
    expect("DT.20 statement verifies under dt-alice", True, True)
    try:
        Ed25519PublicKey.from_public_bytes(alice).verify(st_sig, MODEL_V2_DOMAIN + st[len(TRANSFER_DOMAIN):])
        cross = "accepted"
    except InvalidSignature:
        cross = "refused"
    expect("S10 the statement's signature over the same fields under the model domain", cross, "refused")

    if "--json" in args:
        out = {"records_jsonl": records_file.decode(), "record_bytes_hex": [record_bytes(r).hex() for r in (r1, r2)],
               "links_hex": [link0(f1, alice).hex()] + [x.hex() for x in links], "checkpoint_hex": cpb.hex(),
               "checkpoint_digest": sha(cpb).hex(), "checkpoint_sig": cpsig.hex(), "transfer_statement_hex": st.hex(),
               "transfer_signature": st_sig.hex()}
        with open(args[args.index("--json") + 1], "w") as fh:
            json.dump(out, fh, indent=1)
    print("\n%d failure(s)" % len(failures))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
