#!/usr/bin/env python3
"""DT.16 oracle data: the verifier corpus both verifiers are run on.

Oracle code, written by the validator before any implementation (spec:
cea-cdrt-knowledge/spec/items/DT.16.md). Nothing here reads the code under test.

The bytes come from the DT.19 contract's reference script, the vault file
detune/notes/attachments/dt19_vectors.py (revision 2, SHA-256 327344f1...), loaded
from the path given and checked by its digest: every case below is built exactly
as the script's main() builds it, and the expected result of each case is the
script's own verify() answer, cross-checked against the code note 27 section 11
lists. Two cases are not the script's: E1 and E2 (note 27 section 11, specified
for DT.16 and not computed by the script). They are computed here with an
explicit Ed25519 point arithmetic (RFC 8032 section 6, written out below and
checked against RFC 8032 TEST 1 and against the script's own signatures), and
their expected result is note 27's: attestation-signature-invalid under
verify_strict. The script does not decide them; what `cryptography` (OpenSSL)
answers on them is reported, not used.

Run: python3 -I tests/dt16/gen_corpus.py --script <dt19_vectors.py>
         --descriptor <json-editor fixture json.metamodel.json> --out tests/dt16/corpus
Writes <out>/cases/<id>/{export.json,payload.json,descriptor.json,...},
<out>/trust/*.json, <out>/cases.json and <out>/SHA256SUMS; exits 1 on any
self-check failure, writing nothing.
"""
import hashlib, importlib.util, json, os, shutil, sys

SCRIPT_SHA256 = "327344f138efe6249514c7fc48bec67cd9a710ce1769b7d7e09e35d1bf1be037"
DESCRIPTOR_SHA256 = "ac851b09126589cb5758722c8c878f49e5a7322d5c7ec31b61fa20c51124e44e"

# ---------------------------------------------------------------------------
# Ed25519 by hand (RFC 8032 section 6), for E1 and E2 only.
# ---------------------------------------------------------------------------
P = 2**255 - 19
L = 2**252 + 27742317777372353535851937790883648493
D = -121665 * pow(121666, P - 2, P) % P
SQRT_M1 = pow(2, (P - 1) // 4, P)


def _inv(x):
    return pow(x, P - 2, P)


def _add(a, b):
    A = (a[1] - a[0]) * (b[1] - b[0]) % P
    B = (a[1] + a[0]) * (b[1] + b[0]) % P
    C = 2 * a[3] * b[3] * D % P
    Dd = 2 * a[2] * b[2] % P
    E, F, G, H = B - A, Dd - C, Dd + C, B + A
    return (E * F % P, G * H % P, F * G % P, E * H % P)


def _mul(s, pt):
    q = (0, 1, 1, 0)
    while s > 0:
        if s & 1:
            q = _add(q, pt)
        pt = _add(pt, pt)
        s >>= 1
    return q


def _eq(a, b):
    return (a[0] * b[2] - b[0] * a[2]) % P == 0 and (a[1] * b[2] - b[1] * a[2]) % P == 0


def _recover_x(y, sign):
    if y >= P:
        return None
    x2 = (y * y - 1) * _inv(D * y * y + 1)
    if x2 == 0:
        return None if sign else 0
    x = pow(x2, (P + 3) // 8, P)
    if (x * x - x2) % P != 0:
        x = x * SQRT_M1 % P
    if (x * x - x2) % P != 0:
        return None
    if (x & 1) != sign:
        x = P - x
    return x


GY = 4 * _inv(5) % P
GX = _recover_x(GY, 0)
G = (GX, GY, 1, GX * GY % P)
IDENTITY = (0, 1, 1, 0)


def _compress(pt):
    zinv = _inv(pt[2])
    x, y = pt[0] * zinv % P, pt[1] * zinv % P
    return int.to_bytes(y | ((x & 1) << 255), 32, "little")


def _decompress(b):
    y = int.from_bytes(b, "little")
    sign = y >> 255
    y &= (1 << 255) - 1
    x = _recover_x(y, sign)
    return None if x is None else (x, y, 1, x * y % P)


def _h(*parts):
    return int.from_bytes(hashlib.sha512(b"".join(parts)).digest(), "little")


def _expand(seed):
    h = hashlib.sha512(seed).digest()
    a = int.from_bytes(h[:32], "little")
    a &= (1 << 254) - 8
    a |= 1 << 254
    return a, h[32:]


def ed_public(seed):
    return _compress(_mul(_expand(seed)[0], G))


def ed_sign(seed, msg):
    a, prefix = _expand(seed)
    A = _compress(_mul(a, G))
    r = _h(prefix, msg) % L
    R = _compress(_mul(r, G))
    s = (r + _h(R, A, msg) * a) % L
    return R + int.to_bytes(s, 32, "little")


def cofactorless_ok(public, msg, sig):
    """[S]B == R + [k]A, compared as encodings (what a verifier without the strict checks does)."""
    A = _decompress(public)
    if A is None or len(sig) != 64:
        return False
    s = int.from_bytes(sig[32:], "little")
    if s >= L:
        return False
    k = _h(sig[:32], public, msg) % L
    neg_a = ((-A[0]) % P, A[1], A[2], (-A[3]) % P)
    return _compress(_add(_mul(s, G), _mul(k, neg_a))) == sig[:32]


def small_order(enc):
    pt = _decompress(enc)
    return pt is not None and _eq(_mul(8, pt), IDENTITY)


# ---------------------------------------------------------------------------


def fail(why):
    print("GEN FAIL " + why)
    sys.exit(1)


def load_script(path):
    data = open(path, "rb").read()
    if hashlib.sha256(data).hexdigest() != SCRIPT_SHA256:
        fail("the vector script is not revision 2 (" + hashlib.sha256(data).hexdigest() + ")")
    spec = importlib.util.spec_from_file_location("dt19_vectors", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    args = sys.argv[1:]

    def arg(name):
        if name not in args:
            fail("missing " + name)
        return args[args.index(name) + 1]

    s = load_script(arg("--script"))
    descriptor = open(arg("--descriptor"), "rb").read()
    out = arg("--out")
    if hashlib.sha256(descriptor).hexdigest() != DESCRIPTOR_SHA256:
        fail("the descriptor is not json-editor's fixture at 657ed10")
    R = s.FIXTURE_RULES_DIGEST
    if s.rules_digest(descriptor) != R:
        fail("the fixture's rules digest is not " + R)
    variant = descriptor.replace(b'"wins": "enable"', b'"wins": "disable"', 1)
    if variant == descriptor or s.rules_digest(variant) == R:
        fail("the variant descriptor does not change the rules digest")

    # Self-check of the hand arithmetic: RFC 8032 section 7.1 TEST 1.
    t1 = bytes.fromhex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60")
    if ed_public(t1).hex() != "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a":
        fail("hand Ed25519: TEST 1 public key")
    if ed_sign(t1, b"").hex() != ("e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"):
        fail("hand Ed25519: TEST 1 signature")

    # Everything main() builds, built the same way.
    alice_key, alice = s.test_key(b"dt-alice")
    bob_key, bob = s.test_key(b"dt-bob")
    _, carol = s.test_key(b"dt-carol")
    alice_seed = hashlib.sha256(b"cea-crdt/detune-test-seed/dt-alice").digest()
    if ed_public(alice_seed).hex() != alice:
        fail("hand Ed25519: dt-alice's public key")
    session = s.sha(b"cea-crdt/detune-test-genesis")
    heads_a = [s.sha(b"cea-crdt/detune-test-head/1"), s.sha(b"cea-crdt/detune-test-head/2")]
    heads_b = [s.sha(b"cea-crdt/detune-test-head/1")]
    f1_initial = (b'{"records":{"q1":{"answer":"A replicated data type.","approved":false,"edits":0.0,'
                  b'"question":"What is a CRDT?","tags":["intro"]},"q2":{"answer":"To keep working while '
                  b'disconnected.","approved":true,"edits":0.0,"question":"Why merge offline edits?","tags":[]}}}')
    f1_phase1 = (b'{"records":{"q1":{"answer":"A replicated data type. Edited by bob.","approved":false,'
                 b'"edits":2.0,"question":"What is a CRDT? (rev A)","tags":["intro","offline"]},"q2":{"answer":'
                 b'"To keep working while disconnected.","approved":true,"edits":0.0,"question":"Why merge '
                 b'offline edits?","tags":["faq"]},"qa":{"question":"Added by alice"},"qb":{"question":'
                 b'"Added by bob"}}}')
    empty_doc = b"null"
    utf8_doc = '{"records":{"q1":{"answer":"Café, naïve, ✓"}}}'.encode("utf-8")
    vectors = {
        "V1": (f1_initial, s.payload("0f1e2d3c4b5a69788796a5b4c3d2e1f0_json", f1_initial)),
        "V2": (f1_phase1, s.payload("0f1e2d3c4b5a69788796a5b4c3d2e1f0_json", f1_phase1, {alice: 9, bob: 5}, session)),
        "V3": (empty_doc, s.payload("00112233445566778899aabbccddeeff_json", empty_doc, {}, session)),
        "V4": (utf8_doc, s.payload("ffeeddccbbaa99887766554433221100", utf8_doc,
                                   {carol: 3, bob: 1, alice: s.MAX_INT}, session)),
    }
    ex = {n: v[0] for n, v in vectors.items()}
    pb = {n: s.jcs(v[1]) for n, v in vectors.items()}
    dg = {n: s.version_digest(pb[n]) for n in vectors}
    note27 = {"V1": "976a6a76997dbb8d63167d61935e938e710a1cc631ad8b7aaba46de0f38c1ec5",
              "V2": "9d94d4a42ee36865d7cea332b478abadac888a5eeb4a74fcc11a409b807c6606",
              "V3": "4aeb37241f27d1ec689cd2c13f467f3fca3d3ac17b6277c5751e89c8a074f16c",
              "V4": "f4166ab20a19b0699a2fb96c15204af06ce504ad5f58e4967b8cc97ade91dee7"}
    if dg != note27:
        fail("the script's digests are not note 27's: " + repr(dg))
    att_a = s.attest(alice_key, alice, dg["V2"], session, heads_a)
    att_b = s.attest(bob_key, bob, dg["V2"], session, heads_b)
    if len(att_a) != 619 or len(att_b) != 552:
        fail("A1 or A2 is not note 27's length")
    st = json.loads(att_a)["statement"]
    if ed_sign(alice_seed, s.ATTEST_TAG + s.jcs(st)).hex() != json.loads(att_a)["signature"]:
        fail("hand Ed25519 does not reproduce A1's signature")

    def edited(name, **change):
        return s.jcs(dict(vectors[name][1], **change))

    v1 = pb["V1"]
    forged = s.jcs({"signature": bob_key.sign(s.ATTEST_TAG + s.jcs(st)).hex(), "statement": st})
    unsorted = dict(st, governance_heads=list(reversed(st["governance_heads"])))
    att_unsorted = s.jcs({"signature": alice_key.sign(s.ATTEST_TAG + s.jcs(unsorted)).hex(), "statement": unsorted})
    no_signer = {k: v for k, v in st.items() if k != "signer"}
    att_no_signer = s.jcs({"signature": alice_key.sign(s.ATTEST_TAG + s.jcs(no_signer)).hex(), "statement": no_signer})
    sig_a = json.loads(att_a)["signature"]
    raw = bytes.fromhex(sig_a)
    s_plus_l = (int.from_bytes(raw[32:], "little") + L).to_bytes(32, "little")
    att_big_s = s.jcs({"signature": (raw[:32] + s_plus_l).hex(), "statement": st})

    # E1: the signer is the identity point (order 1, a small-order key); R = [r]B and S = r satisfy
    # the cofactorless equation for every message, since [k]A is the identity whatever k is.
    ident = _compress(IDENTITY)
    st_e1 = dict(st, signer=ident.hex())
    msg_e1 = s.ATTEST_TAG + s.jcs(st_e1)
    r_e1 = _h(b"cea-crdt/dt16/E1") % L
    sig_e1 = _compress(_mul(r_e1, G)) + int.to_bytes(r_e1, 32, "little")
    att_e1 = s.jcs({"signature": sig_e1.hex(), "statement": st_e1})
    # E2: dt-alice's key, R the identity point (small order); S = k * a mod L.
    msg_e2 = s.ATTEST_TAG + s.jcs(st)
    a_alice = _expand(alice_seed)[0]
    k_e2 = _h(ident, bytes.fromhex(alice), msg_e2) % L
    sig_e2 = ident + int.to_bytes(k_e2 * a_alice % L, 32, "little")
    att_e2 = s.jcs({"signature": sig_e2.hex(), "statement": st})
    for label, pub, msg, sig, weak in (("E1", ident, msg_e1, sig_e1, ident), ("E2", bytes.fromhex(alice), msg_e2, sig_e2, sig_e2[:32])):
        if not cofactorless_ok(pub, msg, sig):
            fail(label + " does not satisfy the cofactorless equation")
        if not small_order(weak):
            fail(label + "'s key or R is not of small order")
    if small_order(bytes.fromhex(alice)) or small_order(raw[:32]):
        fail("dt-alice's key or A1's R is of small order")
    if not cofactorless_ok(bytes.fromhex(alice), msg_e2, raw):
        fail("hand verifier refuses A1")

    tr = {"alice": [alice], "bob": [bob], "alice-bob": [alice, bob], "carol": [carol]}
    att_name = {alice: "attestation-%s.json" % alice, bob: "attestation-%s.json" % bob}
    A_ = att_name[alice]

    # (id, what, export, payload, descriptor, attestations [(name, bytes)], expect_digest, trust,
    #  reference call (export, payload, retained rules, expected, attestations, trusted), note 27 code, extra files)
    cases = []

    def case(cid, what, export, payload, atts=(), expect=None, trust=None, desc=descriptor,
             retained=R, note=None, extra=()):
        cases.append(dict(id=cid, what=what, export=export, payload=payload, atts=list(atts), expect=expect,
                          trust=trust, desc=desc, retained=retained, note=note, extra=list(extra)))

    case("V1", "vector V1 (v0)", ex["V1"], pb["V1"], expect=dg["V1"], note="accept")
    case("V2", "vector V2 (v1), no attestation", ex["V2"], pb["V2"], expect=dg["V2"], note="accept")
    case("V2-A1A2", "V2 with A1 and A2, dt-alice and dt-bob pinned", ex["V2"], pb["V2"],
         [(A_, att_a), (att_name[bob], att_b)], dg["V2"], "alice-bob", note="accept")
    case("V2-A1", "V2 with A1, dt-alice pinned", ex["V2"], pb["V2"], [(A_, att_a)], dg["V2"], "alice", note="accept")
    case("V2-A2", "V2 with A2, dt-bob pinned", ex["V2"], pb["V2"], [(att_name[bob], att_b)], dg["V2"], "bob",
         note="accept")
    case("V3", "vector V3 (v1, empty document and frontier)", ex["V3"], pb["V3"], expect=dg["V3"], note="accept")
    case("V4", "vector V4 (v1, 2^53 - 1 and non-ASCII)", ex["V4"], pb["V4"], expect=dg["V4"], note="accept")
    case("N1", "V1 export with one byte changed", ex["V1"].replace(b"CRDT", b"CRDt"), pb["V1"], expect=dg["V1"],
         note="content-sha256-mismatch")
    case("N2", "V1 model_id changed, V1's digest expected", ex["V1"],
         edited("V1", model_id="0f1e2d3c4b5a69788796a5b4c3d2e1f1_json"), expect=dg["V1"], note="digest-mismatch")
    case("N3", "V1 content_length 261", ex["V1"], edited("V1", content_length=len(ex["V1"]) + 1), expect=dg["V1"],
         note="content-length-mismatch")
    wrong_rules = "c" + R[1:]
    case("N4", "V1 rules_digest c3ee...", ex["V1"], edited("V1", rules_digest=wrong_rules), expect=dg["V1"],
         note="rules-digest-mismatch")
    case("N5", "V1, retained descriptor of another rules digest", ex["V1"], pb["V1"], expect=dg["V1"],
         desc=variant, retained=wrong_rules, note="rules-digest-mismatch")
    evidence_n6 = json.dumps({"evidence_format": "cea-crdt/detune-evidence", "evidence_version": 1,
                              "version_digest": dg["V1"], "anchored": True,
                              "observations": [{"replica": "dt-bob", "etag": '"forged.1"'}]}).encode()
    case("N6", "V1 with evidence.json edited (anchored true, forged observation)", ex["V1"], pb["V1"],
         expect=dg["V1"], note="accept", extra=[("evidence.json", evidence_n6)])
    case("N7", "V1 payload pretty-printed", ex["V1"], json.dumps(vectors["V1"][1], indent=1).encode(),
         note="not-canonical")
    case("N8", "V1 with anchored inside the payload", ex["V1"], edited("V1", anchored=False), note="unknown-field")
    case("N9", "V1 selection /records/q1", ex["V1"], edited("V1", selection="/records/q1"),
         note="unsupported-selection")
    case("N10", "V4 with dt-alice's count 2^53", ex["V4"], pb["V4"].replace(b"9007199254740991", b"9007199254740992"),
         note="integer-out-of-range")
    case("N11", "V2 with dt-carol at count 0", ex["V2"], edited("V2", frontier={alice: 9, bob: 5, carol: 0}),
         note="frontier-zero-count")
    case("N12", "V2 with dt-alice's key replaced by the name dt-alice", ex["V2"],
         edited("V2", frontier={"dt-alice": 9, bob: 5}), note="bad-replica-id")
    case("N13", "V2 with dt-alice's count spelled 9.0", ex["V2"],
         pb["V2"].replace(('"%s":9' % alice).encode(), ('"%s":9.0' % alice).encode()), note="float-unsupported")
    case("N14", "A1's statement signed with dt-bob's key", ex["V2"], pb["V2"], [(A_, forged)], dg["V2"],
         "alice-bob", note="attestation-signature-invalid")
    decoy = json.dumps({"pinned_keys": [alice]}).encode()
    case("N15", "A1 under a trust configuration pinning only dt-carol (a trust.json pinning dt-alice sits in "
         "the bundle and must be ignored)", ex["V2"], pb["V2"], [(A_, att_a)], dg["V2"], "carol",
         note="signer-not-trusted", extra=[("trust.json", decoy)])
    case("N16", "A1 presented with V3", ex["V3"], pb["V3"], [(A_, att_a)], dg["V3"], "alice",
         note="attestation-digest-mismatch")
    case("N17", "A1's heads descending, re-signed by dt-alice", ex["V2"], pb["V2"], [(A_, att_unsorted)], dg["V2"],
         "alice", note="heads-not-canonical")
    case("N18", "V1 format_version false", ex["V1"], edited("V1", format_version=False),
         note="unsupported-format-version")
    case("N19", "V1 with selection written twice", ex["V1"],
         v1.replace(b'"selection":"whole-document"}', b'"selection":"whole-document","selection":"whole-document"}'),
         note="duplicate-key")
    case("N20", "V1 without content_length", ex["V1"],
         s.jcs({k: v for k, v in vectors["V1"][1].items() if k != "content_length"}), note="missing-field")
    case("N21", "V1 with an invalid UTF-8 byte", ex["V1"], v1.replace(b"whole-document", b"whole-docum\xffnt"),
         note="not-json")
    case("N22", "V1 followed by a line feed", ex["V1"], v1 + b"\n", note="not-canonical")
    case("N23", "V1 followed by {}", ex["V1"], v1 + b"{}", note="not-json")
    case("N24", "the payload null", ex["V1"], b"null", note="not-an-object")
    case("N25", "V1 with a 5000-digit content_length", ex["V1"],
         v1.replace(b'"content_length":260', b'"content_length":' + b"9" * 5000), note="integer-out-of-range")
    for suffix, junk in (("a", b"null"), ("b", b"7"), ("c", b"[]")):
        case("N26" + suffix, "V2 with A1 replaced by " + junk.decode(), ex["V2"], pb["V2"], [(A_, junk)], dg["V2"],
             "alice", note="bad-attestation")
    case("N27", "A1 with a second signature key", ex["V2"], pb["V2"],
         [(A_, att_a.replace(b'{"signature":', b'{"signature":"00","signature":', 1))], dg["V2"], "alice",
         note="bad-attestation")
    case("N28", "A1's statement without signer, signed by dt-alice", ex["V2"], pb["V2"], [(A_, att_no_signer)],
         dg["V2"], "alice", note="bad-attestation")
    case("N29", "A1 with one byte replaced by 0xFF", ex["V2"], pb["V2"],
         [(A_, att_a.replace(b"cea-crdt/detune-attestation", b"cea-crdt/detune-attestatio\xff"))], dg["V2"], "alice",
         note="bad-attestation")
    case("N30", "A1 followed by a line feed", ex["V2"], pb["V2"], [(A_, att_a + b"\n")], dg["V2"], "alice",
         note="bad-attestation")
    case("N31", "A1's signature in uppercase hex", ex["V2"], pb["V2"],
         [(A_, att_a.replace(sig_a.encode(), sig_a.upper().encode()))], dg["V2"], "alice", note="bad-attestation")
    case("N32", "A1's signature cut to 127 hex digits", ex["V2"], pb["V2"],
         [(A_, att_a.replace(sig_a.encode(), sig_a[:-1].encode()))], dg["V2"], "alice", note="bad-attestation")
    case("N33", "A1's signature with S + L", ex["V2"], pb["V2"], [(A_, att_big_s)], dg["V2"], "alice",
         note="attestation-signature-invalid")
    case("N34", "V1 (v0) presented with A1", ex["V1"], v1, [(A_, att_a)], dg["V1"], "alice",
         note="v0-attestation-unsupported")
    case("N35", "V1 with selection nested nine levels deep", ex["V1"],
         v1.replace(b'"selection":"whole-document"', b'"selection":' + b"[" * 8 + b"]" * 8), note="too-deep")
    case("E1", "A1's statement with the identity point (small order) as signer; R = [r]B, S = r",
         ex["V2"], pb["V2"], [("attestation-%s.json" % ident.hex(), att_e1)], dg["V2"], "alice-bob",
         note="attestation-signature-invalid")
    case("E2", "A1's statement by dt-alice with R the identity point (small order); S = k a mod L",
         ex["V2"], pb["V2"], [(A_, att_e2)], dg["V2"], "alice-bob", note="attestation-signature-invalid")
    corpus = [(b"", "the empty file"), (b"[", "["), (b"\xff", "a lone 0xFF byte"), (b"null", "null"),
              (b"[]", "[]"), (b"1", "1"), (b'"x"', '"x"'), (b"[" * 100000, "100000 opening brackets"),
              (b'{"a":1e400}', '{"a":1e400}'), (b'{"a":NaN}', '{"a":NaN}'),
              (b'{"\\ud800":1}', "a key holding a lone surrogate escape"),
              (b"\xef\xbb\xbf{}", "a byte order mark before {}"), (v1[:-1], "V1 without its last byte"),
              (b"[" * 500 + b"]" * 500, "500 nested empty arrays"),
              (b'{"a":' * 900 + b"1" + b"}" * 900, "900 nested objects around 1")]
    for i, (junk, what) in enumerate(corpus, 1):
        case("T%02dp" % i, "totality: %s as payload.json beside V1's export" % what, ex["V1"], junk)
    for i, (junk, what) in enumerate(corpus, 1):
        case("T%02da" % i, "totality: %s as an attestation beside V2" % what, ex["V2"], pb["V2"], [(A_, junk)],
             dg["V2"], "alice", note="bad-attestation")

    # Reference results, and the note 27 codes they must equal.
    listed = []
    for c in cases:
        ref = s.verify(c["export"], c["payload"], c["retained"], c["expect"], [b for _, b in c["atts"]],
                       tr[c["trust"]] if c["trust"] else ())
        if c["id"] in ("E1", "E2"):
            try:
                pub = s.Ed25519PublicKey.from_public_bytes(bytes.fromhex(json.loads(c["atts"][0][1])["statement"]["signer"]))
                pub.verify(bytes.fromhex(json.loads(c["atts"][0][1])["signature"]),
                           s.ATTEST_TAG + s.jcs(json.loads(c["atts"][0][1])["statement"]))
                openssl = "accepts the signature"
            except Exception as exc:  # reported, never used
                openssl = "refuses (%s)" % type(exc).__name__
            print("REPORT %s: the script's verify answers %s; cryptography (OpenSSL) %s; expected per note 27: %s"
                  % (c["id"], ref[0], openssl, c["note"]))
            result = (c["note"], None, False, [])
        else:
            result = ref
            if c["note"] is not None and ref[0] != c["note"]:
                fail("%s: the script answers %s, note 27 lists %s" % (c["id"], ref[0], c["note"]))
            if c["id"].startswith("T") and ref[0] == "accept":
                fail(c["id"] + " accepted by the script")
        listed.append(dict(id=c["id"], what=c["what"], dir="cases/" + c["id"],
                           expect_digest=c["expect"], trust=("trust/%s.json" % c["trust"]) if c["trust"] else None,
                           result=result[0], version_digest=result[1], authenticated=result[2],
                           signers=sorted(result[3])))

    # Write.
    if os.path.exists(out):
        shutil.rmtree(out)
    os.makedirs(os.path.join(out, "trust"))
    for name, keys in tr.items():
        with open(os.path.join(out, "trust", name + ".json"), "wb") as fh:
            fh.write(json.dumps({"pinned_keys": keys}).encode())
    for c in cases:
        d = os.path.join(out, "cases", c["id"])
        os.makedirs(d)
        files = [("export.json", c["export"]), ("payload.json", c["payload"]), ("descriptor.json", c["desc"])]
        files += c["atts"] + c["extra"]
        names = [n for n, _ in files]
        if len(names) != len(set(names)):
            fail(c["id"] + ": two files of one name")
        for name, data in files:
            with open(os.path.join(d, name), "wb") as fh:
                fh.write(data)
    with open(os.path.join(out, "cases.json"), "w") as fh:
        json.dump(listed, fh, indent=1, sort_keys=True)
        fh.write("\n")
    sums = []
    for root, _, names in os.walk(out):
        for name in names:
            path = os.path.join(root, name)
            rel = os.path.relpath(path, out)
            if rel != "SHA256SUMS":
                sums.append((rel, hashlib.sha256(open(path, "rb").read()).hexdigest()))
    with open(os.path.join(out, "SHA256SUMS"), "w") as fh:
        for rel, digest in sorted(sums):
            fh.write("%s  %s\n" % (digest, rel))
    manifest = hashlib.sha256(open(os.path.join(out, "SHA256SUMS"), "rb").read()).hexdigest()
    print("GEN OK %d cases, %d files, SHA256SUMS %s" % (len(cases), len(sums), manifest))
    return 0


if __name__ == "__main__":
    sys.exit(main())
