#!/usr/bin/env python3
"""GV.16 checks on model_node (vault spec/items/GV.16.md): GET /api/model/{id}/capture in signed mode gives one
signed v1 version of the model. DT.16's oracle (moirai-detune archive/detune-integration-d300ea1,
moirai-interp/tests/dt16_capture_l3.rs), re-pointed to the model store.

Every expected byte is built here: the payload from the export, M's id, the rules digest, the session (the hash
gov-mint printed) and a frontier counted from the schedule; the digest with its tag; the attestation from the
heads GET /api/governance names around the capture. The signature is checked with the cryptography package.

Cluster: signed, TCP. A key K, no replica's, founds the genesis and approves a, b and c; a has K as its admin key.
b dials a through GV.08's proxy. The cases build on each other:
  up        (instrument) a creates M, b joins, a writes 2 and b 1; frontier F = {a: n0 + 2, b: 1} at both
  envelope  at a and b: 200, JSON, exactly the six keys, strings, padded base64, model_id M, signer the node's id
  export    the state route's bytes before and after the capture
  payload   the nine fields' JCS bytes with F, and version_digest their tagged SHA-256
  attest    the attestation file byte for byte, its heads the node's, its signature by the node's own key (not K)
  equal     a and b: one payload, one digest, two attestations
  heads     b refuses e's admission (the proxy takes its signature off), so the heads differ: the same payload and
            digest as before at both, each attestation naming its own node's heads
  held      a writes 1 that b holds: b's payload keeps F, a's counts it
  released  the proxy passes everything again: one payload and digest, the same heads at both
  stream    b writes 150 while a captures: every capture's frontier counts exactly the writes in its export, at
            least 20 captures and 3 different counts
  offline   b is stopped, a writes 1, c (a member never started before) starts and joins: one payload and digest at a
            and c. (A stopped member that returns with no state is not served a transfer today, so b does not return.)
  unhosted  404 naming the id
  other_id  G's id and a malformed id answer as they do on /version, 404 and 400
  unbound   the default log, which has no rules digest: 409 naming rules digest
Alone:
  lite      a hosted model: 501 naming signed; an unhosted id: 404 naming it
  off       governance unset and off: capture answers as an unknown leaf of that model does, 404
  bundles   (after the cluster) writes the version directories of the captures, some with one byte changed, and
            their expected verdicts to OUT/live, which gv16_live judges
Prints "GV16 capture <case> PASS" or "... FAIL: <why>", then "GV16 CAPTURE OK|FAIL"; exit 0 when all pass, 1 when one
fails, 2 on a set-up error. Run it in a network namespace with only loopback.
"""
import argparse, base64, hashlib, http.client as hc, json, os, subprocess, sys, threading, time
from pathlib import Path

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

sys.dont_write_bytecode = True  # the earlier items' folders must gain no file
HERE = Path(__file__).resolve().parent
for d in ("gv00", "gv02", "gv04", "gv08", "gv13", "gv14", "gv15"):
    sys.path.insert(0, str(HERE.parent / d))
import admin as A  # noqa: E402 (GV.15's up, need, view, members)
import door as D  # noqa: E402
import mint as M  # noqa: E402
import version as V  # noqa: E402
from fail_closed import Proxy  # noqa: E402
from fixture import ID  # noqa: E402
from http_diff import Fail, SetUp, http, until  # noqa: E402

need = A.need
KEYS = {"export", "payload", "attestation", "version_digest", "signer", "model_id"}
STREAM, MIN_CAPTURES, MIN_COUNTS = 150, 20, 3


def jcs(v):
    """RFC 8785 for this format: ASCII member names, integers, no floats."""
    return json.dumps(v, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def sha(b):
    return hashlib.sha256(b).hexdigest()


def digest_of(payload):
    return sha(b"cea-crdt/detune-version\n" + payload)


def get(n, path):
    return D.raw(n.port, "GET", path)


class Cap:
    def __init__(self, n, model):
        st, kind, body = get(n, f"/api/model/{model}/capture")
        need(st == 200, f"{n.nid}'s capture answered {st} {body[:200]!r}")
        v = json.loads(body)
        need(kind.startswith("application/json") and set(v) == KEYS and all(isinstance(x, str) for x in v.values()),
             f"{n.nid}'s capture is {kind} with members {sorted(v)}")
        self.export, self.payload, self.attestation = (base64.b64decode(v[k], validate=True) for k in ("export", "payload", "attestation"))
        self.digest, self.signer, self.model = v["version_digest"], v["signer"], v["model_id"]


class Cluster:
    def __init__(self, a):
        self.a, self.f = a, a.out / "cluster"
        A.keygen(a, self.f, "K")
        M.seeds(a, self.f, "abc")
        self.doc = A.founded(a, self.f, "K", [(w, "member") for w in "abc"])
        self.session = M.ok_mint(a, "genesis", "--founder", "K.seed", "--label", "gv15", "--out", "again.json", cwd=self.f)
        need((self.f / "again.json").read_bytes() == (self.f / "genesis.json").read_bytes(), "gov-mint minted two geneses")
        self.na = A.up(a, self.f, "a", self.doc, "a", (A.ADMIN, str(self.f / "K.seed")))
        port = int(json.loads(self.na.ports.read_text())["listen_port"])
        (self.f / "proxy").mkdir(exist_ok=True)
        self.proxy = Proxy(port, self.f / "proxy")
        self.nb = self.dialing("b")
        self.run = V.Run(a, self.f, "signed", None, ID, json.loads(a.ops.read_text()))
        self.descriptor = (a.mm / "json.json").read_bytes()
        rules = sha(jcs(json.loads(self.descriptor)))
        if rules != self.run.digest:
            raise SetUp(f"the rules digest of json.json is {rules}, the op script's {self.run.digest}")
        self.kept = {}

    def dialing(self, who):
        return A.up(self.a, self.f, who, self.doc, who, ("PEERS", f"{ID['a']}:127.0.0.1:{self.proxy.listen}"))

    def both(self):
        return (self.na, self.nb)

    def settled(self, want, keys):
        """Both serve keys and, on GV.13's route, the frontier want."""
        self.run.converge(self.both(), keys)
        body = jcs(want)
        for n in self.both():
            until(lambda: get(n, f"/api/model/{self.run.model}/version")[2] == body or None, f"{n.nid}'s frontier is not {body!r}")

    def payload(self, export, frontier):
        return jcs({"content_length": len(export), "content_sha256": sha(export), "format": "cea-crdt/detune-version",
                    "format_version": 1, "frontier": frontier, "governance_session": self.session, "model_id": self.run.model,
                    "rules_digest": self.run.digest, "selection": "whole-document"})

    def attested(self, n, cap, heads):
        st = {"format": "cea-crdt/detune-attestation", "format_version": 1, "governance_heads": sorted(heads),
              "governance_session": self.session, "signer": ID[n.nid], "version_digest": cap.digest}
        try:
            sig = json.loads(cap.attestation)["signature"]
            need(isinstance(sig, str) and len(sig) == 128 and sig == bytes.fromhex(sig).hex(), f"the signature is {sig!r}")
        except (ValueError, KeyError, TypeError) as e:
            raise Fail(f"{n.nid}'s attestation {cap.attestation[:200]!r}: {e}")
        want = jcs({"signature": sig, "statement": st})
        need(cap.attestation == want, f"{n.nid}'s attestation is {cap.attestation!r}, not {want!r}")
        try:
            Ed25519PublicKey.from_public_bytes(bytes.fromhex(ID[n.nid])).verify(
                bytes.fromhex(sig), b"cea-crdt/detune-attestation\n" + jcs(st))
        except InvalidSignature:
            raise Fail(f"{n.nid}'s attestation is not signed by its own key")

    def capture(self, n, frontier):
        """One capture of n at rest, judged whole."""
        heads, state = A.view(n)["heads"], get(n, f"/api/model/{self.run.model}/state")[2]
        cap = Cap(n, self.run.model)
        need((A.view(n)["heads"], get(n, f"/api/model/{self.run.model}/state")[2]) == (heads, state), f"{n.nid} was not at rest")
        need(cap.export == state, f"{n.nid}'s export is not the state served")
        want = self.payload(state, frontier)
        need(cap.payload == want, f"{n.nid}'s payload is {cap.payload!r}, not {want!r}")
        need(cap.digest == digest_of(want), f"{n.nid}'s digest is {cap.digest}")
        self.attested(n, cap, heads)
        cap.heads = heads
        return cap

    def pair(self, frontier, name):
        a, b = (self.capture(n, frontier) for n in self.both())
        need(a.payload == b.payload and a.digest == b.digest and a.attestation != b.attestation, "a and b differ in payload or digest")
        self.kept[name] = (a, b)
        return a, b

    def relink(self):
        self.run.link(self.nb, f"/api/pause/{ID['a']}")
        time.sleep(0.5)
        self.run.link(self.nb, f"/api/resume/{ID['a']}")


def up(a, c):
    for n in c.both():
        until(lambda: c.run.host(n) or True, f"{n.nid} could not host M")
        if n is c.na:
            m = until(lambda: (lambda v: v if v.get("pending_ops") == 0 and isinstance(v.get("delivered_ops"), int) else None)(c.run.metrics(n)), "a's metrics")
            c.n0 = m["delivered_ops"]
    for n, k in ((c.na, "a1"), (c.na, "a2"), (c.nb, "b1")):
        c.run.write(n, k, wait=True)
    c.keys, c.front = ["a1", "a2", "b1"], {ID["a"]: c.n0 + 2, ID["b"]: 1}
    c.settled(c.front, c.keys)


def envelope(a, c):
    for n in c.both():
        cap = Cap(n, c.run.model)
        need(cap.model == c.run.model and cap.signer == ID[n.nid], f"{n.nid}: model_id {cap.model}, signer {cap.signer}")


def export(a, c):
    for n in c.both():
        before = get(n, f"/api/model/{c.run.model}/state")[2]
        need(Cap(n, c.run.model).export == before == get(n, f"/api/model/{c.run.model}/state")[2], f"{n.nid}'s export is not the state served")


def payload(a, c):
    for n in c.both():
        cap, want = Cap(n, c.run.model), c.payload(get(n, f"/api/model/{c.run.model}/state")[2], c.front)
        need(cap.payload == want, f"{n.nid}'s payload is {cap.payload!r}, not {want!r}")
        need(cap.digest == digest_of(want), f"{n.nid}'s digest is {cap.digest}, not {digest_of(want)}")


def attest(a, c):
    for n in c.both():
        c.attested(n, Cap(n, c.run.model), A.view(n)["heads"])


def equal(a, c):
    c.pair(c.front, "equal")


def heads(a, c):
    c.proxy.rule = lambda d, kind, v: d == "a2b" and kind == "g" and v.pop("signature", None) is not None
    c.run.gov_op(c.na, "admit", {"principal": ID["e"], "role": "member"})
    need(A.view(c.na)["heads"] != A.view(c.nb)["heads"], "b took e's admission")
    was = c.kept.get("equal")
    x, y = c.pair(c.front, "heads")
    need(x.heads != y.heads, "the heads do not differ")
    need(was and x.payload == was[0].payload and x.attestation != was[0].attestation, "the payload moved with the governance heads")


def held(a, c):
    c.run.write(c.na, "a3")
    mine = lambda: (A.view(c.nb).get("admission") or {}).get(c.run.model) or {}  # noqa: E731
    until(lambda: mine().get("held") == 1 or None, "b does not hold a3")
    c.after = {**c.front, ID["a"]: c.n0 + 3}
    c.kept["held"] = (c.capture(c.na, c.after), c.capture(c.nb, c.front))
    need(mine().get("held") == 1, "b did not keep holding")


def released(a, c):
    c.proxy.rule = None
    c.relink()
    c.keys.append("a3")
    c.settled(c.after, c.keys)
    x, y = c.pair(c.after, "released")
    need(x.heads == y.heads, "the heads did not meet again")


def stream(a, c):
    names, done = [f"s{i:03}" for i in range(STREAM)], threading.Event()
    template = json.dumps(c.run.ops["a1"])
    for k in names:
        c.run.ops[k] = json.loads(template.replace('"a1"', f'"{k}"'))
    wrote = []

    def writer():
        try:
            for k in names:
                c.run.write(c.nb, k)
                wrote.append(k)
        except (OSError, hc.HTTPException, Fail) as e:
            wrote.append(e)
        finally:
            done.set()
    threading.Thread(target=writer, daemon=True).start()
    good, why = [], None
    while not done.is_set():
        try:
            cap = Cap(c.na, c.run.model)
            n = sum(k.startswith("s") for k in json.loads(cap.export))
            want = c.payload(cap.export, {ID["a"]: c.n0 + 3, ID["b"]: 1 + n})
            need(cap.payload == want, f"with {n} writes in the export the payload is {cap.payload!r}")
            good.append(n)
        except (Fail, ValueError) as e:
            why = why or str(e)
    need(wrote == names, f"b's writes ended at {wrote[-1:]}")
    c.keys += names
    c.after = {ID["a"]: c.n0 + 3, ID["b"]: 1 + STREAM}
    c.settled(c.after, c.keys)
    need(why is None, why)
    if len(good) < MIN_CAPTURES or len(set(good)) < MIN_COUNTS:
        raise SetUp(f"only {len(good)} captures of {len(set(good))} different states during the writes")


def offline(a, c):
    c.nb.stop()
    c.run.write(c.na, more(c, "a4"))
    c.keys.append("a4")
    c.after = {**c.after, ID["a"]: c.n0 + 4}
    c.nb = c.dialing("c")
    until(lambda: c.run.host(c.nb) or True, "c could not join M")
    c.settled(c.after, c.keys)
    until(lambda: A.view(c.na)["heads"] == A.view(c.nb)["heads"] or None, "c's heads are not a's")
    c.pair(c.after, "offline")


def more(c, key):
    c.run.ops[key] = json.loads(json.dumps(c.run.ops["a1"]).replace('"a1"', f'"{key}"'))
    return key


def named(n, model):
    st, _, body = get(n, f"/api/model/{model}/capture")
    need(st == 404 and model.encode() in body, f"an unhosted id answered {st} {body[:200]!r}, not 404 naming it")


def unhosted(a, c):
    named(c.na, V.UNHOSTED)


def other_id(a, c):
    gov = c.session[:32] + "_governance"
    for model, status in ((gov, 404), ("not-an-id", 400)):
        got, other = (get(c.na, f"/api/model/{model}/{leaf}") for leaf in ("capture", "version"))
        need(got == other and got[0] == status, f"{model}: capture answered {got}, version {other}")


def unbound(a, c):
    need(get(c.na, f"/api/model/{V.LOG_ID}/state")[0] == 200, "the default log is not hosted")
    st, _, body = get(c.na, f"/api/model/{V.LOG_ID}/capture")
    need(st == 409 and b"rules digest" in body, f"the default log answered {st} {body[:200]!r}, not 409 naming rules digest")


def alone(a, name, mode, doc):
    f = a.out / name
    n = D.lone(a, f, "a", mode, "a", doc)
    run = V.Run(a, f, mode or "off", None, {"a": "a"}, json.loads(a.ops.read_text()))
    until(lambda: run.host(n) or True, "a could not host M")
    return n, run.model


def lite(a, c):
    n, model = alone(a, "lite", "lite", A.lite_doc(a))
    st, _, body = get(n, f"/api/model/{model}/capture")
    need(st == 501 and b"signed" in body, f"lite answered {st} {body[:200]!r}, not 501 naming signed")
    named(n, V.UNHOSTED)


def off(a, c):
    for mode in (None, "off"):
        n, model = alone(a, f"off-{mode}", mode, None)
        for m in (model, V.UNHOSTED):
            got, other = (get(n, f"/api/model/{m}/{leaf}") for leaf in ("capture", "no-such-leaf"))
            need(got == other and got[0] == 404, f"{mode}: capture answered {got}, an unknown leaf {other}")


def flip(data, at):
    """data with its one hex digit at `at` changed."""
    return data[:at] + (b"1" if data[at:at + 1] != b"1" else b"2") + data[at + 1:]


def bundles(a, c):
    need(all(k in c.kept for k in ("equal", "heads", "held")), f"captures kept: {sorted(c.kept)}")
    live, cases = a.out / "live", []
    live.mkdir()
    ops = json.loads(get(c.na, D.EXPORT)[2])["ops"]
    genesis = c.doc["genesis"]
    for name, trust in (("ab", {"pinned_keys": [ID["a"], ID["b"]]}), ("b", {"pinned_keys": [ID["b"]]}),
                        ("gov", {"genesis": genesis, "operations": [o for o in ops if o != genesis]})):
        (live / f"trust-{name}.json").write_text(json.dumps(trust))

    def case(cid, caps, trust, result="accept", expect=True, **changed):
        (live / cid).mkdir()
        cap = caps[0]
        files = {"export.json": cap.export, "payload.json": cap.payload, "descriptor.json": c.descriptor,
                 **({f"attestation-{x.signer}.json": x.attestation for x in caps} if trust else {}), **changed.get("files", {})}
        for n, data in files.items():
            (live / cid / n).write_bytes(data)
        ok = result == "accept"
        cases.append({"id": cid, "dir": cid, "expect_digest": cap.digest if expect else None, "trust": trust and f"trust-{trust}.json",
                      "result": result, "version_digest": cap.digest if ok else None, "signers": [x.signer for x in caps] if ok and trust else []})
    pair = c.kept["equal"]
    cap, att = pair[0], f"attestation-{pair[0].signer}.json"
    case("both", pair, "ab")
    case("unattested", pair, None)
    case("heads", c.kept["heads"], "gov")
    case("held-b", c.kept["held"][1:], "b")
    if "offline" in c.kept:
        case("offline", c.kept["offline"], "gov")
    case("export-byte", pair, "ab", "content-sha256-mismatch", files={"export.json": cap.export.replace(b"x", b"y", 1)})
    model = flip(cap.payload, cap.payload.index(b'"model_id":"') + 12)
    case("payload-byte", pair, "ab", "digest-mismatch", files={"payload.json": model})
    case("payload-byte-any-digest", pair, "ab", "attestation-digest-mismatch", expect=False, files={"payload.json": model})
    case("signature-byte", pair, "ab", "attestation-signature-invalid", files={att: flip(cap.attestation, 14)})
    case("head-byte", pair, "ab", "attestation-signature-invalid",
         files={att: flip(cap.attestation, cap.attestation.index(b'"governance_heads":["') + 21)})
    case("untrusted", pair, "b", "signer-not-trusted")
    (live / "cases.json").write_text(json.dumps(cases))


CLUSTER = {f.__name__: f for f in (up, envelope, export, payload, attest, equal, heads, held, released, stream, offline,
                                   unhosted, other_id, unbound, bundles)}
LONE = {f.__name__: f for f in (lite, off)}


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--boot", "--bootstrap", "--mint", "--mm", "--ops"):
        ap.add_argument(flag, type=lambda p: Path(p).resolve(), required=True)
    a = ap.parse_args()
    os.umask(0o077)
    a.out.mkdir(parents=True, exist_ok=True)
    a.procs = []
    failed, cluster = False, None
    try:
        for name, case in {**CLUSTER, **LONE}.items():
            why = None
            try:
                if name in CLUSTER and cluster is None:
                    cluster = Cluster(a)
                case(a, cluster)
            except SetUp as e:
                print(f"GV16 capture {name} SETUP: {e}")
                sys.exit(2)
            except Fail as e:
                why = str(e)
            except (OSError, hc.HTTPException, KeyError, AttributeError, ValueError, TypeError, IndexError, subprocess.SubprocessError) as e:
                why = f"{type(e).__name__}: {e}"
            if name == "up" and why:
                print(f"GV16 capture up SETUP: {why}")
                sys.exit(2)
            print(f"GV16 capture {name} {'PASS' if why is None else 'FAIL: ' + why[:900]}", flush=True)
            failed |= why is not None
    finally:
        for p in a.procs:
            p.stop()
        if cluster:
            cluster.proxy.close()
    print("GV16 CAPTURE " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
