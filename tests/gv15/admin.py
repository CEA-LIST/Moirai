#!/usr/bin/env python3
"""GV.15 checks on model_node (vault spec/items/GV.15.md): the invite route, the separate admin key and the
additions to GET /api/governance. DT.26a's and DT.57's oracles (moirai-detune archive/detune-integration-d300ea1,
moirai-network/tests/dt26a_admin.rs and moirai-interp/tests/dt57_admin_seed_start_l2.rs), re-pointed to the model
store under plain names, with admit for approve. ADMIN is MOIRAI_GOV_ADMIN_SEED_FILE.

Twin: before each decision the script reads the node's heads and has gov-mint (GV.14's, checked there against the
Detune line's) sign the same decision at those heads with the expected key. The node must then have that hash as
its only head, return that operation from ops/{hash}, and hold its exact bytes in its export. A wrong signer,
role, principal or predecessor changes the hash.

Cluster: signed, TCP, one bootnode. A fresh key K, no replica's, founds the genesis and approves a and b
(members) and d (observer). a has ADMIN = K's file; b and d have no admin key. The cases build on each other:
  keys     a's GET /api/governance has today's ten keys plus invited and held, no other; each members row is
           {id, role}; invited is []; held names nobody
  body     POST invite at a: text that is not JSON, a base64 principal (naming 64-character and hex), an unknown
           role, no role: 400 each, heads unchanged
  invite   two concurrent invitations (f member by a, g observer by b) go in through the door; then POST
           invite {e, member} at a: 200 success true, K's twin (two predecessors), stored at b within LIMIT;
           a and b list invited e, f, g with their roles; e is no member
  admit    POST admit {e, member} at a: K's twin, stored at b; e is a member and no longer invited at both
  revoke   POST revoke {e} at a: K's twin, stored at b; e is neither at both
  offline  b is stopped; POST invite {h, member} at a: K's twin; b starts again and d starts for the first
           time, both from the genesis file: each stores that operation and lists a's invited
  roles    b (member): admit and revoke refused, invite {i, observer} is b's own twin; d (observer): invite,
           admit and revoke refused. Refused: 200 or 403, not success, text naming authority, export unchanged
  alias    POST /api/governance/approve at a answers what an unknown path answers (404)
  secret   no 16-character quarter of K's seed in any response read or in any node's log
Alone:
  wrong_key  a (founder, admin) with ADMIN = an unadmitted key: invite, admit and revoke refused as above
  own_key    a (founder, admin) without ADMIN: invite, admit and revoke are a's own twins
  held       a (founder), b and c members, model M on all; b reaches a and c through proxies (GV.08's) that take
             the signature off each governance operation sent to b, so b refuses it. a admits e, a writes 2 and c
             writes 1: b's held is {M: a 2, c 1}, rows {id, count}, and admission[M] keeps today's keys with
             held 3; a's and c's held name nobody. Once the proxies pass everything, b delivers all three and
             its held names nobody
  lite       a lite node's GET /api/governance has the same keys, invited [], held nobody
  off        governance unset and off: POST invite answers what an unknown path answers, 404
Starts. A refused start exits non-zero within END seconds before writing PORTS_FILE, with one output line holding
every listed word, no panic, and no quarter of the seed:
  start_mode  ADMIN set and: signed without a genesis (also MOIRAI_GOVERNANCE_GENESIS); governance unset, empty,
              off (also MOIRAI_GOVERNANCE and signed); lite (also MOIRAI_GOVERNANCE and lite)
  start_file  a missing file, a folder, a phrase, 63 characters, upper case, two newlines, text not UTF-8: naming
              ADMIN and the path
  start_perm  a good seed at mode 0640, 0604 and 0620: naming ADMIN, the path and 0600
  start_bind  HTTP_BIND_ADDR 0.0.0.0, unset, empty, ::, 192.0.2.1: naming ADMIN and HTTP_BIND_ADDR
  start_ok    starts: mode 0600, mode 0400, no newline; bound to 127.0.0.2; ADMIN unset or empty with
              HTTP_BIND_ADDR 0.0.0.0 (no seed in the output). ::1 is not cased: this host's namespace has no IPv6
  wipe        under GV.12's probe (LD_PRELOAD): a good file starts, one with two newlines is refused naming ADMIN;
              no heap block given back holds a quarter of the text or of its 32 bytes
Prints "GV15 admin <case> PASS" or "... FAIL: <why>", then "GV15 ADMIN OK|FAIL"; exit 0 when all pass, 1 when one
fails, 2 on a set-up error. --cases runs a comma list only and never exits 0 (arms; name keys to secret together).
Run it in a network namespace with only loopback.
"""
import argparse, base64, http.client as hc, json, os, subprocess, sys, time
from pathlib import Path

sys.dont_write_bytecode = True  # the earlier items' folders must gain no file
HERE = Path(__file__).resolve().parent
for d in ("gv00", "gv02", "gv04", "gv08", "gv13", "gv14"):
    sys.path.insert(0, str(HERE.parent / d))
import door as D  # noqa: E402 (GV.14's node starter and HTTP helpers)
import mint as M  # noqa: E402 (GV.14's gov-mint helpers)
import version as V  # noqa: E402 (GV.13's Run)
from fail_closed import Proxy  # noqa: E402 (GV.08's)
from fixture import ID, seed_hex  # noqa: E402
from http_diff import Fail, Proc, SetUp, http, until  # noqa: E402 (GV.00's helpers)

ADMIN, GENESIS, BIND = "MOIRAI_GOV_ADMIN_SEED_FILE", "MOIRAI_GOVERNANCE_GENESIS", "HTTP_BIND_ADDR"
TODAY = {"session", "heads", "members", "parked", "gov_refused", "equivocators", "admission", "decisions", "mode", "pinning"}
ADMISSION = {"held", "fenced", "refused", "dropped", "last_drop", "transfers"}
MINT = {"invite": "invite", "admit": "approve", "revoke": "revoke"}
END, MIN_FREES = 20, 32
SEEN = []  # every response body the cluster's cases read


def need(ok, why):
    if not ok:
        raise Fail(why)


def raw(n, method, path, body=b""):
    got = D.raw(n.port, method, path, body)
    SEEN.append(got[2].decode(errors="replace"))
    return got


def view(n):
    st, _, body = raw(n, "GET", "/api/governance")
    need(st == 200, f"GET /api/governance answered {st}")
    return json.loads(body)


def rows(listed, *fields):
    need(isinstance(listed, list) and all(isinstance(r, dict) and set(r) == set(fields) for r in listed),
         f"not a list of rows {fields}: {str(listed)[:300]}")
    return {r["id"]: r[fields[1]] if isinstance(r[fields[1]], int) else str(r[fields[1]]).lower() for r in listed}


def members(n):
    return rows(view(n)["members"], "id", "role")


def invited(n):
    v = view(n)
    need("invited" in v, "GET /api/governance has no invited")
    got = rows(v["invited"], "id", "role")
    need(len(got) == len(v["invited"]), f"invited lists a principal twice: {v['invited']}")
    return got


def held(v):
    """held without the logs that hold nothing, which may be listed empty or left out."""
    need(isinstance(v.get("held"), dict), f"GET /api/governance's held is {v.get('held')!r}, not one entry per log")
    out = {log: rows(listed, "id", "count") for log, listed in v["held"].items()}
    return {log: r for log, r in out.items() if r}


def keys(n):
    v = view(n)
    need(set(v) == TODAY | {"invited", "held"}, f"keys added {sorted(set(v) - TODAY)}, gone {sorted(TODAY - set(v))}")
    rows(v["members"], "id", "role")
    need(v["invited"] == [] and held(v) == {}, f"invited {v['invited']}, held {v['held']} with nothing invited or held")


def post(n, verb, body):
    return raw(n, "POST", f"/api/governance/{verb}", body if isinstance(body, bytes) else json.dumps(body).encode())


def ask(n, verb, who, role):
    st, _, body = post(n, verb, {"principal": ID[who], **({"role": role} if role else {})})
    try:
        return st, json.loads(body)
    except ValueError:
        return st, body[:200].decode(errors="replace")


def decided(a, n, folder, verb, by, who, role=None):
    """A decision the node must take as by's twin; its hash."""
    before = view(n)["heads"]
    h, text = M.decide(a, folder, f"{verb}-{who}-{by}", MINT[verb], by, ID[who], role, before)
    st, v = ask(n, verb, who, role)
    need(st == 200 and isinstance(v, dict) and v.get("success") is True, f"{verb} {who} at {n.nid} answered {st} {str(v)[:300]}, not success")
    need(view(n)["heads"] == [h], f"{verb} {who} at {n.nid}: heads {view(n)['heads']}, gov-mint's twin by {by} is {h}")
    need(has(n, h, text), f"{verb} {who}: ops/{h[:12]} at {n.nid} is not gov-mint's operation")
    need(text.strip().encode() in raw(n, "GET", D.EXPORT)[2], f"{verb} {who}: {n.nid}'s export does not hold gov-mint's bytes")
    return h, text


def has(n, h, text):
    st, _, body = raw(n, "GET", f"/api/governance/ops/{h}")
    return st == 200 and json.loads(body).get("op") == json.loads(text)


def reaches(n, op):
    until(lambda: has(n, *op) or None, f"{n.nid} never stored {op[0][:12]}: not broadcast?")


def refused(n, verb, who, role):
    before = raw(n, "GET", D.EXPORT)
    st, v = ask(n, verb, who, role)
    said = v if isinstance(v, str) else json.dumps(v)
    need(st in (200, 403) and not (isinstance(v, dict) and v.get("success") is True) and "authority" in said,
         f"{verb} {who} at {n.nid} answered {st} {said[:300]}, not refused naming authority")
    need(before[0] == 200 and raw(n, "GET", D.EXPORT) == before, f"{verb} {who} at {n.nid} was refused and stored")


def founded(a, folder, founder, approved):
    """A genesis by founder's seed file and its approvals, as the document a node loads."""
    h = M.ok_mint(a, "genesis", "--founder", f"{founder}.seed", "--label", "gv15", "--out", "genesis.json", cwd=folder)
    ops = []
    for who, role in approved:
        h, text = M.decide(a, folder, f"found-{who}", "approve", founder, ID[who], role, [h])
        ops.append(json.loads(text))
    return {"genesis": json.loads((folder / "genesis.json").read_text()), "ops": ops}


def up(a, folder, name, doc, word, *extra, mode="signed"):
    try:
        n = D.lone(a, folder, name, mode, ID[word] if mode == "signed" else word, doc, word, extra)
    except SetUp as e:
        raise Fail(f"{name} did not start: {str(e)[-500:]}")
    n.wire = ID[word]
    return n


def keygen(a, folder, name):
    folder.mkdir(parents=True, exist_ok=True)
    rid = M.ok_mint(a, "keygen", "--out", f"{name}.seed", cwd=folder)
    return rid, (folder / f"{name}.seed").read_text().strip()


def clean(text, seed):
    return not any(q in text.lower() for q in M.quarters(seed))


# ---- the cluster
class Cluster:
    def __init__(self, a):
        self.f = a.out / "cluster"
        _, self.seed = keygen(a, self.f, "K")
        M.seeds(a, self.f, "abd")
        self.doc = founded(a, self.f, "K", [("a", "member"), ("b", "member"), ("d", "observer")])
        self.run = V.Run(a, self.f, "signed", None, ID, json.loads(a.ops.read_text()))
        self.run.bootnode()
        self.a = self.node(a, "a", (ADMIN, str(self.f / "K.seed")))
        self.b = self.node(a, "b")
        self.run.mesh([self.a, self.b])

    def node(self, a, word, *extra, name=None):
        return up(a, self.f, name or word, self.doc, word, ("BOOTNODE_URL", f"http://127.0.0.1:{self.run.boot_port}"), *extra)

    def both(self, why, want):
        for n in (self.a, self.b):
            until(lambda: want(n) or None, f"{n.nid}: {why}; invited {view(n).get('invited')}, members {members(n)}")


def c_keys(a, c):
    keys(c.a)


def c_body(a, c):
    before = view(c.a)["heads"]
    b64 = base64.b64encode(bytes.fromhex(ID["e"])).decode()
    for body, words in ((b"not json", ()), ({"principal": b64, "role": "member"}, (b"64-character", b"hex")),
                        ({"principal": ID["e"], "role": "owner"}, ()), ({"principal": ID["e"]}, ())):
        st, _, got = post(c.a, "invite", body)
        need(st == 400 and all(w in got for w in words), f"invite {str(body)[:60]} answered {st} {got[:200]!r}, not 400 {words}")
    need(view(c.a)["heads"] == before, "a refused body moved the heads")


def c_invite(a, c):
    at, pair = view(c.a)["heads"], []
    for by, who, role in (("a", "f", "member"), ("b", "g", "observer")):
        pair.append(json.loads(M.decide(a, c.f, f"door-{who}", "invite", by, ID[who], role, at)[1]))
    got = [r.get("receipt") for r in D.post(c.a, pair)]
    need(got == ["inserted"] * 2 and len(view(c.a)["heads"]) == 2, f"the door took {got}, heads {view(c.a)['heads']}")
    reaches(c.b, decided(a, c.a, c.f, "invite", "K", "e", "member"))
    want = {ID["e"]: "member", ID["f"]: "member", ID["g"]: "observer"}
    c.both(f"invited is not {want}", lambda n: invited(n) == want)
    need(ID["e"] not in members(c.a), "the invited e is a member")


def c_admit(a, c):
    reaches(c.b, decided(a, c.a, c.f, "admit", "K", "e", "member"))
    c.both("e is not a member, or still invited", lambda n: members(n).get(ID["e"]) == "member" and ID["e"] not in invited(n))


def c_revoke(a, c):
    reaches(c.b, decided(a, c.a, c.f, "revoke", "K", "e"))
    c.both("e is still a member or invited", lambda n: ID["e"] not in members(n) and ID["e"] not in invited(n))


def c_offline(a, c):
    c.b.stop()
    op = decided(a, c.a, c.f, "invite", "K", "h", "member")
    want = invited(c.a)
    need(want.get(ID["h"]) == "member", f"a's invited is {want}")
    c.b, c.d = c.node(a, "b", name="b-again"), c.node(a, "d")
    for n in (c.b, c.d):
        reaches(n, op)
        until(lambda: invited(n) == want or None, f"{n.nid}'s invited is {view(n).get('invited')}, a's {want}")


def c_roles(a, c):
    for verb, who, role in (("admit", "j", "member"), ("revoke", "d", None)):
        refused(c.b, verb, who, role)
    reaches(c.d, decided(a, c.b, c.f, "invite", "b", "i", "observer"))  # so d's export is at rest below
    for verb, who, role in (("invite", "j", "member"), ("admit", "j", "member"), ("revoke", "b", None)):
        refused(c.d, verb, who, role)


def c_alias(a, c):
    body = json.dumps({"principal": ID["j"], "role": "member"}).encode()
    got, other = raw(c.a, "POST", "/api/governance/approve", body), raw(c.a, "POST", "/api/no-such-path", body)
    need(got == other and got[0] == 404, f"approve answered {got}, an unknown path {other}")


def c_secret(a, c):
    logs = [p.read_text(errors="replace") for p in c.f.glob("*.log")]
    need(len(logs) >= 3 and len(SEEN) > 10, f"only {len(logs)} logs and {len(SEEN)} responses")
    leaks = [i for i, t in enumerate(logs + SEEN) if not clean(t, c.seed)]
    need(not leaks, f"the admin seed is in {len(leaks)} logs or responses")


# ---- alone
def wrong_key(a, c):
    f = a.out / "wrong_key"
    keygen(a, f, "Z")
    M.seeds(a, f, "a")
    n = up(a, f, "a", founded(a, f, "a", [("b", "member")]), "a", (ADMIN, str(f / "Z.seed")))
    for verb, who, role in (("invite", "e", "member"), ("admit", "e", "member"), ("revoke", "b", None)):
        refused(n, verb, who, role)


def own_key(a, c):
    f = a.out / "own_key"
    f.mkdir(parents=True, exist_ok=True)
    M.seeds(a, f, "a")
    n = up(a, f, "a", founded(a, f, "a", []), "a")
    why = []
    for verb, who, role in (("admit", "e", "member"), ("revoke", "e", None), ("invite", "f", "member")):
        try:
            decided(a, n, f, verb, "a", who, role)
        except Fail as e:
            why.append(str(e))
    need(not why, "; ".join(why))


def held_case(a, c):
    f = a.out / "held"
    M.seeds(a, f, "abc")
    doc, script = founded(a, f, "a", [("b", "member"), ("c", "member")]), json.loads(a.ops.read_text())
    na = up(a, f, "a", doc, "a")
    dial = lambda n: int(json.loads(n.ports.read_text())["listen_port"])  # noqa: E731
    nc = up(a, f, "c", doc, "c", ("PEERS", f"{ID['a']}:127.0.0.1:{dial(na)}"))
    proxies = []
    for n in (na, nc):
        (f / f"proxy-{n.nid}").mkdir(exist_ok=True)
        proxies.append(Proxy(dial(n), f / f"proxy-{n.nid}"))
    try:
        nb = up(a, f, "b", doc, "b", ("PEERS", ",".join(f"{n.wire}:127.0.0.1:{p.listen}" for n, p in zip((na, nc), proxies))))
        run = V.Run(a, f, "signed", None, ID, script)
        for n in (na, nb, nc):
            until(lambda: run.host(n) or True, f"{n.nid} could not host M")
        run.write(na, "a1", wait=True)
        run.write(nc, "c1", wait=True)
        run.converge([na, nb, nc], ["a1", "c1"])
        for p in proxies:
            p.rule = lambda d, kind, v: d == "a2b" and kind == "g" and v.pop("signature", None) is not None
        run.gov_op(na, "admit", {"principal": ID["e"], "role": "member"})
        until(lambda: ID["e"] in members(nc) or None, "c did not hear e's admission")
        for n, k in ((na, "a2"), (na, "a3"), (nc, "c2")):
            run.write(n, k)
        run.converge([na, nc], ["a1", "a2", "a3", "c1", "c2"])
        mine = lambda: (view(nb).get("admission") or {}).get(run.model) or {}  # noqa: E731
        try:
            until(lambda: mine().get("held") == 3 or None, "b does not hold 3")
            time.sleep(1)
            at_b, at_a, at_c = view(nb), view(na), view(nc)
            if at_b["admission"][run.model]["held"] != 3 or ID["e"] in members(nb):
                raise Fail("b did not keep holding")
        except Fail as e:
            raise SetUp(f"{e}: b's admission {mine()}, members {members(nb)}")
        for p in proxies:
            p.rule = None
        for n in (na, nc):
            run.link(nb, f"/api/pause/{n.wire}")
        time.sleep(0.5)
        for n in (na, nc):
            run.link(nb, f"/api/resume/{n.wire}")
        try:
            run.converge([na, nb, nc], ["a1", "a2", "a3", "c1", "c2"])
        except Fail as e:
            raise SetUp(f"the hold does not lift: {e}")
        need(held(at_b) == {run.model: {ID["a"]: 2, ID["c"]: 1}}, f"b's held is {at_b['held']}, not M: a 2, c 1")
        need(set(at_b["admission"][run.model]) == ADMISSION, f"admission keys {sorted(at_b['admission'][run.model])}")
        need(held(at_a) == {} and held(at_c) == {}, f"held at a {at_a['held']}, at c {at_c['held']}")
        need(held(view(nb)) == {}, f"b's held after the release is {view(nb)['held']}")
    finally:
        for n in a.procs:
            if n.log.parent == f:
                n.stop()
        for p in proxies:
            p.close()


def lite_doc(a):
    r = subprocess.run([str(a.bootstrap), "--label", "gv15", "--founder", "a"], capture_output=True, text=True)
    if r.returncode != 0:
        raise SetUp(f"gov_bootstrap: {r.stderr[-300:]}")
    return {k: json.loads(r.stdout)[k] for k in ("genesis", "ops")}


def lite(a, c):
    keys(up(a, a.out / "lite", "a", lite_doc(a), "a", mode="lite"))


def off(a, c):
    body = json.dumps({"principal": ID["e"], "role": "member"}).encode()
    for mode in (None, "off"):
        n = D.lone(a, a.out / f"off-{mode}", "a", mode, "a", None)
        got, other = raw(n, "POST", "/api/governance/invite", body), raw(n, "POST", "/api/no-such-path", body)
        need(got == other and got[0] == 404, f"{mode}: invite answered {got}, an unknown path {other}")


# ---- starts
class Start:
    """One node's start in its own folder: a signed genesis by a, an admin seed file, loopback HTTP."""

    def __init__(self, a, name):
        self.a, self.f, self.name = a, a.out / "start" / name, name
        _, self.seed = keygen(a, self.f, "K")
        M.seeds(a, self.f, "a")
        (self.f / "gov.json").write_text(json.dumps(founded(a, self.f, "a", [])))
        self.file = self.f / "K.seed"
        self.env = {"REPLICA_ID": ID["a"], "HTTP_PORT": "0", BIND: "127.0.0.1", "LOG_ID": V.LOG_ID, "MOIRAI_TRANSPORT": "tcp",
                    "HOSTNAME": "127.0.0.1", "METAMODEL_DIR": str(a.mm), "MOIRAI_GOVERNANCE": "signed", GENESIS: str(self.f / "gov.json"),
                    "MOIRAI_GOV_SEED": "a", ADMIN: str(self.file)}

    def go(self, change):
        p = Proc(self.a.node, self.f, "node", {k: v for k, v in {**self.env, **change}.items() if v is not None})
        self.a.procs.append(p)
        end = time.monotonic() + END
        while time.monotonic() < end and p.child.poll() is None and not p.ports.exists():
            time.sleep(0.05)
        code, ported = p.child.poll(), p.ports.exists()
        if ported:
            time.sleep(0.5)
        p.stop()
        log = p.log.read_text(errors="replace")
        return code, ported, log, clean(log, self.seed)

    def refuses(self, change, words):
        code, ported, log, free = self.go(change)
        named = any(all(w in line for w in words) for line in log.splitlines())
        ok = code not in (None, 0) and not ported and named and free and "panicked" not in log
        return None if ok else (f"{self.name}: exit {code}, ports {ported}, one line naming {words}: {named}, "
                                f"free of the seed {free}, panic {'panicked' in log}")

    def starts(self, change):
        code, ported, _, free = self.go(change)
        return None if ported and code is None and free else f"{self.name}: exit {code}, ports {ported}, free of the seed {free}"


def report(whys):
    whys = [w for w in whys if w]
    need(not whys, "; ".join(whys))


def start_mode(a, c):
    (a.out / "lite.json").write_text(json.dumps(lite_doc(a)))
    gone = {GENESIS: None}
    mode = lambda m, **k: {"MOIRAI_GOVERNANCE": m, "REPLICA_ID": "a", **k}  # noqa: E731
    report([Start(a, "no-genesis").refuses(gone, [ADMIN, GENESIS]),
            Start(a, "blank-genesis").refuses({GENESIS: ""}, [ADMIN, GENESIS]),
            *(Start(a, f"mode-{n}").refuses({**mode(m), **gone}, [ADMIN, "MOIRAI_GOVERNANCE", "signed"])
              for n, m in (("unset", None), ("empty", ""), ("off", "off"))),
            Start(a, "mode-lite").refuses(mode("lite", **{GENESIS: str(a.out / "lite.json")}), [ADMIN, "MOIRAI_GOVERNANCE", "lite"])])


def content(a, name, make):
    s = Start(a, name)
    make(s)
    return s.refuses({}, [ADMIN, str(s.file)])


def rewrite(fn):
    return lambda s: s.file.write_bytes(fn(s.seed))


def start_file(a, c):
    def folder(s):
        s.file.unlink()
        s.file.mkdir(mode=0o700)
    report([content(a, "missing", lambda s: s.file.unlink()), content(a, "folder", folder),
            content(a, "phrase", rewrite(lambda seed: b"not a seed\n")), content(a, "short", rewrite(lambda seed: seed[:63].encode())),
            content(a, "upper", rewrite(lambda seed: ("A" + seed[1:].upper()).encode())),
            content(a, "two-newlines", rewrite(lambda seed: seed.encode() + b"\n\n")),
            content(a, "not-utf8", rewrite(lambda seed: seed.encode() + b"\xff\n"))])


def start_perm(a, c):
    def at(mode):
        s = Start(a, f"mode-{mode:o}")
        s.file.chmod(mode)
        return s.refuses({}, [ADMIN, str(s.file), "0600"])
    report([at(0o640), at(0o604), at(0o620)])


def start_bind(a, c):
    report([Start(a, f"bind-{n}").refuses({BIND: addr}, [ADMIN, BIND])
            for n, addr in (("any", "0.0.0.0"), ("unset", None), ("empty", ""), ("any6", "::"), ("other", "192.0.2.1"))])


def start_ok(a, c):
    owner, bare = Start(a, "ok-0400"), Start(a, "ok-bare")
    owner.file.chmod(0o400)
    bare.file.write_text(bare.seed)
    report([Start(a, "ok-0600").starts({}), owner.starts({}), bare.starts({}), Start(a, "ok-127.0.0.2").starts({BIND: "127.0.0.2"}),
            Start(a, "ok-any-unset").starts({ADMIN: None, BIND: "0.0.0.0"}), Start(a, "ok-any-empty").starts({ADMIN: "", BIND: "0.0.0.0"})])


def wipe(a, c):
    lib = a.out / "probe.so"
    r = subprocess.run(["cc", "-shared", "-fPIC", "-O1", "-o", str(lib), str(HERE.parent.parent / "moirai-interp/tests/gv12/free_probe.c")],
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise SetUp(f"cc: {r.stderr[-300:]}")

    def probed(s, go):
        (s.f / "pattern").write_text(s.seed)
        s.env.update({"LD_PRELOAD": str(lib), "GV12_PROBE_PATTERN": str(s.f / "pattern"), "GV12_PROBE_OUT": str(s.f / "probe.out")})
        why = go()
        lines = (s.f / "probe.out").read_text().splitlines() if (s.f / "probe.out").exists() else []
        frees = [int(x.split()[1].removeprefix("frees=")) for x in lines if x.startswith(("TICK ", "EXIT "))]
        if "LOADED text=64 raw=32" not in lines or max(frees, default=0) < MIN_FREES:
            raise SetUp(f"the probe was not seen running: {lines[:3]}")
        hits = [x for x in lines if x.startswith("HIT")]
        return why or (f"{s.name}: {len(hits)} freed blocks hold the seed: {hits[:3]}" if hits else None)
    good, bad = Start(a, "wipe-good"), Start(a, "wipe-bad")
    bad.file.write_text(bad.seed + "\n\n")
    report([probed(good, lambda: good.starts({})), probed(bad, lambda: bad.refuses({}, [ADMIN, str(bad.file)]))])


CLUSTER = {"keys": c_keys, "body": c_body, "invite": c_invite, "admit": c_admit, "revoke": c_revoke, "offline": c_offline,
           "roles": c_roles, "alias": c_alias, "secret": c_secret}
LONE = {"wrong_key": wrong_key, "own_key": own_key, "held": held_case, "lite": lite, "off": off, "start_mode": start_mode,
        "start_file": start_file, "start_perm": start_perm, "start_bind": start_bind, "start_ok": start_ok, "wipe": wipe}


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--boot", "--bootstrap", "--mint", "--mm", "--ops"):
        ap.add_argument(flag, type=lambda p: Path(p).resolve(), required=True)
    ap.add_argument("--cases", default="")
    a = ap.parse_args()
    os.umask(0o077)
    a.out.mkdir(parents=True, exist_ok=True)
    a.procs = []
    only = [x for x in a.cases.split(",") if x]
    failed, cluster, dead = False, None, None
    try:
        for name, case in {**CLUSTER, **LONE}.items():
            if only and name not in only:
                continue
            why = None
            try:
                if name in CLUSTER and cluster is None and dead is None:
                    try:
                        cluster = Cluster(a)
                    except Fail as e:
                        dead = f"the cluster did not start: {e}"
                if name in CLUSTER and dead:
                    raise Fail(dead)
                case(a, cluster)
            except SetUp as e:
                print(f"GV15 admin {name} SETUP: {e}")
                sys.exit(2)
            except Fail as e:
                why = str(e)
            except (OSError, hc.HTTPException, KeyError, AttributeError, ValueError, TypeError, IndexError, subprocess.SubprocessError) as e:
                why = f"{type(e).__name__}: {e}"
            print(f"GV15 admin {name} {'PASS' if why is None else 'FAIL: ' + why[:900]}", flush=True)
            failed |= why is not None
    finally:
        if cluster:
            cluster.run.stop()
        for p in a.procs:
            p.stop()
    print("GV15 ADMIN " + ("FAIL" if failed or only else "OK"))
    sys.exit(1 if failed or only else 0)


if __name__ == "__main__":
    main()
