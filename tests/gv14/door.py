#!/usr/bin/env python3
"""GV.14 checks on model_node's governance door, export and lookup (vault spec/items/GV.14.md): DT.21's door
and DT.64's export oracles (moirai-detune archive/detune-integration-d300ea1) re-pointed to the model store,
plus the broadcast (Fable R4). Operations are tests/gv14/ops.json's, minted by the Detune line's gov-mint.

Cluster: signed, TCP, one bootnode, genesis file {G, [O1, O2, O3]} (admins a, c, d; member b), nodes a and b
meshed, no model hosted and nothing posted but what a case posts; every wait LIMIT (30 s, GV.00's).
  refused    POST a {ops: [a nonsense object, P1 with its key in base64, P1 with one signature byte changed,
             P1 with no signature, F a foreign genesis, U1 an approve by the member b, U2 an approve by the
             unadmitted z]}: 200, seven results "refused" with a non-empty "cause" and step decode, decode
             (cause naming 64-character and hex), signature, fold, fold, fold, fold; "hash" is 64 hex past
             decode, the operation's own for all but the unsigned one; a's heads stay [O3] and a's
             ops/{hash} of P1, F, U1 and U2 answers 404 naming the hash
  body       text that is not JSON, the JSON 5, and {"ops": 5}: 400 each
  inserted   P2, P3, P1 (concurrent, by three admins, in descending hash order), one POST each at a: 200,
             [{receipt: inserted, hash}], a's heads the three, O3 then being none
  broadcast  each of them is stored at b within LIMIT and b's heads are the three; b answers 404 for F, U1
             and U2, posted before them
  known      P1 posted again at a, and G: already_present with its hash, a's export unchanged
  parked     P4 (which names the three): inserted; X2: parked, "missing" [X1], not in a's export, ops/X2 404
             naming it, GET /api/governance parked 1; X1: inserted, parked 0, X2 stored at a, and P4, X1 and
             X2 at b within LIMIT (an operation the door released is broadcast too)
  roles      a's and b's members: a, c, d admin, b, h, i member, g observer, nobody else
  export     a, b, and s (a lone node given P1, P3, P2, P4, X2, X1 in one POST, all inserted but X2 parked):
             GET /api/governance/export 200, application/json, the body byte for byte {"ops":[...]} in
             gov-mint's encoding, predecessors first and then lowest hash first
  lookup     ops/{hash} of the ten at a and b: 200, receipt present, op equal to the fixture's
  offline    c, never started till now, its file {G, []}: serves that export within LIMIT
Alone (no peers):
  refold     signed, {G, [O1]}, a hosts M and writes a1, a2, a3, pinned by the member b who never runs
             (retained_ops == delivered_ops >= 3); R1 (revoke b) through the door: inserted; a writes b1 and
             b2 and within LIMIT retains at most 2 (GV.04's revoke_silent with the revoke imported)
  unjoined   signed, BOOTNODE_URL set and dead: POST /api/models is refused as not joined; P1 through the
             door is inserted; after 3 s the create is still refused as not joined (an imported operation is
             no peer's history, NW.39)
  lite       gov_bootstrap's lite {genesis, ops b c}: POST an unsigned approve by the founder, then P1: 409
             naming lite each, heads unchanged; export is the genesis and both ops in their order and
             ops/{head} is the last one, receipt present
  off        governance unset and off: GET export, GET ops/{hash} and POST /api/governance answer the
             status and body an unknown path answers, 404
Prints "GV14 door <case> PASS" or "... FAIL: <why>", then "GV14 DOOR OK|FAIL"; exit 0 when all pass, 1 when
one fails, 2 on a set-up error. --cases runs a comma list only and never exits 0 (arms; the cluster's cases
build on each other, so name refused to offline together). Run it in a network namespace with only loopback.
"""
import argparse, base64, http.client as hc, json, subprocess, sys, time
from pathlib import Path

sys.dont_write_bytecode = True  # the earlier items' folders must gain no file
HERE = Path(__file__).resolve().parent
for d in ("gv00", "gv02", "gv04", "gv13", "gv14"):
    sys.path.insert(0, str(HERE.parent / d))
import version as V  # noqa: E402 (GV.13's two-mode Run)
from fixture import HASH, ID, OP, canonical, export_body, text  # noqa: E402
from http_diff import Fail, Proc, SetUp, http, until  # noqa: E402 (GV.00's helpers)

EXPORT = "/api/governance/export"
START, FORK = ["G", "O1", "O2", "O3"], ["P2", "P3", "P1"]
ALL = START + FORK + ["P4", "X1", "X2"]
ROLES = {ID[w]: r for r, ws in (("admin", "acd"), ("member", "bhi"), ("observer", "g")) for w in ws}


def need(ok, why):
    if not ok:
        raise Fail(why)


def raw(port, method, path, body=b""):
    conn = hc.HTTPConnection("127.0.0.1", port, timeout=15)
    conn.request(method, path, body=body, headers={"Content-Type": "application/json", "Connection": "close"})
    r = conn.getresponse()
    out = r.status, r.getheader("content-type") or "", r.read()
    conn.close()
    return out


def post(n, ops):
    st, _, v = http(n.port, "POST", "/api/governance", {"ops": ops})
    res = v.get("results") if isinstance(v, dict) else None
    need(st == 200 and isinstance(res, list) and len(res) == len(ops),
         f"POST /api/governance answered {st} {str(v)[:200]}, not 200 with {len(ops)} results")
    return res


def inserted(n, name):
    r = post(n, [OP[name]])[0]
    need(r.get("receipt") == "inserted" and r.get("hash") == HASH[name], f"{name} answered {str(r)[:300]}, not inserted {HASH[name][:12]}")


def view(n):
    st, _, v = http(n.port, "GET", "/api/governance")
    need(st == 200 and isinstance(v, dict), f"GET /api/governance answered {st}")
    return v


def stored(n, name):
    st, _, v = http(n.port, "GET", f"/api/governance/ops/{HASH[name]}")
    return st == 200 and isinstance(v, dict) and v.get("receipt") == "present" and v.get("op") == OP[name]


def absent(n, name):
    st, _, body = raw(n.port, "GET", f"/api/governance/ops/{HASH[name]}")
    need(st == 404 and HASH[name].encode() in body, f"ops/{name} answered {st} {body[:160]!r}, not 404 naming the hash")


def exported(n, body):
    st, kind, got = raw(n.port, "GET", EXPORT)
    need(st == 200 and kind.startswith("application/json"), f"GET {EXPORT} answered {st} {kind} {got[:120]!r}")
    need(got == body, f"export is not the {len(body)} bytes of the canonical form: {got[:400]!r}")


def arrive(n, names, who):
    until(lambda: all(stored(n, x) for x in names) or None, f"{who} never stored {names}: not broadcast?")


def lone(a, folder, name, mode, rid, doc, word=None, extra=()):
    env = {"REPLICA_ID": rid, "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": V.LOG_ID, "MOIRAI_TRANSPORT": "tcp",
           "HOSTNAME": "127.0.0.1", "RECONCILE_SECS": "1", "METAMODEL_DIR": str(a.mm), **dict(extra)}
    if mode is not None:
        env["MOIRAI_GOVERNANCE"] = mode
    if doc is not None:
        folder.mkdir(parents=True, exist_ok=True)
        (folder / f"{name}.gov.json").write_text(json.dumps(doc))
        env["MOIRAI_GOVERNANCE_GENESIS"] = str(folder / f"{name}.gov.json")
    if word is not None:
        env["MOIRAI_GOV_SEED"] = word
    p = Proc(a.node, folder, name, env)
    a.procs.append(p)
    p.nid, p.port = name, p.http_port()
    until(lambda: http(p.port, "GET", "/api/health")[0] == 200 or None, f"{name} /api/health")
    return p


def signed_doc(names):
    return {"genesis": OP["G"], "ops": [OP[n] for n in names if n != "G"]}


# ---- the cluster's cases, in order; c holds a, b and the run
def refused(a, c):
    b64 = json.loads(json.dumps(OP["P1"]))
    b64["op"]["Invite"]["invitee"] = base64.b64encode(bytes.fromhex(ID["e"])).decode()
    sig = bytearray(base64.b64decode(OP["P1"]["signature"]))
    sig[10] ^= 1
    bad = dict(OP["P1"], signature=base64.b64encode(bytes(sig)).decode())
    bare = {k: v for k, v in OP["P1"].items() if k != "signature"}
    sent = [({"op": "nonsense"}, "decode", None), (b64, "decode", None), (bad, "signature", "P1"), (bare, "fold", "?"),
            (OP["F"], "fold", "F"), (OP["U1"], "fold", "U1"), (OP["U2"], "fold", "U2")]
    res, why = post(c.a, [s[0] for s in sent]), []
    for i, (r, (_, step, name)) in enumerate(zip(res, sent)):
        h = r.get("hash")
        ok = r.get("receipt") == "refused" and r.get("step") == step and isinstance(r.get("cause"), str) and r["cause"]
        ok = ok and (name is None or (isinstance(h, str) and len(h) == 64 and (name == "?" or h == HASH[name])))
        if ok and i == 1:
            ok = "64-character" in r["cause"] and "hex" in r["cause"]
        if not ok:
            why.append(f"op {i} answered {str(r)[:200]}, not refused at {step}")
    need(not why, "; ".join(why))
    need(view(c.a)["heads"] == [HASH["O3"]], f"a's heads moved to {view(c.a)['heads']}")
    for n in ("P1", "F", "U1", "U2"):
        absent(c.a, n)


def body(a, c):
    for b in (b"not json", b"5", b'{"ops": 5}'):
        st = raw(c.a.port, "POST", "/api/governance", b)[0]
        need(st == 400, f"body {b!r} answered {st}, not 400")


def inserted_case(a, c):
    for n in FORK:
        inserted(c.a, n)
    need(sorted(view(c.a)["heads"]) == sorted(HASH[n] for n in FORK), f"a's heads are {view(c.a)['heads']}")


def broadcast(a, c):
    arrive(c.b, FORK, "b")
    need(sorted(view(c.b)["heads"]) == sorted(HASH[n] for n in FORK), f"b's heads are {view(c.b)['heads']}")
    for n in ("F", "U1", "U2"):
        absent(c.b, n)


def known(a, c):
    before = raw(c.a.port, "GET", EXPORT)
    for n, r in zip(("P1", "G"), post(c.a, [OP["P1"], OP["G"]])):
        need(r.get("receipt") == "already_present" and r.get("hash") == HASH[n], f"{n} again answered {str(r)[:200]}")
    need(before[0] == 200 and raw(c.a.port, "GET", EXPORT) == before, "a's export changed")


def parked(a, c):
    inserted(c.a, "P4")
    r = post(c.a, [OP["X2"]])[0]
    need(r.get("receipt") == "parked" and r.get("missing") == [HASH["X1"]] and r.get("hash") == HASH["X2"],
         f"X2 answered {str(r)[:200]}, not parked missing X1")
    need(view(c.a)["parked"] == 1, f"parked is {view(c.a)['parked']}")
    absent(c.a, "X2")
    exported(c.a, export_body(START + FORK + ["P4"]))
    inserted(c.a, "X1")
    need(view(c.a)["parked"] == 0 and stored(c.a, "X2"), "X1 did not release X2 at a")
    arrive(c.b, ["P4", "X1", "X2"], "b")


def roles(a, c):
    for n in (c.a, c.b):
        got = {m["id"]: str(m["role"]).lower() for m in view(n)["members"]}
        need(got == ROLES, f"{n.nid}'s members are {got}")


def export(a, c):
    s = lone(a, a.out / "s", "s", "signed", ID["a"], signed_doc(START), "a")
    sent = ["P1", "P3", "P2", "P4", "X2", "X1"]
    got = [r.get("receipt") for r in post(s, [OP[n] for n in sent])]
    need(got == ["inserted"] * 4 + ["parked", "inserted"], f"s answered {got}")
    for n in (c.a, c.b, s):
        exported(n, export_body(ALL))


def lookup(a, c):
    missing = [(n.nid, x) for n in (c.a, c.b) for x in ALL if not stored(n, x)]
    need(not missing, f"ops/{{hash}} not the stored operation: {missing[:6]}")


def offline(a, c):
    path = a.out / "late.gov.json"
    path.write_text(json.dumps(signed_doc(["G"])))
    c.run.genesis = path
    late = c.run.start("c")
    until(lambda: raw(late.port, "GET", EXPORT)[2] == export_body(ALL) or None, "c's export never became the cluster's")


# ---- the lone cases
def refold(a, c):
    n = lone(a, a.out / "refold", "a", "signed", ID["a"], signed_doc(["O1"]), "a")
    ops = json.loads(a.ops.read_text())
    st, _, v = http(n.port, "POST", "/api/models", {"metamodel_id": ops["digest"]})
    need(st in (200, 201), f"create answered {st} {str(v)[:200]}")
    model = v["model_id"]

    def write(*keys):
        for k in keys:
            st, _, v = http(n.port, "POST", f"/api/model/{model}/op", ops["ops"][k])
            need(st == 200 and v.get("success"), f"write {k} answered {st} {str(v)[:200]}")

    def metrics():
        m = http(n.port, "GET", f"/api/model/{model}/metrics")[2]
        return m["retained_ops"], m["delivered_ops"]
    write("a1", "a2", "a3")
    time.sleep(1)
    retained, delivered = metrics()
    if retained != delivered or delivered < 3:
        raise SetUp(f"b does not pin a: retained {retained}, delivered {delivered}")
    inserted(n, "R1")
    write("b1", "b2")
    until(lambda: metrics()[0] <= 2 or None, "a still retains what only the revoked b lacks")


def unjoined(a, c):
    n = lone(a, a.out / "unjoined", "a", "signed", ID["a"], signed_doc(START), "a",
             [("BOOTNODE_URL", f"http://127.0.0.1:{V.L.free_port()}")])

    def refused_create():
        st, _, v = http(n.port, "POST", "/api/models", {"metamodel_id": json.loads(a.ops.read_text())["digest"]})
        return st >= 400 and "not joined" in json.dumps(v), f"{st} {str(v)[:200]}"
    ok, why = refused_create()
    if not ok:
        raise SetUp(f"a node with a dead bootnode takes a create: {why}")
    inserted(n, "P1")
    end = time.monotonic() + 3
    while time.monotonic() < end:
        ok, why = refused_create()
        need(ok, f"the imported operation joined the node: {why}")
        time.sleep(0.2)


def lite(a, c):
    r = subprocess.run([str(a.bootstrap), "--label", "gv14", "--founder", "a", "--member", "b", "--member", "c"], capture_output=True, text=True)
    if r.returncode != 0:
        raise SetUp(f"gov_bootstrap: {r.stderr[-300:]}")
    doc = json.loads(r.stdout)
    n = lone(a, a.out / "lite", "a", "lite", "a", {"genesis": doc["genesis"], "ops": doc["ops"]})
    heads = view(n)["heads"]
    forged = {"op": {"Approve": {"principal": "m", "role": "Member", "credential": "Human"}},
              "predecessors": [base64.b64encode(bytes.fromhex(heads[0])).decode()], "author": "a"}
    for op in (forged, OP["P1"]):
        st, _, body = raw(n.port, "POST", "/api/governance", json.dumps({"ops": [op]}).encode())
        need(st == 409 and b"lite" in body, f"the door answered {st} {body[:200]!r}, not 409 naming lite")
    need(view(n)["heads"] == heads, "the lite door moved the heads")
    st, kind, got = raw(n.port, "GET", EXPORT)
    need(st == 200 and json.loads(got) == {"ops": [doc["genesis"], *doc["ops"]]}, f"lite export {st} {got[:300]!r}")
    st, _, v = http(n.port, "GET", f"/api/governance/ops/{heads[0]}")
    need(st == 200 and v.get("receipt") == "present" and v.get("op") == doc["ops"][-1], f"lite ops/{{head}} {st} {str(v)[:300]}")


def off(a, c):
    for mode in (None, "off"):
        n = lone(a, a.out / f"off-{mode}", "a", mode, "a", None)
        for method, path in (("GET", EXPORT), ("GET", f"/api/governance/ops/{HASH['G']}"), ("POST", "/api/governance")):
            got = raw(n.port, method, path, text(OP["P1"]).encode() if method == "POST" else b"")
            other = raw(n.port, method, "/api/no-such-path", b"")
            need(got == other and got[0] == 404, f"{mode}: {method} {path} answered {got}, an unknown path {other}")


CLUSTER = {"refused": refused, "body": body, "inserted": inserted_case, "broadcast": broadcast, "known": known, "parked": parked,
           "roles": roles, "export": export, "lookup": lookup, "offline": offline}
LONE = {"refold": refold, "unjoined": unjoined, "lite": lite, "off": off}


class Cluster:
    def __init__(self, a):
        genesis = a.out / "gov.json"
        genesis.write_text(json.dumps(signed_doc(START)))
        self.run = V.Run(a, a.out / "cluster", "signed", genesis, {w: ID[w] for w in "abc"}, json.loads(a.ops.read_text()))
        try:
            self.run.bootnode()
            self.a, self.b = self.run.start("a"), self.run.start("b")
            self.run.mesh([self.a, self.b])
            for n in (self.a, self.b):
                if view(n).get("heads") != [HASH["O3"]]:
                    raise SetUp(f"{n.nid} starts at heads {view(n).get('heads')}")
        except (Fail, SetUp) as e:
            self.run.stop()
            raise SetUp(str(e))


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--boot", "--bootstrap", "--mm", "--ops"):
        ap.add_argument(flag, type=Path, required=True)
    ap.add_argument("--cases", default="")
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    a.procs = []
    only = [x for x in a.cases.split(",") if x]
    order = canonical(ALL)
    if order == sorted(ALL, key=HASH.get) or order == ALL:
        print("GV14 door setup SETUP: the canonical order is the arrival order or the hash order")
        sys.exit(2)
    failed, cluster = False, None
    try:
        for name, case in {**CLUSTER, **LONE}.items():
            if only and name not in only:
                continue
            why = None
            try:
                if name in CLUSTER and cluster is None:
                    cluster = Cluster(a)
                case(a, cluster)
            except SetUp as e:
                print(f"GV14 door {name} SETUP: {e}")
                sys.exit(2)
            except Fail as e:
                why = str(e)
            except (OSError, hc.HTTPException, KeyError, AttributeError, ValueError, TypeError, IndexError) as e:
                why = f"{type(e).__name__}: {e}"
            print(f"GV14 door {name} {'PASS' if why is None else 'FAIL: ' + why[:700]}", flush=True)
            failed |= why is not None
    finally:
        if cluster:
            cluster.run.stop()
        for p in a.procs:
            p.stop()
    print("GV14 DOOR " + ("FAIL" if failed or only else "OK"))
    sys.exit(1 if failed or only else 0)


if __name__ == "__main__":
    main()
