#!/usr/bin/env python3
"""GV.09 checks on the one model_node and gov_bootstrap (vault spec/items/GV.09.md): the Detune line's
gov-mint files on the model store, the one JSON form of a key, and a refusal that names the failing
operation. Inputs: DT.168's gov-mint genesis and approve (d300ea1, founder phrase a, member b; synthetic
seeds, public keys and signatures only), tests/gv09/detune-{genesis,approve}.json, keys as gov-mint
writes them (base64 of the 32 key bytes); "hex" below is the same file with every key field
(author, founder, principal) rewritten to its 64-hex display id, signatures and predecessors untouched.

A refused start must end the process (exit != 0 within END seconds) with one line that, once the
genesis file's path and the word MOIRAI_GOVERNANCE_GENESIS are taken out and the rest lowercased,
holds every listed word, still names MOIRAI_GOVERNANCE_GENESIS and the mode (GV.08's words), and,
for an operation of "ops", does not say "not a <mode> genesis":

  detune_hex_starts     signed, hex genesis and approve, MOIRAI_GOV_SEED=a, REPLICA_ID the founder's id:
                        GET /api/governance mode signed, heads [gov-mint's approve hash], the founder
                        admin and b member, every member id 64 lowercase hex; then POST
                        /api/governance/admit with b's key in base64 answers 400 naming 64-character
                        and hex, and with a 64-hex key id answers 200
  b64_genesis           signed, gov-mint's files as written: genesis, decode, 64-character, hex
  b64_principal_ops1    signed, hex genesis, ops [hex approve, the same with principal base64]:
                        ops[1], decode, 64-character, hex
  bad_signature_ops0    signed, hex genesis, ops [hex approve, one signature byte changed]: ops[0],
                        signature, the approve's hash as gov-mint names it
  bad_signature_genesis signed, hex genesis with one signature byte changed: genesis, signature,
                        the genesis hash as gov-mint names it
  lite_decode_ops0      lite, gov_bootstrap's genesis and ops (founder a, members b, c), ops[0]'s
                        principal "": ops[0], decode
  lite_fold_ops1        lite, the same, ops[1]'s predecessors one unknown hash: ops[1], fold
  bootstrap_signed      gov_bootstrap --mode signed --label dt168 --founder a --member b: genesis and
                        approve signatures equal gov-mint's, the approve's predecessors equal gov-mint's
                        (its genesis hash), session the prefix of gov-mint's genesis hash, every key
                        field 64 lowercase hex
  bootstrap_lite        gov_bootstrap --label gv09 --founder a --member b --member c, with no mode and
                        with --mode lite: stdout byte for byte tests/gv09/lite-e96da1e.json (e96da1e's)

Prints "GV09 genesis <case> PASS" or "... FAIL: <why>", then "GV09 GENESIS OK|FAIL"; exit 0 when all
pass, 1 when one fails, 2 on a set-up error. --cases a,b runs those only. Run it in a network
namespace with only loopback.
"""
import argparse, base64, json, subprocess, sys, time
from pathlib import Path

sys.dont_write_bytecode = True  # tests/gv00 must gain no file
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "gv00"))
from http_diff import Fail, Proc, SetUp, http, until  # noqa: E402 (GV.00's helpers)

LOG_ID = "000000000000000000000000000009a9"
END = 15
FOUNDER = "75df297c00209c0b33c459a442e9f5f2236fe75d8ff3f7d87787dae346112072"
MEMBER_B = "6b99b6a342651df30e0bbd590148e6740c55405d0ac2a4acac14d32391b8b16f"
OTHER_KEY = "40a4ed60ffd154bbf3ef7ba075161df417715d836f122dc8816ba51080d278ba"  # DT.18's vector key
GENESIS_HASH = "c39557fb834282087361a5f0367b2de59f55830cceb3a63abfab389ba4e9b71f"  # gov-mint's name
APPROVE_HASH = "64fee43364dd03572b39bfb59416f1ca46d866e4ecb073c40d8aa1a295bc8255"  # gov-mint's name
HEX64 = set("0123456789abcdef")


def b2h(s):
    raw = base64.b64decode(s, validate=True)
    if len(raw) != 32:
        raise SetUp(f"a key field is not 32 bytes: {s}")
    return raw.hex()


def keys(op):
    yield op, "author"
    for body in op["op"].values():
        for k in ("founder", "principal"):
            if k in body:
                yield body, k


def to_hex(op):
    op = json.loads(json.dumps(op))
    for holder, k in keys(op):
        holder[k] = b2h(holder[k])
    return op


def is_hex64(s):
    return isinstance(s, str) and len(s) == 64 and set(s) <= HEX64


def flip(sig):
    raw = bytearray(base64.b64decode(sig))
    raw[10] ^= 0x01
    return base64.b64encode(bytes(raw)).decode()


def env(mode, gov, rid, seed=None):
    e = {"REPLICA_ID": rid, "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID,
         "MOIRAI_TRANSPORT": "tcp", "HOSTNAME": "127.0.0.1", "MOIRAI_GOVERNANCE": mode,
         "MOIRAI_GOVERNANCE_GENESIS": str(gov)}
    if seed is not None:
        e["MOIRAI_GOV_SEED"] = seed
    return e


def write(folder, doc):
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "gov.json"
    path.write_text(json.dumps(doc))
    return path


def refused(node, folder, mode, doc, rid, words, in_ops):
    gov = write(folder, doc)
    p = Proc(node, folder, "node", env(mode, gov, rid))
    deadline = time.monotonic() + END
    while p.child.poll() is None and time.monotonic() < deadline:
        time.sleep(0.05)
    if p.child.poll() is None:
        p.stop()
        raise Fail(f"still running after {END} s: {p.tail()[-300:]}")
    if p.child.returncode == 0:
        raise Fail("ended with exit 0")
    lines = [ln for ln in p.log.read_text(errors="replace").splitlines() if "MOIRAI_GOVERNANCE_GENESIS" in ln]
    for ln in lines:
        rest = ln.replace(str(gov), "").replace("MOIRAI_GOVERNANCE_GENESIS", "").lower()
        if mode in rest and all(w in rest for w in words) and not (in_ops and f"not a {mode} genesis" in rest):
            return
    raise Fail(f"exit {p.child.returncode} with no line naming MOIRAI_GOVERNANCE_GENESIS, {mode} and {words}"
               f"{' without calling the genesis foreign' if in_ops else ''}: {(lines or [p.tail()])[-1][-500:]}")


def detune_hex_starts(a, folder):
    gov = write(folder, {"genesis": a.gen_hex, "ops": [a.app_hex]})
    p = Proc(a.node, folder, "node", env("signed", gov, FOUNDER, "a"))
    try:
        port = p.http_port()
        until(lambda: http(port, "GET", "/api/health")[0] == 200 or None, "/api/health")
        v = http(port, "GET", "/api/governance")[2]
        roles = {m.get("id"): str(m.get("role")).lower() for m in v.get("members") or []} if isinstance(v, dict) else {}
        if not isinstance(v, dict) or v.get("mode") != "signed" or v.get("heads") != [APPROVE_HASH] \
                or roles.get(FOUNDER) != "admin" or roles.get(MEMBER_B) != "member" or not all(map(is_hex64, roles)):
            raise Fail(f"GET /api/governance answered {str(v)[:400]}, not mode signed, heads [{APPROVE_HASH[:12]}...], "
                       f"{FOUNDER[:12]} admin and {MEMBER_B[:12]} member, ids 64 hex")
        st, _, body = http(port, "POST", "/api/governance/admit", {"principal": a.app["op"]["Approve"]["principal"], "role": "member"})
        text = json.dumps(body).lower()
        if st != 400 or "64-character" not in text or "hex" not in text:
            raise Fail(f"admit with a base64 key answered {st} {text[:300]}, not 400 naming 64-character and hex")
        st, _, body = http(port, "POST", "/api/governance/admit", {"principal": OTHER_KEY, "role": "member"})
        if st != 200:
            raise Fail(f"admit with a 64-hex key id answered {st} {str(body)[:300]}, not 200")
    except SetUp as e:
        raise Fail(str(e))
    finally:
        p.stop()


def mint(tool, *argv):
    r = subprocess.run([str(tool), *argv], capture_output=True)
    if r.returncode != 0:
        raise Fail(f"gov_bootstrap {' '.join(argv)} exited {r.returncode}: {r.stderr[-300:]!r}")
    return r.stdout


def lite_doc(a):
    doc = json.loads(mint(a.bootstrap, "--label", "gv09", "--founder", "a", "--member", "b", "--member", "c"))
    return {"genesis": doc["genesis"], "ops": doc["ops"]}


def lite_decode_ops0(a, folder):
    doc = lite_doc(a)
    doc["ops"][0]["op"]["Approve"]["principal"] = ""
    refused(a.node, folder, "lite", doc, "a", ["ops[0]", "decode"], True)


def lite_fold_ops1(a, folder):
    doc = lite_doc(a)
    doc["ops"][1]["predecessors"] = [base64.b64encode(bytes([7] * 32)).decode()]
    refused(a.node, folder, "lite", doc, "a", ["ops[1]", "fold"], True)


def bootstrap_signed(a, folder):
    doc = json.loads(mint(a.bootstrap, "--mode", "signed", "--label", "dt168", "--founder", "a", "--member", "b"))
    (folder / "signed.json").parent.mkdir(parents=True, exist_ok=True)
    (folder / "signed.json").write_text(json.dumps(doc, indent=1))
    why = []
    g, ops = doc.get("genesis") or {}, doc.get("ops") or []
    if g.get("signature") != a.gen["signature"]:
        why.append(f"genesis signature {str(g.get('signature'))[:16]}... is not gov-mint's {a.gen['signature'][:16]}...")
    if len(ops) != 1 or ops[0].get("signature") != a.app["signature"] or ops[0].get("predecessors") != a.app["predecessors"]:
        why.append(f"approve {json.dumps(ops)[:300]} differs from gov-mint's in signature or predecessors")
    if not str(doc.get("session", "")) or not GENESIS_HASH.startswith(str(doc.get("session"))):
        why.append(f"session {doc.get('session')!r} is not a prefix of {GENESIS_HASH[:16]}...")
    bad = [f"{k}={h[k]!r}" for op in [g, *ops] for h, k in keys(op) if not is_hex64(h[k])]
    if not is_hex64(doc.get("founder")) or bad:
        why.append(f"key fields not 64 lowercase hex: founder {doc.get('founder')!r} {bad[:3]}")
    if why:
        raise Fail("; ".join(why))


def bootstrap_lite(a, folder):
    want = (HERE / "lite-e96da1e.json").read_bytes()
    for mode in ([], ["--mode", "lite"]):
        got = mint(a.bootstrap, *mode, "--label", "gv09", "--founder", "a", "--member", "b", "--member", "c")
        if got != want:
            raise Fail(f"gov_bootstrap {' '.join(mode) or '(no mode)'} differs from e96da1e's: {got[:300]!r}")


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--bootstrap"):
        ap.add_argument(flag, type=Path, required=True)
    ap.add_argument("--cases", default="")
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    try:
        a.gen = json.loads((HERE / "detune-genesis.json").read_text())
        a.app = json.loads((HERE / "detune-approve.json").read_text())
        a.gen_hex, a.app_hex = to_hex(a.gen), to_hex(a.app)
        if a.gen_hex["author"] != FOUNDER or a.app_hex["op"]["Approve"]["principal"] != MEMBER_B:
            raise SetUp("the fixtures do not name DT.168's founder and member b")
    except (OSError, ValueError, KeyError, SetUp) as e:
        print(f"GV09 genesis setup SETUP: {e}")
        sys.exit(2)
    b64_op = json.loads(json.dumps(a.app_hex))
    b64_op["op"]["Approve"]["principal"] = a.app["op"]["Approve"]["principal"]
    bad_app = dict(a.app_hex, signature=flip(a.app_hex["signature"]))
    bad_gen = dict(a.gen_hex, signature=flip(a.gen_hex["signature"]))
    hexform = ["decode", "64-character", "hex"]
    cases = {
        "detune_hex_starts": lambda f: detune_hex_starts(a, f),
        "b64_genesis": lambda f: refused(a.node, f, "signed", {"genesis": a.gen, "ops": [a.app]}, FOUNDER, ["genesis", *hexform], False),
        "b64_principal_ops1": lambda f: refused(a.node, f, "signed", {"genesis": a.gen_hex, "ops": [a.app_hex, b64_op]}, FOUNDER, ["ops[1]", *hexform], True),
        "bad_signature_ops0": lambda f: refused(a.node, f, "signed", {"genesis": a.gen_hex, "ops": [bad_app]}, FOUNDER, ["ops[0]", "signature", APPROVE_HASH], True),
        "bad_signature_genesis": lambda f: refused(a.node, f, "signed", {"genesis": bad_gen, "ops": []}, FOUNDER, ["genesis", "signature", GENESIS_HASH], False),
        "lite_decode_ops0": lambda f: lite_decode_ops0(a, f),
        "lite_fold_ops1": lambda f: lite_fold_ops1(a, f),
        "bootstrap_signed": lambda f: bootstrap_signed(a, f),
        "bootstrap_lite": lambda f: bootstrap_lite(a, f),
    }
    only = [c for c in a.cases.split(",") if c]
    failed = False
    for i, (name, case) in enumerate(cases.items()):
        if only and name not in only:
            continue
        try:
            case(a.out / f"c{i}")
            print(f"GV09 genesis {name} PASS", flush=True)
        except Fail as e:
            failed = True
            print(f"GV09 genesis {name} FAIL: {str(e)[:900]}", flush=True)
    print("GV09 GENESIS " + ("FAIL" if failed or only else "OK"))
    sys.exit(1 if failed or only else 0)


if __name__ == "__main__":
    main()
