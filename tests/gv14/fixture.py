"""GV.14's fixture (vault spec/items/GV.14.md): tests/gv14/ops.json, governance operations minted by the
Detune line's gov-mint (moirai-detune 2384629, binary sha256 6076e3bc...) from the test phrases a to j and z
(seed = sha256 of the domain and the phrase, as MOIRAI_GOV_SEED derives it; nobody's keys), each with the hash
that tool printed and its operation, key fields rewritten from base64 to the 64-hex id (GV.09's one form; the
signature does not cover the JSON). Its G and O1 are DT.168's genesis and approve, tests/gv09's."""
import hashlib, json
from pathlib import Path

DOC = json.loads((Path(__file__).resolve().parent / "ops.json").read_text())
ID = DOC["ids"]
ROW = {r["name"]: r for r in DOC["ops"]}
OP = {n: r["op"] for n, r in ROW.items()}
HASH = {n: r["hash"] for n, r in ROW.items()}


def text(op):
    """An operation as gov-mint writes it: serde_json's compact text, fields in declaration order."""
    return json.dumps(op, separators=(",", ":"))


def seed_hex(phrase):
    return hashlib.sha256(b"moirai/governance/v1/seed\0" + phrase.encode()).hexdigest()


def canonical(names):
    """The export's order: predecessors first, the ready operation with the lowest hash next."""
    after = {n: [p for p in ROW[n].get("after", []) if p in names] for n in names}
    order = []
    while len(order) < len(names):
        order.append(min((n for n in names if n not in order and all(p in order for p in after[n])), key=HASH.get))
    return order


def export_body(names):
    return ('{"ops":[' + ",".join(text(OP[n]) for n in canonical(names)) + "]}").encode()
