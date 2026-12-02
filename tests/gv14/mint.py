#!/usr/bin/env python3
"""GV.14 checks on tools/gov-mint (vault spec/items/GV.14.md), the Detune line's command line
(moirai-detune archive/detune-integration-d300ea1, tools/gov-mint, whose dt21_mint oracle this re-points)
built on the model store:

  keygen        keygen --out F under umask 0: exit 0, F a regular file of mode 0600 holding 64 lowercase hex
                characters and at most one newline, stdout one line of 64 lowercase hex that is not the seed;
                a second file differs; no 16-character quarter of a seed on stdout or stderr; over an
                existing file: exit non-zero, the file unchanged
  starts        genesis of a keygen file: a signed model_node with MOIRAI_GOV_SEED_FILE that file (GV.12) and
                REPLICA_ID the id keygen printed, MOIRAI_GOVERNANCE_GENESIS gov-mint's file, serves heads
                [the hash gov-mint printed] and that id admin
  detune_hash   every operation of tests/gv14/ops.json (genesis, approve admin, member and observer, invite,
                revoke) minted again from the same seeds: the last stdout line is the Detune line's hash and
                the file is its operation byte for byte (keys in hex)
  bootstrap_hash  gov_bootstrap --mode signed --label gv14 --founder a --member b --admin c --observer d
                --revoke b --member e against gov-mint's genesis, approves and revoke on the same seeds and
                predecessors: each file equal to gov_bootstrap's operation (signature included), and each
                printed hash the one gov_bootstrap's next operation names as predecessor (the genesis's also
                beginning with its session)
  chain         chain of X1, O1, G, O3, X1, O2 files: one JSON array [G, O1, O2, O3, X1]
  refusals      a base64 --principal, a missing --principal, an --after file without heads, a seed file of 63
                characters and an unknown --role: exit non-zero, stderr non-empty, no --out file; no seed
                quarter in any output

Prints "GV14 mint <case> PASS" or "... FAIL: <why>", then "GV14 MINT OK|FAIL"; exit 0 when all pass, 1 when
one fails, 2 on a set-up error. Run it in a network namespace with only loopback.
"""
import argparse, base64, json, os, re, stat, subprocess, sys
from pathlib import Path

sys.dont_write_bytecode = True  # the earlier items' folders must gain no file
HERE = Path(__file__).resolve().parent
for d in ("gv00", "gv14"):
    sys.path.insert(0, str(HERE.parent / d))
from fixture import HASH, ID, OP, ROW, seed_hex, text  # noqa: E402
from http_diff import Fail, Proc, SetUp, http, until  # noqa: E402 (GV.00's helpers)

HEX64 = re.compile(r"[0-9a-f]{64}")
LOG_ID = "00000000000000000000000000004714"


def need(ok, why):
    if not ok:
        raise Fail(why)


def gov_mint(a, *argv, cwd):
    r = subprocess.run([str(a.mint), *map(str, argv)], cwd=cwd, capture_output=True, text=True, timeout=30)
    return r.returncode, r.stdout, r.stderr


def ok_mint(a, *argv, cwd):
    code, out, err = gov_mint(a, *argv, cwd=cwd)
    need(code == 0, f"gov-mint {argv[0]} exited {code}: {err[-300:]}")
    return out.strip().splitlines()[-1] if out.strip() else ""


def seeds(a, folder, words):
    folder.mkdir(parents=True, exist_ok=True)
    for w in words:
        (folder / f"{w}.seed").write_text(seed_hex(w) + "\n")
        os.chmod(folder / f"{w}.seed", 0o600)


def quarters(seed):
    return [seed[i:i + 16] for i in range(0, 64, 16)]


def decide(a, folder, name, verb, by, principal, role, heads):
    (folder / f"{name}.after.json").write_text(json.dumps({"heads": heads}))
    argv = [verb, "--founder", f"{by}.seed", "--principal", principal, "--after", f"{name}.after.json", "--out", f"{name}.json"]
    h = ok_mint(a, *argv, *(["--role", role] if role else []), cwd=folder)
    return h, (folder / f"{name}.json").read_text()


def keygen(a, f):
    f.mkdir(parents=True, exist_ok=True)
    seen = []
    old = os.umask(0)
    try:
        for name in ("k1", "k2"):
            code, out, err = gov_mint(a, "keygen", "--out", name, cwd=f)
            need(code == 0, f"keygen exited {code}: {err[-300:]}")
            st, body = os.lstat(f / name), (f / name).read_text()
            need(stat.S_ISREG(st.st_mode) and stat.S_IMODE(st.st_mode) == 0o600, f"{name} has mode {oct(st.st_mode)}")
            seed = body[:-1] if body.endswith("\n") else body
            need(HEX64.fullmatch(seed), f"{name} is not 64 lowercase hex and at most one newline ({len(body)} characters)")
            need(HEX64.fullmatch(out.strip()) and out.strip() != seed, "stdout is not one 64-hex id")
            need(not any(q in out + err for q in quarters(seed)), "a quarter of the seed is in the output")
            seen.append(seed)
    finally:
        os.umask(old)
    need(seen[0] != seen[1], "two keygens wrote one seed")
    code, _, err = gov_mint(a, "keygen", "--out", "k1", cwd=f)
    need(code != 0 and err and (f / "k1").read_text().strip() == seen[0], f"keygen over an existing file exited {code}")


def starts(a, f):
    f.mkdir(parents=True, exist_ok=True)
    rid = ok_mint(a, "keygen", "--out", "founder.seed", cwd=f)
    head = ok_mint(a, "genesis", "--founder", "founder.seed", "--label", "gv14", "--out", "genesis.json", cwd=f)
    p = Proc(a.node, f, "node", {"REPLICA_ID": rid, "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID,
                                 "MOIRAI_TRANSPORT": "tcp", "HOSTNAME": "127.0.0.1", "MOIRAI_GOVERNANCE": "signed",
                                 "MOIRAI_GOVERNANCE_GENESIS": str(f / "genesis.json"), "MOIRAI_GOV_SEED_FILE": str(f / "founder.seed")})
    try:
        port = p.http_port()
        until(lambda: http(port, "GET", "/api/health")[0] == 200 or None, "/api/health")
        v = http(port, "GET", "/api/governance")[2]
        got = {m["id"]: str(m["role"]).lower() for m in v["members"]}
        need(v["heads"] == [head] and got == {rid: "admin"}, f"the node serves heads {v['heads']}, members {got}; minted {head}, {rid}")
    except SetUp as e:
        raise Fail(str(e))
    finally:
        p.stop()


def detune_hash(a, f):
    seeds(a, f, sorted({r["by"] for r in ROW.values()}))
    why = []
    for n, r in ROW.items():
        if r["verb"] == "genesis":
            h = ok_mint(a, "genesis", "--founder", f"{r['by']}.seed", "--label", r["label"], "--out", f"{n}.json", cwd=f)
            got = (f / f"{n}.json").read_text()
        else:
            h, got = decide(a, f, n, r["verb"], r["by"], ID[r["principal"]], r.get("role"), [HASH[x] for x in r["after"]])
        if h != HASH[n] or got.rstrip("\n") != text(OP[n]):
            why.append(f"{n}: printed {h[:16]} for {HASH[n][:16]}, file {'equal' if got.rstrip() == text(OP[n]) else got[:200]}")
    need(not why, "; ".join(why))


def bootstrap_hash(a, f):
    seeds(a, f, "a")
    r = subprocess.run([str(a.bootstrap), "--mode", "signed", "--label", "gv14", "--founder", "a", "--member", "b", "--admin", "c",
                        "--observer", "d", "--revoke", "b", "--member", "e"], capture_output=True, text=True)
    if r.returncode != 0:
        raise SetUp(f"gov_bootstrap: {r.stderr[-300:]}")
    doc, why = json.loads(r.stdout), []
    h = ok_mint(a, "genesis", "--founder", "a.seed", "--label", "gv14", "--out", "genesis.json", cwd=f)
    if json.loads((f / "genesis.json").read_text()) != doc["genesis"] or not h.startswith(doc["session"]):
        why.append(f"genesis {h[:16]} is not gov_bootstrap's {doc['session']}")
    for i, (verb, word, role) in enumerate([("approve", "b", "member"), ("approve", "c", "admin"), ("approve", "d", "observer"),
                                            ("revoke", "b", None), ("approve", "e", "member")]):
        named = [base64.b64decode(x).hex() for x in doc["ops"][i]["predecessors"]]
        if named != [h]:
            why.append(f"gov_bootstrap's op {i} names {named[0][:16]}, gov-mint printed {h[:16]}")
        h, got = decide(a, f, f"op{i}", verb, "a", ID[word], role, named)
        if json.loads(got) != doc["ops"][i]:
            why.append(f"op {i} {verb} {word}: {got[:200]}")
    need(not why, "; ".join(why))


def chain(a, f):
    f.mkdir(parents=True, exist_ok=True)
    for n in ("G", "O1", "O2", "O3", "X1"):
        (f / f"{n}.json").write_text(text(OP[n]))
    code, out, err = gov_mint(a, "chain", *(f"{n}.json" for n in ("X1", "O1", "G", "O3", "X1", "O2")), cwd=f)
    need(code == 0, f"chain exited {code}: {err[-300:]}")
    need(json.loads(out) == [OP[n] for n in ("G", "O1", "O2", "O3", "X1")], f"chain printed {out[:300]}")


def refusals(a, f):
    seeds(a, f, "a")
    (f / "short.seed").write_text(seed_hex("a")[:63])
    (f / "after.json").write_text(json.dumps({"heads": [HASH["G"]]}))
    (f / "noheads.json").write_text("{}")
    base = {"--founder": "a.seed", "--principal": ID["b"], "--role": "member", "--after": "after.json"}
    why = []
    for label, change in (("base64 principal", {"--principal": base64.b64encode(bytes.fromhex(ID["b"])).decode()}),
                          ("no principal", {"--principal": None}), ("no heads", {"--after": "noheads.json"}),
                          ("short seed", {"--founder": "short.seed"}), ("unknown role", {"--role": "owner"})):
        argv = [x for k, v in {**base, **change}.items() if v is not None for x in (k, v)]
        code, out, err = gov_mint(a, "approve", *argv, "--out", "o.json", cwd=f)
        if code == 0 or not err.strip() or (f / "o.json").exists() or any(q in out + err for q in quarters(seed_hex("a"))[:3]):
            why.append(f"{label}: exit {code}, out file {(f / 'o.json').exists()}, stderr {len(err)} characters")
    need(not why, "; ".join(why))


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--bootstrap", "--mint"):
        ap.add_argument(flag, type=Path, required=True)
    a = ap.parse_args()
    a.mint = a.mint.resolve()
    failed = False
    for case in (keygen, starts, detune_hash, bootstrap_hash, chain, refusals):
        why = None
        try:
            case(a, a.out / case.__name__)
        except SetUp as e:
            print(f"GV14 mint {case.__name__} SETUP: {e}")
            sys.exit(2)
        except Fail as e:
            why = str(e)
        except (OSError, KeyError, AttributeError, ValueError, TypeError, IndexError, subprocess.SubprocessError) as e:
            why = f"{type(e).__name__}: {e}"
        print(f"GV14 mint {case.__name__} {'PASS' if why is None else 'FAIL: ' + why[:700]}", flush=True)
        failed |= why is not None
    print("GV14 MINT " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
