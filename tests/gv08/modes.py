#!/usr/bin/env python3
"""GV.08 check 4 (vault spec/items/GV.08.md): the one default model_node in each mode, chosen at
runtime by MOIRAI_GOVERNANCE. Genesis documents are the bare genesis op of the one default
gov_bootstrap: "--label gv08 --founder a" (lite) and "--mode signed --label gv08 --founder a"
(signed; deterministic test seed, never a real key). A refused start ends the process (exit != 0
within GV.06's END seconds) with a line holding every listed word (GV.06's refused(), imported):

  off_starts               MOIRAI_GOVERNANCE unset, MOIRAI_GOV_SEED=a set: /api/health 200 and
                           GET /api/governance 404 (governance off, a stray seed ignored)
  off_genesis              MOIRAI_GOVERNANCE=off with a lite genesis: MOIRAI_GOVERNANCE_GENESIS
  unknown_mode             MOIRAI_GOVERNANCE=strict: MOIRAI_GOVERNANCE, strict
  lite_starts              lite, its lite genesis, REPLICA_ID a: mode lite, a an admin
  lite_with_seed           the same with MOIRAI_GOV_SEED=a: still mode lite, a (not a key id) an admin
  signed_starts            signed, its signed genesis, MOIRAI_GOV_SEED=a, REPLICA_ID a's key id:
                           mode signed, that id an admin
  signed_genesis_on_lite   lite with the signed genesis: MOIRAI_GOVERNANCE_GENESIS, lite
  lite_genesis_on_signed   signed with the lite genesis: MOIRAI_GOVERNANCE_GENESIS, signed
  signed_no_seed           signed, its genesis, MOIRAI_GOV_SEED unset: MOIRAI_GOV_SEED
  signed_empty_seed        the same with MOIRAI_GOV_SEED empty: MOIRAI_GOV_SEED
  signed_wrong_id          signed, seed a, REPLICA_ID a (not its key id): REPLICA_ID
  lite_genesis_on_signed_no_seed
                           GV.02's signed_without_gov_crypto configuration (signed, the lite
                           genesis, REPLICA_ID a, MOIRAI_GOV_SEED unset), retired there by the
                           round 2 ruling: MOIRAI_GOVERNANCE_GENESIS, signed

Prints "GV08 modes <case> PASS" or "... FAIL: <why>", then "GV08 MODES OK|FAIL"; exit 0 when all
pass, 1 when one fails, 2 on a set-up error. Run it in a network namespace with only loopback.
"""
import argparse, importlib.util, json, subprocess, sys
from pathlib import Path

sys.dont_write_bytecode = True  # tests/gv00 and tests/gv06 must gain no file
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "gv00"))
from http_diff import Fail, Proc, SetUp, http, until  # noqa: E402 (GV.00's helpers)
_spec = importlib.util.spec_from_file_location("gv06_modes", HERE.parent / "gv06" / "modes.py")
gv06 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gv06)  # GV.06's refused() and starts(), their text unchanged

LOG_ID = gv06.LOG_ID


def mint(tool, out, mode):
    cmd = [str(tool)] + (["--mode", "signed"] if mode == "signed" else []) + ["--label", "gv08", "--founder", "a"]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        raise Fail(f"{' '.join(cmd[1:])} exited {r.returncode}: {r.stderr[-300:]}")
    doc = json.loads(r.stdout)
    path = out / ("g1.json" if mode == "lite" else "g2.json")  # names that hold no mode word
    path.write_text(json.dumps(doc["genesis"]))
    return path, doc["founder"]


def env(mode, genesis, rid, seed="a"):
    e = {"REPLICA_ID": rid, "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID,
         "MOIRAI_TRANSPORT": "tcp", "HOSTNAME": "127.0.0.1"}
    if mode is not None:
        e["MOIRAI_GOVERNANCE"] = mode
    if genesis is not None:
        e["MOIRAI_GOVERNANCE_GENESIS"] = str(genesis)
    if seed is not None:
        e["MOIRAI_GOV_SEED"] = seed
    return e


def off_starts(node, folder):
    p = Proc(node, folder, "node", env(None, None, "a"))
    try:
        port = p.http_port()
        until(lambda: http(port, "GET", "/api/health")[0] == 200 or None, "/api/health")
        status = http(port, "GET", "/api/governance")[0]
        if status != 404:
            raise Fail(f"GET /api/governance answered {status}, not 404")
    except SetUp as e:
        raise Fail(str(e))
    finally:
        p.stop()


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--bootstrap"):
        ap.add_argument(flag, type=Path, required=True)
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    n, minted = args.node, {}
    for mode in ("lite", "signed"):
        try:
            minted[mode] = mint(args.bootstrap, args.out, mode)
        except Fail as e:
            minted[mode] = e
        except (ValueError, KeyError) as e:
            print(f"GV08 modes setup SETUP: gov_bootstrap {mode}: {e}")
            sys.exit(2)

    def g(mode):
        if isinstance(minted[mode], Fail):
            raise minted[mode]
        return minted[mode]
    cases = {
        "off_starts": lambda f: off_starts(n, f),
        "off_genesis": lambda f: gv06.refused(n, f, "node", env("off", g("lite")[0], "a", None), ["MOIRAI_GOVERNANCE_GENESIS"]),
        "unknown_mode": lambda f: gv06.refused(n, f, "node", env("strict", None, "a", None), ["MOIRAI_GOVERNANCE", "strict"]),
        "lite_starts": lambda f: gv06.starts(n, f, "node", env("lite", g("lite")[0], "a", None), "lite", "a"),
        "lite_with_seed": lambda f: gv06.starts(n, f, "node", env("lite", g("lite")[0], "a"), "lite", "a"),
        "signed_starts": lambda f: gv06.starts(n, f, "node", env("signed", g("signed")[0], g("signed")[1]), "signed", g("signed")[1]),
        "signed_genesis_on_lite": lambda f: gv06.refused(n, f, "node", env("lite", g("signed")[0], "a", None), ["MOIRAI_GOVERNANCE_GENESIS", "lite"]),
        "lite_genesis_on_signed": lambda f: gv06.refused(n, f, "node", env("signed", g("lite")[0], g("signed")[1]), ["MOIRAI_GOVERNANCE_GENESIS", "signed"]),
        "signed_no_seed": lambda f: gv06.refused(n, f, "node", env("signed", g("signed")[0], g("signed")[1], None), ["MOIRAI_GOV_SEED"]),
        "signed_empty_seed": lambda f: gv06.refused(n, f, "node", env("signed", g("signed")[0], g("signed")[1], ""), ["MOIRAI_GOV_SEED"]),
        "signed_wrong_id": lambda f: gv06.refused(n, f, "node", env("signed", g("signed")[0], "a"), ["REPLICA_ID"]),
        "lite_genesis_on_signed_no_seed": lambda f: gv06.refused(n, f, "node", env("signed", g("lite")[0], "a", None), ["MOIRAI_GOVERNANCE_GENESIS", "signed"]),
    }
    failed = False
    for name, case in cases.items():
        why = None
        try:
            case(args.out / name)
        except Fail as e:
            why = str(e)
        except (OSError, KeyError, AttributeError, ValueError, TypeError) as e:
            why = f"{type(e).__name__}: {e}"
        print(f"GV08 modes {name} {'PASS' if why is None else 'FAIL: ' + why[:600]}", flush=True)
        failed |= why is not None
    print("GV08 MODES " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
