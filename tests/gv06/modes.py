#!/usr/bin/env python3
"""GV.06 check 4 (vault spec/items/GV.06.md, plan D3 section 4): the mode checks of model_node on
the default build (off, lite) and the gov-crypto build (off, signed). Each refused start must end
the process (exit != 0 within END seconds) with a line naming its cause:

  signed_on_default       default binary, MOIRAI_GOVERNANCE=signed, a signed genesis: "gov-crypto"
  lite_on_signed          gov-crypto binary, MOIRAI_GOVERNANCE=lite, a lite genesis: "gov-crypto"
  lite_genesis_on_signed  gov-crypto binary, signed, a lite genesis: MOIRAI_GOVERNANCE_GENESIS and signed
  signed_genesis_on_lite  default binary, lite, a signed genesis: MOIRAI_GOVERNANCE_GENESIS and lite
and the paired starts that show the refusals above are about the mode, not the rig:
  signed_starts           gov-crypto binary, signed, its signed genesis, MOIRAI_GOV_SEED=a and
                          REPLICA_ID its id: GET /api/governance answers mode signed, a an admin
  lite_starts             default binary, lite, its lite genesis: mode lite, a an admin

Genesis documents are gov_bootstrap --label gv06 --founder a of each build, written as the bare
genesis op (deterministic test seed, never a real key). Prints "GV06 modes <case> PASS" or
"... FAIL: <why>", then "GV06 MODES OK|FAIL"; exit 0 when all pass, 1 when one fails, 2 on a
set-up error. Run it in a network namespace with only loopback.
"""
import argparse, json, subprocess, sys, time
from pathlib import Path

sys.dont_write_bytecode = True  # tests/gv00 must gain no file
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "gv00"))
from http_diff import Fail, Proc, SetUp, http, until  # noqa: E402 (GV.00's helpers)

LOG_ID = "000000000000000000000000000047a6"
END = 15


def mint(tool, out, name):
    r = subprocess.run([str(tool), "--label", "gv06", "--founder", "a"], capture_output=True, text=True)
    if r.returncode != 0:
        raise SetUp(f"gov_bootstrap ({name}): {r.stderr[-300:]}")
    doc = json.loads(r.stdout)
    path = out / f"genesis-{name}.json"
    path.write_text(json.dumps(doc["genesis"]))
    return path, doc["founder"]


def env(mode, genesis, rid):
    e = {"REPLICA_ID": rid, "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID,
         "MOIRAI_TRANSPORT": "tcp", "HOSTNAME": "127.0.0.1", "MOIRAI_GOVERNANCE": mode,
         "MOIRAI_GOVERNANCE_GENESIS": str(genesis)}
    if mode == "signed":
        e["MOIRAI_GOV_SEED"] = "a"
    return e


def refused(node, folder, name, e, words):
    p = Proc(node, folder, name, e)
    deadline = time.monotonic() + END
    while p.child.poll() is None and time.monotonic() < deadline:
        time.sleep(0.05)
    if p.child.poll() is None:
        p.stop()
        raise Fail(f"still running after {END} s: {p.tail()[-300:]}")
    if p.child.returncode == 0:
        raise Fail("ended with exit 0")
    if not any(all(w in line for w in words) for line in p.log.read_text(errors="replace").splitlines()):
        raise Fail(f"exit {p.child.returncode} with no line holding {words}: {p.tail()[-400:]}")


def starts(node, folder, name, e, mode, admin):
    p = Proc(node, folder, name, e)
    try:
        port = p.http_port()
        until(lambda: http(port, "GET", "/api/health")[0] == 200 or None, f"{name} /api/health")
        v = http(port, "GET", "/api/governance")[2]
        roles = {m.get("id"): str(m.get("role")).lower() for m in v.get("members") or []} if isinstance(v, dict) else {}
        if not isinstance(v, dict) or v.get("mode") != mode or roles.get(admin) != "admin":
            raise Fail(f"GET /api/governance answered {str(v)[:300]}, not mode {mode} with {admin[:12]} an admin")
    except SetUp as e:
        raise Fail(str(e))
    finally:
        p.stop()


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--lite-node", "--lite-bootstrap", "--signed-node", "--signed-bootstrap"):
        ap.add_argument(flag, type=Path, required=True)
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    try:
        lite, lite_a = mint(args.lite_bootstrap, args.out, "lite")
        sig, sig_a = mint(args.signed_bootstrap, args.out, "signed")
    except (SetUp, ValueError, KeyError) as e:
        print(f"GV06 modes setup SETUP: {e}")
        sys.exit(2)
    cases = {
        "signed_on_default": lambda f: refused(args.lite_node, f, "node", env("signed", sig, sig_a), ["gov-crypto"]),
        "lite_on_signed": lambda f: refused(args.signed_node, f, "node", env("lite", lite, lite_a), ["gov-crypto"]),
        "lite_genesis_on_signed": lambda f: refused(args.signed_node, f, "node", env("signed", lite, sig_a),
                                                    ["MOIRAI_GOVERNANCE_GENESIS", "signed"]),
        "signed_genesis_on_lite": lambda f: refused(args.lite_node, f, "node", env("lite", sig, lite_a),
                                                    ["MOIRAI_GOVERNANCE_GENESIS", "lite"]),
        "signed_starts": lambda f: starts(args.signed_node, f, "node", env("signed", sig, sig_a), "signed", sig_a),
        "lite_starts": lambda f: starts(args.lite_node, f, "node", env("lite", lite, lite_a), "lite", lite_a),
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
        print(f"GV06 modes {name} {'PASS' if why is None else 'FAIL: ' + why[:600]}", flush=True)
        failed |= why is not None
    print("GV06 MODES " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
