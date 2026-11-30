#!/usr/bin/env python3
"""GV.08 check 5 (vault spec/items/GV.08.md): fail closed at runtime, read on the wire. Two nodes of
the one default model_node, a and b, on TCP; b dials a through a line proxy (TCP frames are one JSON
object per line), so every frame between them crosses it. a has no PEERS, b has PEERS a@proxy.
Genesis: gov_bootstrap [--mode signed] --label gv08 --founder a --member b (deterministic test
seeds, never a real key), the whole minted document as MOIRAI_GOVERNANCE_GENESIS. a creates one
json model M, b joins it, a and b each put one key from tests/gv00/model-ops.json. Cases:

  signed_emits_signed   mode signed on both; every model cut (an object with "gref") and every
                        G op (an object with "author" and "op") crossing either way, outside a
                        state transfer frame, has a non-empty string "signature"; at least one
                        cut each way.
  signed_refuses_unsigned_model
                        the proxy sets "signature" to null in every model cut b sends; b puts a
                        third key; within LIMIT a's GET /api/governance shows a "refused"
                        decision with origin b's id and a cause holding "signature", and 3 s
                        later a's state still lacks that key while b's has it.
  signed_refuses_unsigned_g
                        the proxy drops the "signature" key of every G op a sends; a admits c;
                        once a lists c, b does not list c 5 s later (at least one stripped G op
                        forwarded).
  lite_emits_unsigned   mode lite on both, each with MOIRAI_GOV_SEED set (a stray seed changes
                        nothing in lite); no cut and no G op crossing carries a non-null
                        "signature"; at least one cut each way.
  lite_refuses_signed_g the proxy adds a "signature" (copied from a signed G op of the signed
                        half, public material) to every G op a sends; a admits c; once a lists
                        c, b does not list c 5 s later (at least one forwarded). Lite never
                        takes a signed op into its fold (the lite codec's refusal,
                        moirai-governance/src/wire.rs).

Prints "GV08 fail_closed <case> PASS" or "... FAIL: <why>", then "GV08 FAIL_CLOSED OK|FAIL";
exit 0 when all pass, 1 when one fails, 2 on a set-up error. --only signed|lite runs one half (the
spec's calibration). Run it in a network namespace with only loopback.
"""
import argparse, json, socket, subprocess, sys, threading, time
from pathlib import Path

sys.dont_write_bytecode = True  # tests/gv00 must gain no file
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "gv00"))
from http_diff import LIMIT, Fail, Proc, SetUp, http, until  # noqa: E402 (GV.00's helpers)

LOG_ID = "000000000000000000000000000047a8"
SIGNED = ["signed_emits_signed", "signed_refuses_unsigned_model", "signed_refuses_unsigned_g"]
LITE = ["lite_emits_unsigned", "lite_refuses_signed_g"]
STOLEN = []  # a signed G op's signature, from the signed half


class Proxy:
    """b's one dial to a, line by line. rule(direction, kind, obj) may rewrite an object in place."""

    def __init__(self, port, folder):
        self.port, self.rule, self.lock = port, None, threading.Lock()
        self.seen = []  # (direction, kind, signature or None, rewritten)
        self.cap = open(folder / "frames.jsonl", "w")
        self.lst = socket.socket()
        self.lst.bind(("127.0.0.1", 0))
        self.lst.listen(8)
        self.listen = self.lst.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                c, _ = self.lst.accept()
                s = socket.create_connection(("127.0.0.1", self.port))
            except OSError:
                return
            threading.Thread(target=self.pump, args=(c, s, "b2a"), daemon=True).start()
            threading.Thread(target=self.pump, args=(s, c, "a2b"), daemon=True).start()

    def walk(self, direction, frame, v, hits):
        if isinstance(v, dict):
            kind = "cut" if "gref" in v else "g" if "author" in v and "op" in v else None
            if kind:
                changed = bool(self.rule and self.rule(direction, kind, v))
                hits.append((direction, kind, v.get("signature"), changed, frame))
            for x in v.values():
                self.walk(direction, frame, x, hits)
        elif isinstance(v, list):
            for x in v:
                self.walk(direction, frame, x, hits)

    def pump(self, src, dst, direction):
        buf = b""
        while True:
            try:
                data = src.recv(65536)
            except OSError:
                data = b""
            if not data:
                for s in (src, dst):
                    try:
                        s.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                return
            buf += data
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                hits = []
                try:
                    v = json.loads(line)
                    with self.lock:
                        self.walk(direction, v.get("type") if isinstance(v, dict) else None, v, hits)
                    if any(h[3] for h in hits):
                        line = json.dumps(v, separators=(",", ":")).encode()
                except ValueError:
                    pass
                with self.lock:
                    self.seen.extend(hits)
                    self.cap.write(json.dumps({"dir": direction, "objects": [[h[1], h[2] is not None, h[3], h[4]] for h in hits]}) + "\n")
                try:
                    dst.sendall(line + b"\n")
                except OSError:
                    return

    def close(self):
        self.lst.close()
        self.cap.close()


def mint(tool, mode, folder, *more):
    cmd = [str(tool)] + (["--mode", "signed"] if mode == "signed" else []) + ["--label", "gv08", *more]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        raise Fail(f"{' '.join(cmd[1:])} exited {r.returncode}: {r.stderr[-300:]}")
    return json.loads(r.stdout)


class Pair:
    def __init__(self, args, mode, folder):
        self.args, self.mode, self.folder, self.procs, self.proxy = args, mode, folder, [], None
        folder.mkdir(parents=True, exist_ok=True)
        doc = mint(args.bootstrap, mode, folder, "--founder", "a", "--member", "b")
        self.id = {"a": doc["founder"], **{r["seed"]: r["id"] for r in doc["members"]}}
        self.id["c"] = mint(args.bootstrap, mode, folder, "--founder", "c")["founder"]
        want = 64 if mode == "signed" else 1
        if sorted(self.id) != ["a", "b", "c"] or any(len(v) != want for v in self.id.values()):
            raise Fail(f"gov_bootstrap {mode} minted ids {self.id}")
        self.genesis = folder / "g.json"
        self.genesis.write_text(json.dumps({"genesis": doc["genesis"], "ops": doc["ops"]}))
        self.ops = json.loads(args.ops.read_text())

    def start(self, nid, extra):
        env = {"REPLICA_ID": self.id[nid], "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID,
               "MOIRAI_TRANSPORT": "tcp", "HOSTNAME": "127.0.0.1", "RECONCILE_SECS": "1", "METAMODEL_DIR": str(self.args.mm),
               "MOIRAI_GOVERNANCE": self.mode, "MOIRAI_GOVERNANCE_GENESIS": str(self.genesis), "MOIRAI_GOV_SEED": nid, **extra}
        p = Proc(self.args.node, self.folder, nid, env)
        self.procs.append(p)
        p.nid = nid
        try:
            p.port = p.http_port()
            until(lambda: http(p.port, "GET", "/api/health")[0] == 200 or None, f"{nid} /api/health")
        except SetUp as e:
            raise Fail(f"{nid} did not start under {self.mode}: {str(e)[-500:]}")
        return p

    def up(self):
        self.a = self.start("a", {})
        self.proxy = Proxy(int(json.loads(self.a.ports.read_text())["listen_port"]), self.folder)
        self.b = self.start("b", {"PEERS": f"{self.id['a']}:127.0.0.1:{self.proxy.listen}"})
        for n in (self.a, self.b):
            v = self.gov(n)
            if v.get("mode") != self.mode:
                raise Fail(f"{n.nid} GET /api/governance answered mode {v.get('mode')!r}, not {self.mode}")
        s, _, v = http(self.a.port, "POST", "/api/models", {"metamodel_id": self.ops["digest"]})
        if not 200 <= s < 300:
            raise Fail(f"a POST /api/models answered {s}: {str(v)[:200]}")
        self.model = v["model_id"]
        until(lambda: 200 <= http(self.b.port, "POST", "/api/models", {"model_id": self.model, "metamodel_id": self.ops["digest"]})[0] < 300 or None,
              "b could not join M")
        self.keys = list(self.ops["ops"])
        self.put(self.a, self.keys[0])
        self.converge([self.keys[0]])
        self.put(self.b, self.keys[1])
        self.converge(self.keys[:2])

    def put(self, n, key):
        def ok():
            s, _, v = http(n.port, "POST", f"/api/model/{self.model}/op", self.ops["ops"][key])
            return (s == 200 and isinstance(v, dict) and v.get("success") is True) or None
        until(ok, f"{n.nid} could not put {key}")

    def state(self, n):
        s, _, v = http(n.port, "GET", f"/api/model/{self.model}/state")
        return sorted(v) if s == 200 and isinstance(v, dict) else []

    def converge(self, want):
        try:
            until(lambda: all(self.state(n) == sorted(want) for n in (self.a, self.b)) or None, f"not converged on {want}")
        except Fail as e:
            raise Fail(f"{e}: a {self.state(self.a)}, b {self.state(self.b)}")

    def gov(self, n):
        s, _, v = http(n.port, "GET", "/api/governance")
        if s != 200 or not isinstance(v, dict):
            raise Fail(f"{n.nid} GET /api/governance answered {s}: {str(v)[:200]}")
        return v

    def lists_c(self, n):
        return any(m.get("id") == self.id["c"] for m in self.gov(n).get("members") or [])

    def admit_c_unseen(self, why):
        s, _, v = http(self.a.port, "POST", "/api/governance/admit", {"principal": self.id["c"], "role": "member"})
        if s != 200 or not isinstance(v, dict) or v.get("success") is not True:
            raise Fail(f"a admit c answered {s}: {str(v)[:200]}")
        until(lambda: self.lists_c(self.a) or None, "a does not list c after its own admit")
        time.sleep(5)
        if not any(h[1] == "g" and h[0] == "a2b" and h[3] for h in self.proxy.seen):
            raise Fail("the proxy forwarded no rewritten G op from a")
        if self.lists_c(self.b):
            raise Fail(f"b lists c: it took a G op {why}")

    def stop(self):
        for p in reversed(self.procs):
            p.stop()
        if self.proxy:
            self.proxy.close()


def emitted(pair, signed):
    with pair.proxy.lock:  # a state transfer carries state, not ops (GV.06's "not claimed")
        seen = [h for h in pair.proxy.seen if "State" not in str(h[4])]
    for d in ("a2b", "b2a"):
        if not any(h[0] == d and h[1] == "cut" for h in seen):
            raise Fail(f"no model cut crossed {d}")
    if signed:
        bad = [h[:2] for h in seen if not (isinstance(h[2], str) and h[2])]
    else:
        bad = [h[:2] for h in seen if h[2] is not None]
    if bad:
        raise Fail(f"{len(bad)} of {len(seen)} objects {'without' if signed else 'with'} a signature, first {bad[:3]}")
    if signed:
        STOLEN[:] = [h[2] for h in seen if h[1] == "g"][:1] or [h[2] for h in seen][:1]


def signed_half(args, out, report):
    pair = None
    try:
        pair = Pair(args, "signed", out / "signed")
        pair.up()
    except Fail as e:
        for case in SIGNED:
            report(case, str(e))
        if pair:
            pair.stop()
        return
    try:
        for case in SIGNED:
            why = None
            try:
                if case == "signed_emits_signed":
                    emitted(pair, True)
                elif case == "signed_refuses_unsigned_model":
                    pair.proxy.rule = lambda d, kind, v: d == "b2a" and kind == "cut" and (v.__setitem__("signature", None) or True)
                    key = pair.keys[2]
                    pair.put(pair.b, key)
                    until(lambda: key in pair.state(pair.b) or None, f"b does not hold its own {key}")

                    def refused():
                        return [x for x in pair.gov(pair.a).get("decisions") or [] if x.get("decision") == "refused"
                                and x.get("origin") == pair.id["b"] and "signature" in str(x.get("cause"))] or None
                    try:
                        until(refused, "a shows no refused decision naming a signature for b's unsigned op")
                    except Fail as e:
                        raise Fail(f"{e}; a's decisions {str(pair.gov(pair.a).get('decisions'))[:300]}")
                    time.sleep(3)
                    if key in pair.state(pair.a):
                        raise Fail(f"a delivered b's unsigned {key}")
                    pair.proxy.rule = None
                elif case == "signed_refuses_unsigned_g":
                    pair.proxy.rule = lambda d, kind, v: d == "a2b" and kind == "g" and v.pop("signature", None) is not None
                    pair.admit_c_unseen("without a signature")
            except Fail as e:
                why = str(e)
            report(case, why)
    finally:
        pair.stop()


def lite_half(args, out, report):
    pair = None
    try:
        pair = Pair(args, "lite", out / "lite")
        pair.up()
    except Fail as e:
        for case in LITE:
            report(case, str(e))
        if pair:
            pair.stop()
        return
    try:
        for case in LITE:
            why = None
            try:
                if case == "lite_emits_unsigned":
                    emitted(pair, False)
                else:
                    sig = STOLEN[0] if STOLEN else "dd8pfAAgnAszxFmkQun18iNv512P8/fYd4fa40YRIHLJZa/7lsqD0TshDJfnolAP59PpJjsE8QEcpjenHqRI5Q=="
                    pair.proxy.rule = lambda d, kind, v: d == "a2b" and kind == "g" and (v.__setitem__("signature", sig) or True)
                    pair.admit_c_unseen("carrying a signature")
            except Fail as e:
                why = str(e)
            report(case, why)
    finally:
        pair.stop()


def main():
    ap = argparse.ArgumentParser()
    for flag in ("--out", "--node", "--bootstrap", "--mm", "--ops"):
        ap.add_argument(flag, type=Path, required=True)
    ap.add_argument("--only", choices=["signed", "lite"])
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    failed = []

    def report(case, why):
        print(f"GV08 fail_closed {case} {'PASS' if why is None else 'FAIL: ' + why[:700]}", flush=True)
        if why is not None:
            failed.append(case)
    try:
        if args.only != "lite":
            signed_half(args, args.out, report)
        if args.only != "signed":
            lite_half(args, args.out, report)
    except SetUp as e:
        print(f"GV08 fail_closed setup SETUP: {e}")
        sys.exit(2)
    print("GV08 FAIL_CLOSED " + ("FAIL" if failed else "OK"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
