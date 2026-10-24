#!/usr/bin/env python3
"""NW.20, P7 (vault spec/items/NW.20.md, section 7): DT.25b's harness (dt25b_harness.py at
ledgera-detune c044cbe, unchanged) run in its --network none container with NW.20's instruments
beside it, in the harness's own process, so its `cleanup` criterion (no process left but itself)
still means what it meant.

    entry.py --arm L|R|IPLUS --nw20-bin DIR --nw20-out DIR [--witness probe|record] -- <dt25b_harness.py arguments>

Instruments, all reading the kernel and /proc from outside the processes under test:
  - the socket sampler (a thread): every SAMPLE_S, every TCP socket of the namespace
    (/proc/net/tcp, tcp6) and every UDP socket (udp, udp6) joined to its owning process through
    /proc/<pid>/fd; each established connection between two processes of the container is
    recorded once per distinct pair of endpoints, with both owners' classes.
  - the witness (a thread): every model_node process the harness starts is found in /proc, its
    PORTS_FILE read, and NW.16a's probe (nw16a_witness_probe, a raw Zenoh session, scouting off)
    started at its reported port; the probe's line is its witness (watch.py's method).
  - arm R: Topology.start_model_nodes is replaced by NW.20's: a moirai-router built at the
    candidate's HEAD, LISTEN_PORT=0 with PORTS_FILE, then dt-alice, dt-bob and dt-jo as DT.25b
    starts them but with PEERS empty and ZENOH_ROUTER=tcp/127.0.0.1:<the router's port>; the
    rest of the method (health, mesh, digest checks) is DT.25b's own.
  - arm IPLUS: right after the harness's setup_network (lo with MULTICAST and 10.77.0.1/32),
    nw20_iplus (a router-mode Zenoh session of the candidate's Zenoh on Zenoh's defaults) is
    started as the harness's user and runs until the harness's last check.
Before the harness's `leftovers()` check, the probes and nw20_iplus still running are stopped
(they are NW.20's instruments, not the harness's subjects); every other process is the harness's.

Classes: moirai (model_node, moirai-router), iplus, ledgera (detune_webgui_node_runner,
detune_node_runner, detune_testnet_maker, dt25b_tool, the gateway's python), instrument (the
probes), harness (this process), other.

Forbidden (counted per arm): an established TCP connection between a moirai process and a
ledgera or iplus process, except a ledgera process connected to a model_node's HTTP port when
that process's DETUNE_JSON_CRDT_NODE names exactly that port on 127.0.0.1 (the registered
app-to-paired-replica HTTP, note 44 finding 2); a UDP socket on port 7446 held by a moirai
process. Unowned: an established socket on a moirai process's port whose owner is not found in
any fd table, or a connection between a moirai process and one of class other: counted apart,
and any makes the arm inconclusive. One exception, found by the baseline at Pp: an unowned socket whose
Moirai end is a model_node's HTTP port (the port its HTTP_PORT or its ports file names) is an HTTP request
that opened or closed between the sampler's reads (the app's client opens one connection per request): it is
classed http-unowned and recorded, since an HTTP listener cannot carry a Zenoh session. Owners are read
before each table and read again once for any established socket still unowned.

Writes <nw20-out>/pairs.jsonl, udp.jsonl, witness.jsonl, isolation.json (counts, the first I+
link and its delay); exits with the harness's code.
"""
import argparse
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time

SAMPLE_S = 0.2
LEDGERA = ("detune_webgui_node_runner", "detune_node_runner", "detune_testnet_maker", "dt25b_tool")
STATE_EST, STATE_LISTEN = "01", "0A"


def read(path, binary=False):
    try:
        with open(path, "rb" if binary else "r") as f:
            return f.read()
    except OSError:
        return None


def environ(pid):
    raw = read(f"/proc/{pid}/environ", binary=True) or b""
    env = {}
    for item in raw.split(b"\0"):
        if b"=" in item:
            k, v = item.split(b"=", 1)
            env[k.decode(errors="replace")] = v.decode(errors="replace")
    return env


def exe_base(pid):
    try:
        return os.path.basename(os.readlink(f"/proc/{pid}/exe")).replace(" (deleted)", "")
    except OSError:
        return ""


def cmdline(pid):
    return (read(f"/proc/{pid}/cmdline", binary=True) or b"").replace(b"\0", b" ").decode(errors="replace").strip()


def hex_addr(h):
    ip, port = h.rsplit(":", 1)
    if len(ip) == 32:
        if ip[:24] in ("0000000000000000FFFF0000", "00000000000000000000000000000000") and ip[24:] != "00000000":
            b = bytes.fromhex(ip[24:])[::-1]
            ip = ".".join(str(x) for x in b)
        else:
            words = [ip[i:i + 8] for i in range(0, 32, 8)]
            ip = ":".join(bytes.fromhex(w)[::-1].hex() for w in words)
    else:
        ip = ".".join(str(x) for x in bytes.fromhex(ip)[::-1])
    return ip, int(port, 16)


def sockets(kind):
    out = []
    for table in (f"/proc/net/{kind}", f"/proc/net/{kind}6"):
        for line in (read(table) or "").splitlines()[1:]:
            f = line.split()
            if len(f) < 10:
                continue
            out.append({"local": hex_addr(f[1]), "remote": hex_addr(f[2]), "state": f[3], "inode": f[9]})
    return out


class Owners:
    """inode -> (pid, class, name), read from every /proc/<pid>/fd."""

    def __init__(self, me):
        self.me = me
        self.info = {}

    def classify(self, pid):
        if pid == self.me:
            return "harness", "harness"
        base = exe_base(pid)
        cmd = cmdline(pid)
        if base == "model_node":
            return "moirai", "model_node"
        if base == "moirai-router":
            return "moirai", "moirai-router"
        if base.startswith("nw20_iplus"):
            return "iplus", "nw20_iplus"
        if base.startswith("nw16a_witness_probe"):
            return "instrument", "probe"
        for name in LEDGERA:
            if base.startswith(name):
                return "ledgera", base
        if "app_detune_webgui/app.py" in cmd:
            return "ledgera", "gateway"
        return "other", base or cmd[:40]

    def scan(self):
        owners = {}
        for d in os.listdir("/proc"):
            if not d.isdigit():
                continue
            pid = int(d)
            try:
                fds = os.listdir(f"/proc/{pid}/fd")
            except OSError:
                continue
            cls = None
            for fd in fds:
                try:
                    t = os.readlink(f"/proc/{pid}/fd/{fd}")
                except OSError:
                    continue
                if t.startswith("socket:["):
                    if cls is None:
                        cls = self.classify(pid)
                    owners[t[8:-1]] = (pid, cls[0], cls[1])
        return owners


class Sampler(threading.Thread):
    def __init__(self, out, me):
        super().__init__(daemon=True)
        self.out, self.owners = out, Owners(me)
        self.stop_flag = False
        self.pairs = {}
        self.udp = {}
        self.samples = 0
        self.t0 = time.time()
        self.envs = {}
        self.first_ledgera = None

    def env(self, pid):
        if pid not in self.envs:
            self.envs[pid] = environ(pid)
        return self.envs[pid]

    def http_port_of(self, pid):
        env = self.env(pid)
        port = env.get("HTTP_PORT", "0")
        if port not in ("", "0"):
            return int(port)
        try:
            return int(json.loads(read(env.get("PORTS_FILE", "")) or "{}").get("http_port") or 0)
        except (ValueError, TypeError):
            return 0

    def judge(self, a, b, a_local):
        """a: the moirai side (pid, class, name), b: the other; a_local: a's local endpoint."""
        if b[1] == "ledgera" and a[2] == "model_node":
            node = self.env(b[0]).get("DETUNE_JSON_CRDT_NODE", "")
            hp = self.http_port_of(a[0])
            if hp and a_local[1] == hp and node == f"http://127.0.0.1:{hp}":
                return "allowed-paired-http"
        if b[1] in ("ledgera", "iplus"):
            return "forbidden"
        if b[1] == "other":
            return "unclassified"
        return "allowed"

    def sample(self):
        owners = self.owners.scan()
        now = round(time.time() - self.t0, 3)
        if self.first_ledgera is None and any(o[1] == "ledgera" and o[2] != "gateway" for o in owners.values()):
            self.first_ledgera = now
        tcp = sockets("tcp")
        by_local = {}
        for s in tcp:
            if s["state"] == STATE_EST:
                by_local[s["local"]] = s
        if any(s["state"] == STATE_EST and s["inode"] not in owners for s in tcp):
            owners.update(self.owners.scan())
        moirai_ports = {s["local"][1] for s in tcp if s["state"] == STATE_LISTEN
                        and owners.get(s["inode"], (0, ""))[1] == "moirai"}
        moirai_http = {self.http_port_of(o[0]) for o in owners.values() if o[2] == "model_node"} - {0}
        for s in tcp:
            if s["state"] != STATE_EST:
                continue
            a = owners.get(s["inode"])
            peer = by_local.get(s["remote"])
            b = owners.get(peer["inode"]) if peer else None
            if a is None or b is None:
                if (a is None and s["local"][1] in moirai_ports) or (a and a[1] == "moirai" and b is None and peer):
                    key = ("unowned", s["local"], s["remote"])
                    if key not in self.pairs:
                        verdict = "http-unowned" if s["local"][1] in moirai_http else "unowned"
                        self.pairs[key] = {"t": now, "verdict": verdict, "local": s["local"], "remote": s["remote"],
                                           "a": a, "b": b}
                continue
            if a[0] == b[0]:
                continue
            key = tuple(sorted([(a[0], s["local"]), (b[0], s["remote"])]))
            if key in self.pairs:
                self.pairs[key]["last"] = now
                continue
            verdict = "allowed"
            if a[1] == "moirai" and b[1] != "moirai":
                verdict = self.judge(a, b, s["local"])
            elif b[1] == "moirai" and a[1] != "moirai":
                verdict = self.judge(b, a, s["remote"])
            elif {a[1], b[1]} == {"iplus", "ledgera"}:
                verdict = "iplus-link"
            self.pairs[key] = {"t": now, "last": now, "verdict": verdict, "a": list(a), "a_local": s["local"],
                               "b": list(b), "b_local": s["remote"]}
        for s in sockets("udp"):
            o = owners.get(s["inode"])
            if o and s["local"][1] == 7446:
                key = (o[0], s["local"])
                if key not in self.udp:
                    self.udp[key] = {"t": now, "owner": list(o), "local": s["local"],
                                     "verdict": "forbidden" if o[1] == "moirai" else "recorded"}
        self.samples += 1

    def run(self):
        while not self.stop_flag:
            try:
                self.sample()
            except Exception as e:  # noqa: BLE001
                self.pairs[("error", time.time())] = {"verdict": "sampler-error", "error": repr(e)}
            time.sleep(SAMPLE_S)

    def stop(self):
        self.stop_flag = True
        self.join(5)


class Witness(threading.Thread):
    """Every model_node of the container, probed at its reported port (watch.py's method)."""

    def __init__(self, out, probe):
        super().__init__(daemon=True)
        self.out, self.probe = out, probe
        self.stop_flag = False
        self.seen = {}
        self.procs = []

    def run(self):
        while not self.stop_flag:
            for d in os.listdir("/proc"):
                if not d.isdigit() or int(d) in self.seen:
                    continue
                pid = int(d)
                if exe_base(pid) != "model_node":
                    continue
                env = environ(pid)
                self.seen[pid] = {"pid": pid, "replica": env.get("REPLICA_ID"), "transport": env.get("MOIRAI_TRANSPORT", "unset"),
                                  "ports_file": env.get("PORTS_FILE"), "router": env.get("ZENOH_ROUTER"), "probe": None,
                                  "t": time.time()}
                if self.probe and env.get("PORTS_FILE"):
                    wfile = os.path.join(self.out, f"witness-{pid}.txt")
                    p = subprocess.Popen([self.probe, "--ignored", "--exact", "probe", "--quiet"],
                                         env={"PATH": "/usr/bin", "HOME": "/tmp", "NW16A_PROBE_PORTS_FILE": env["PORTS_FILE"],
                                              "NW16A_PROBE_ID": "*", "NW16A_PROBE_PID": str(pid), "NW16A_PROBE_OUT": wfile},
                                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                    self.procs.append(p)
                    self.seen[pid]["probe"] = wfile
            time.sleep(0.05)

    def stop(self):
        self.stop_flag = True
        self.join(5)
        for p in self.procs:
            if p.poll() is None:
                p.kill()
                p.wait()
        for rec in self.seen.values():
            rec["witness"] = (read(rec["probe"]) or "").strip() if rec["probe"] else "not probed: no PORTS_FILE"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--arm", choices=("L", "R", "IPLUS"), required=True)
    ap.add_argument("--nw20-bin", required=True)
    ap.add_argument("--nw20-out", required=True)
    ap.add_argument("--witness", choices=("probe", "record"), default="probe",
                    help="record: find every model_node but probe none (the baseline at the TCP-default "
                         "parent, where a Zenoh probe dialling a TCP listener stalls that node's HTTP)")
    ap.add_argument("rest", nargs=argparse.REMAINDER)
    a = ap.parse_args()
    rest = a.rest[1:] if a.rest and a.rest[0] == "--" else a.rest
    os.makedirs(a.nw20_out, exist_ok=True)
    here = os.path.dirname(os.path.abspath(__file__))
    sys.path.insert(0, here)
    import dt25b_harness as H  # noqa: E402  (the harness, copied beside this file, unchanged)

    sampler = Sampler(a.nw20_out, os.getpid())
    witness = Witness(a.nw20_out, os.path.join(a.nw20_bin, "nw16a_witness_probe") if a.witness == "probe" else None)
    iplus = {"proc": None, "t": None}
    sampler.start()
    witness.start()

    if a.arm == "R":
        def start_model_nodes(self):
            import secrets
            log_id = secrets.token_hex(16)
            self.res.note(f"{self.P}.log_id", log_id)
            rhome = self.ctx.mkdir(self.part, "dt-router")
            rports = os.path.join(rhome, "ports.json")
            self.start("dt-router", [os.path.join(a.nw20_bin, "moirai-router")],
                       {"PATH": "/usr/bin", "HOME": rhome, "LISTEN_PORT": "0", "PORTS_FILE": rports}, rhome)
            ok = H.wait_until(lambda: os.path.exists(rports), 30)
            rport = json.load(open(rports))["listen_port"] if ok else 0
            self.res.note(f"{self.P}.nw20.router", {"port": rport, "ports_file": ok})
            for node, (name, http, repl) in H.PAIR.items():
                home = self.ctx.mkdir(self.part, name)
                env = {"PATH": "/usr/bin", "HOME": home, "REPLICA_ID": name, "LISTEN_PORT": str(repl),
                       "HTTP_PORT": str(http), "HTTP_BIND_ADDR": "127.0.0.1", "PEERS": "", "LOG_ID": log_id,
                       "METAMODEL_DIR": self.ctx.args.rules, "PORTS_FILE": os.path.join(home, "ports.json"),
                       "ZENOH_ROUTER": f"tcp/127.0.0.1:{rport}"}
                self.start(name, [self.ctx.args.model_node], env, home)
                self.models[node] = H.ModelNode(name, http)
            healthy = H.wait_until(lambda: all(H._health(m) for m in self.models.values()), 30)
            self.chk("models.health", healthy, "dt-alice, dt-bob, dt-jo answer /api/health with their replica ids")

            def meshed():
                try:
                    return all(st == "Connected" for m in self.models.values() for st in m.peer_status().values()) \
                        and all(len(m.peer_status()) == 2 for m in self.models.values())
                except Exception:  # noqa: BLE001
                    return False
            ok = H.wait_until(meshed, 30)
            self.chk("models.mesh", ok, "each model_node lists its two peers Connected (introduced by the router)")
            self.digest = self.models["node1"].rules_digest()
            self.res.note(f"{self.P}.rules_digest", self.digest)
            self.chk("models.digest", self.digest == H.EXPECTED_RULES_DIGEST,
                     f"dt-alice lists the JSON language under {self.digest}")
        H.Topology.start_model_nodes = start_model_nodes

    if a.arm == "IPLUS":
        original_setup = H.setup_network

        def setup_network(res):
            original_setup(res)
            out = os.path.join(a.nw20_out, "iplus.txt")
            open(out, "w").close()
            os.chmod(out, 0o666)
            iplus["proc"] = subprocess.Popen(
                [os.path.join(a.nw20_bin, "nw20_iplus")],
                env={"PATH": "/usr/bin", "HOME": "/tmp", "NW20_IPLUS_OUT": out, "NW20_IPLUS_SECS": "1800"},
                stdin=subprocess.DEVNULL, stdout=open(os.path.join(a.nw20_out, "iplus.log"), "wb"),
                stderr=subprocess.STDOUT, start_new_session=True, user=UID[0], group=UID[1], extra_groups=[])
            iplus["t"] = time.time()
        H.setup_network = setup_network

    original_leftovers = H.leftovers

    def leftovers():
        if iplus["proc"] is not None and iplus["proc"].poll() is None:
            os.killpg(iplus["proc"].pid, signal.SIGTERM)
            try:
                iplus["proc"].wait(10)
            except subprocess.TimeoutExpired:
                os.killpg(iplus["proc"].pid, signal.SIGKILL)
                iplus["proc"].wait()
        witness.stop()
        return original_leftovers()
    H.leftovers = leftovers

    # the harness's own --uid/--gid, for nw20_iplus
    UID = (int(rest[rest.index("--uid") + 1]), int(rest[rest.index("--gid") + 1]))
    sys.argv = ["dt25b_harness.py"] + rest
    code = 0
    try:
        H.main()
    except SystemExit as e:
        code = e.code if isinstance(e.code, int) else 1
    finally:
        sampler.stop()
        witness.stop()
        pairs = list(sampler.pairs.values())
        with open(os.path.join(a.nw20_out, "pairs.jsonl"), "w") as f:
            for p in pairs:
                f.write(json.dumps(p, default=str) + "\n")
        with open(os.path.join(a.nw20_out, "udp.jsonl"), "w") as f:
            for u in sampler.udp.values():
                f.write(json.dumps(u, default=str) + "\n")
        with open(os.path.join(a.nw20_out, "witness.jsonl"), "w") as f:
            for w in witness.seen.values():
                f.write(json.dumps(w, default=str) + "\n")
        verdicts = {}
        for p in pairs:
            verdicts[p["verdict"]] = verdicts.get(p["verdict"], 0) + 1
        iplus_links = [p for p in pairs if p.get("verdict") == "iplus-link"]
        summary = {"arm": a.arm, "samples": sampler.samples, "sample_s": SAMPLE_S, "pairs": len(pairs),
                   "verdicts": verdicts,
                   "udp7446_forbidden": sum(1 for u in sampler.udp.values() if u["verdict"] == "forbidden"),
                   "udp7446_all": len(sampler.udp),
                   "witness": {"model_nodes": len(witness.seen),
                               "token": sum(1 for w in witness.seen.values() if "token=" in w.get("witness", ""))},
                   "iplus": {"started_rel_s": (iplus["t"] - sampler.t0) if iplus["t"] else None,
                             "first_ledgera_node_rel_s": sampler.first_ledgera,
                             "first_link_rel_s": min((p["t"] for p in iplus_links), default=None),
                             "links": len(iplus_links)},
                   "harness_exit": code}
        with open(os.path.join(a.nw20_out, "isolation.json"), "w") as f:
            json.dump(summary, f, indent=1, default=str)
        for root, dirs, files in os.walk(a.nw20_out):
            for name in dirs + files:
                try:
                    os.chown(os.path.join(root, name), UID[0], UID[1])
                except OSError:
                    pass
        print(f"NW20 P7 {a.arm}: {json.dumps(summary, default=str)}", flush=True)
    sys.exit(code)


if __name__ == "__main__":
    main()
