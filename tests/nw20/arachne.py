#!/usr/bin/env python3
"""NW.20, P5 (vault spec/items/NW.20.md, section 2, P5): Arachne's generated `network_node`, built
as the image builds it, on the default, and the lite build's refusal of it.

    tests/nw20/arachne.py <out-dir>

The layout is the image's build context (docker/e2e/Dockerfile): repos/moirai-detune at its HEAD
(the tree under test, clean) extracted by `git archive` beside repos/arachne-detune at 308534b
(`generated/json_crdt` and `examples`, by `git archive`), under NW.20's scratch. In the crate:
  A1  `cargo build --example network_node --offline --locked`, the Dockerfile's command (line 88)
      with --offline --locked added, as NW.24 built it: the default artifact.
  A2  the lite build, DT.14a's: `--no-default-features --features fuzz,sink,serde`.
Each copied out with its sha256. Every node below is started from an environment holding only
PATH, HOME, REPLICA_ID, LISTEN_PORT and HTTP_PORT (two free loopback ports), PEERS, LOG_ID and
what the case adds; HTTP and the kernel's tables are read from outside.
  Z1  default, MOIRAI_TRANSPORT unset: /api/health 200 within 30 s, a LISTEN socket of its pid on
      LISTEN_PORT, and NW.16a's probe (a raw Zenoh session at that port) sees a token
      moirai/*/node/nw20-a-z1.
  Z2  default, MOIRAI_TRANSPORT=tcp, PEERS naming a loopback listener of this script: the node
      dials it and its first bytes are one JSON line, a Hello naming it (TCP shown positively).
  Z3  lite, MOIRAI_TRANSPORT unset: exits non-zero within 30 s, before any health answer; its
      output names the zenoh feature and MOIRAI_TRANSPORT=tcp, and does not say
      MOIRAI_TRANSPORT=zenoh.
  Z4  lite, MOIRAI_TRANSPORT=tcp: as Z2 (an explicit TCP choice works in every build).
  MP  `cargo test --offline --locked --test model_plane --no-fail-fast` in the crate with
      MOIRAI_E2E_NODE_BIN the default artifact's copy and MOIRAI_TRANSPORT unset, tests/nw20/watch.py
      beside it (names network_node, the copy's directory): every test passes but mp13 (a
      pre-existing failure, NW.24 section 7: examples/ holds five descriptors, the test expects
      three), and every live node it starts is witnessed on Zenoh.
Writes <out-dir>/summary.txt (CHECK lines) and exits 0 only when every check passes.
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import tarfile
import io
import time
import urllib.request

LOCK = "/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock"
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
REPOS = os.path.dirname(ROOT)
ARACHNE_REV = os.environ.get("NW20_ARACHNE_REV", "308534b")
S = os.environ.get("NW20_ARACHNE_SCRATCH", "/volatile/home/vp242103/.cache/cea-crdt-scratch/NW.20/arachne")
CARGO = ["flock", LOCK, "nice", "-n", "10", "cargo"]
RESULTS = []


def check(cid, ok, detail):
    RESULTS.append((cid, ok))
    line = f"CHECK {cid} {'PASS' if ok else 'FAIL'} {detail}"
    print(line, flush=True)
    with open(os.path.join(OUT, "summary.txt"), "a") as f:
        f.write(line + "\n")
    return ok


def run(argv, cwd, log, env=None):
    with open(log, "wb") as f:
        return subprocess.run(argv, cwd=cwd, stdout=f, stderr=subprocess.STDOUT, env=env).returncode


def extract(repo, rev, paths, into):
    data = subprocess.run(["git", "-C", repo, "archive", rev] + paths, capture_output=True, check=True).stdout
    with tarfile.open(fileobj=io.BytesIO(data)) as t:
        t.extractall(into)


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def health(port, limit=30):
    end = time.time() + limit
    while time.time() < end:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/health", timeout=2) as r:
                if r.status == 200:
                    return True
        except OSError:
            pass
        time.sleep(0.2)
    return False


def listens(pid, port):
    inodes = set()
    for fd in os.listdir(f"/proc/{pid}/fd"):
        try:
            t = os.readlink(f"/proc/{pid}/fd/{fd}")
        except OSError:
            continue
        if t.startswith("socket:["):
            inodes.add(t[8:-1])
    for table in ("/proc/net/tcp", "/proc/net/tcp6"):
        for line in open(table).read().splitlines()[1:]:
            f = line.split()
            if f[3] == "0A" and int(f[1].rsplit(":", 1)[1], 16) == port and f[9] in inodes:
                return True
    return False


def start(binary, rid, extra, logname):
    lp, hp = free_port(), free_port()
    env = {"PATH": "/usr/bin:/bin", "HOME": os.path.join(OUT, "home"), "REPLICA_ID": rid,
           "LISTEN_PORT": str(lp), "HTTP_PORT": str(hp), "PEERS": "", "LOG_ID": "20a520a520a520a520a520a520a520a5"}
    env.update(extra)
    os.makedirs(env["HOME"], exist_ok=True)
    log = open(os.path.join(OUT, logname), "wb")
    p = subprocess.Popen([binary], env=env, cwd=env["HOME"], stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    return p, lp, hp


def stop(p):
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(10)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def probe(pid, rid, lp, hp):
    ports = os.path.join(OUT, f"probe-{rid}.ports.json")
    with open(ports, "w") as f:
        json.dump({"replica_id": rid, "pid": pid, "listen_port": lp, "http_port": hp}, f)
    out = os.path.join(OUT, f"probe-{rid}.witness")
    subprocess.run([PROBE, "--ignored", "--exact", "probe", "--quiet"], timeout=150,
                   env={"PATH": "/usr/bin", "NW16A_PROBE_PORTS_FILE": ports, "NW16A_PROBE_ID": rid,
                        "NW16A_PROBE_PID": str(pid), "NW16A_PROBE_OUT": out},
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return (open(out).read().strip() if os.path.exists(out) else "NONE the probe wrote nothing")


def hello_case(cid, binary, extra):
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    srv.settimeout(20)
    rid = f"nw20-a-{cid.lower()}"
    p, lp, hp = start(binary, rid, dict(extra, PEERS=f"nw20-line-probe:127.0.0.1:{srv.getsockname()[1]}"), f"{cid}.log")
    ok_h = health(hp)
    line = ""
    try:
        conn, _ = srv.accept()
        conn.settimeout(15)
        buf = b""
        while b"\n" not in buf:
            chunk = conn.recv(4096)
            if not chunk:
                break
            buf += chunk
        line = buf.split(b"\n", 1)[0].decode(errors="replace")
        conn.close()
    except OSError as e:
        line = f"<{e}>"
    srv.close()
    stop(p)
    try:
        frame = json.loads(line)
    except ValueError:
        frame = {}
    return check(cid, ok_h and frame.get("type") == "Hello" and frame.get("id") == rid,
                 f"health {ok_h}; the node's first line to its one peer: {line[:200]!r}")


def main():
    global OUT, PROBE
    OUT = sys.argv[1]
    if os.path.exists(OUT):
        print(f"{OUT} exists"); return 2
    for v in ("MOIRAI_TRANSPORT", "ZENOH_ROUTER", "ZENOH_MODE", "ZENOH_CONFIG", "MOIRAI_E2E_NODE_BIN"):
        if v in os.environ:
            print(f"P5 REFUSED: {v} is set"); return 2
    os.makedirs(OUT)
    head = subprocess.run(["git", "-C", ROOT, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    dirty = subprocess.run(["git", "-C", ROOT, "status", "--porcelain"], capture_output=True, text=True).stdout.strip()
    arev = subprocess.run(["git", "-C", os.path.join(REPOS, "arachne-detune"), "rev-parse", ARACHNE_REV],
                          capture_output=True, text=True).stdout.strip()
    lay = os.path.join(S, "layout")
    shutil.rmtree(lay, ignore_errors=True)
    os.makedirs(os.path.join(lay, "moirai-detune"))
    os.makedirs(os.path.join(lay, "arachne-detune"))
    extract(ROOT, head, [], os.path.join(lay, "moirai-detune"))
    extract(os.path.join(REPOS, "arachne-detune"), arev, ["generated/json_crdt", "examples"], os.path.join(lay, "arachne-detune"))
    check("LAYOUT", not dirty and len(arev) == 40,
          f"moirai-detune {head} (clean {not dirty}) and arachne-detune {arev} extracted by git archive into {lay}")
    crate = os.path.join(lay, "arachne-detune", "generated", "json_crdt")
    tgt = os.path.join(S, "target")
    env = dict(os.environ, CARGO_TARGET_DIR=tgt, CARGO_BUILD_JOBS="2")
    bins = os.path.join(OUT, "bin")
    os.makedirs(bins)
    rc = run(CARGO + ["build", "-j", "2", "--example", "network_node", "--offline", "--locked"], crate, os.path.join(OUT, "a1.log"), env)
    default = os.path.join(bins, "network_node-default")
    if rc == 0:
        shutil.copy2(os.path.join(tgt, "debug", "examples", "network_node"), default)
    check("A1", rc == 0, f"cargo build --example network_node --offline --locked exit {rc}; "
          f"{subprocess.run(['sha256sum', default], capture_output=True, text=True).stdout.split(' ')[0] if rc == 0 else ''}")
    rc = run(CARGO + ["build", "-j", "2", "--example", "network_node", "--offline", "--locked", "--no-default-features",
                      "--features", "fuzz,sink,serde"], crate, os.path.join(OUT, "a2.log"), env)
    lite = os.path.join(bins, "network_node-lite")
    if rc == 0:
        shutil.copy2(os.path.join(tgt, "debug", "examples", "network_node"), lite)
    check("A2", rc == 0, f"the lite build exit {rc}")
    # the probe, built in the tree under test
    pj = subprocess.run(["flock", LOCK, "nice", "-n", "10", "cargo", "test", "-j", "2", "--locked", "-p", "moirai-interp",
                         "--features", "network", "--test", "nw16a_witness_probe", "--no-run", "--message-format=json"],
                        cwd=ROOT, capture_output=True, text=True).stdout
    PROBE = ""
    for line in pj.splitlines():
        try:
            m = json.loads(line)
        except ValueError:
            continue
        if m.get("reason") == "compiler-artifact" and m.get("executable"):
            PROBE = m["executable"]
    if os.path.exists(default):
        p, lp, hp = start(default, "nw20-a-z1", {}, "z1.log")
        ok_h = health(hp)
        held = p.poll() is None and listens(p.pid, lp)
        w = probe(p.pid, "nw20-a-z1", lp, hp) if ok_h else "NONE no health"
        stop(p)
        check("Z1", ok_h and held and "token=" in w, f"health {ok_h}, LISTEN on {lp} {held}, witness: {w}")
        hello_case("Z2", default, {"MOIRAI_TRANSPORT": "tcp"})
    else:
        check("Z1", False, "no default artifact"); check("Z2", False, "no default artifact")
    if os.path.exists(lite):
        p, lp, hp = start(lite, "nw20-a-z3", {}, "z3.log")
        end = time.time() + 30
        answered = False
        while time.time() < end and p.poll() is None:
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{hp}/api/health", timeout=1) as r:
                    answered = answered or r.status == 200
            except OSError:
                pass
            time.sleep(0.2)
        code = p.poll()
        stop(p)
        text = open(os.path.join(OUT, "z3.log"), errors="replace").read()
        low = text.lower()
        ok = (code not in (None, 0) and not answered and "zenoh" in low and "feature" in low
              and "MOIRAI_TRANSPORT=tcp" in text and "MOIRAI_TRANSPORT=zenoh" not in text)
        check("Z3", ok, f"exit {code} within 30 s, health answered {answered}; output: {text.strip()[-400:]!r}")
        hello_case("Z4", lite, {"MOIRAI_TRANSPORT": "tcp"})
    else:
        check("Z3", False, "no lite artifact"); check("Z4", False, "no lite artifact")
    # MP, with the watcher
    wdir = os.path.join(OUT, "watch")
    os.makedirs(wdir)
    watcher = subprocess.Popen([sys.executable, "-I", os.path.join(HERE, "watch.py"), "--out", wdir, "--stop",
                                os.path.join(wdir, "stop"), "--mode", "probe", "--probe", PROBE, "--names", "network_node",
                                "--exe-dir", bins], stdout=open(os.path.join(wdir, "watch.log"), "wb"), stderr=subprocess.STDOUT)
    time.sleep(1)
    mp_env = dict(env, MOIRAI_E2E_NODE_BIN=default, TMPDIR=os.path.join(S, "tmp"))
    os.makedirs(mp_env["TMPDIR"], exist_ok=True)
    rc = run(CARGO + ["test", "-j", "2", "--offline", "--locked", "--test", "model_plane", "--no-fail-fast"], crate,
             os.path.join(OUT, "mp.log"), mp_env)
    open(os.path.join(wdir, "stop"), "w").close()
    watcher.wait()
    text = open(os.path.join(OUT, "mp.log"), errors="replace").read()
    passed = sum(1 for l in text.splitlines() if l.startswith("test ") and l.endswith("... ok"))
    failed = sorted(l.split()[1] for l in text.splitlines() if l.startswith("test ") and l.endswith("... FAILED"))
    check("MP", passed >= 6 and all(f.startswith("mp13") for f in failed),
          f"model_plane exit {rc}: {passed} passed, failed {failed} (mp13 is the registered pre-existing failure)")
    nodes = [json.loads(l) for l in open(os.path.join(wdir, "nodes.jsonl")) if l.strip()] if os.path.exists(os.path.join(wdir, "nodes.jsonl")) else []
    live = [n for n in nodes if n.get("report")]
    wit = [n for n in live if "token=" in (n.get("witness") or "")]
    check("MP-WITNESS", len(live) >= 1 and len(wit) == len(live),
          f"{len(nodes)} network_node processes, {len(live)} reported (kernel LISTEN on LISTEN_PORT), {len(wit)} witnessed on Zenoh; "
          f"unwitnessed: {[(n['pid'], n.get('witness')) for n in live if n not in wit][:4]}")
    bad = [c for c, ok in RESULTS if not ok]
    print(f"NW.20 P5: {'PASS' if not bad else 'FAIL'} ({len(RESULTS)} checks, failing {bad})")
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())
