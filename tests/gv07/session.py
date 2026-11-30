#!/usr/bin/env python3
"""GV.07 (vault spec/items/GV.07.md): the per-session genesis behind tests/gv07/node.sh, and the
operator's admit of a later joiner. Replaces GV.05's per-id union (tests/gv05/founders.tsv) for
this item; GV.05's files stay as they are.

  prepare <pid>   run by node.sh before it execs the node; prints the shell exports to eval, or
                  exits 64 (a start the registry cannot place: the fixture's fault, not a verdict).
  watch ...       the watcher node.sh leaves behind (see watch()).

A session is the nodes one call of the editor's harness spawns: they share a working directory
(src/testing/liveNodes.ts startNodes, agent/e2e/liveNode.ts startNode). Each start registers its
id under $GV07_RUN/sessions/<sha1 of the cwd>/, waits SETTLE, and the first to finish mints the
session's genesis from the ids registered by then (sorted; the first is the founder, the others
admins): gov_bootstrap --label gv07-<ids joined by -> --founder <first> --admin <other>...
GV07_EXTRA="a,c:b" adds b as an admin to the genesis of the session whose start list is {a, c}
(check readout). A later start in the same directory is a restart when its id is in the start
list, else unplaced. A joiner (a row "<joiner> <ids>..." of joiners.tsv) whose start finds a live
session with exactly those ids joins it: at lite the operator admits it as member through
POST /api/governance/admit on a running admin of that session before it starts, gives it that
session's genesis, and holds its PORTS_FILE back (the node writes a private one, peered with the
session's live nodes) until the joiner's own GET /api/governance lists it, so the harness cannot
hand it to a test before its admission. Every start is the same at off, without governance.
Each start is one line of $GV07_RUN/starts.txt: "<id> <pid> <session key>:<role> <epoch ms>".
"""
import fcntl, hashlib, json, os, shlex, subprocess, sys, time
from pathlib import Path
import http.client as hc

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
SETTLE = 1.0  # s: every node of one harness call is spawned within milliseconds of the first
ADMIT_WAIT = 25.0  # s: under the harness's 30 s ports timeout


def now_ms():
    return int(time.time() * 1000)


def http(port, method, path, body=None, timeout=2):
    conn = hc.HTTPConnection("127.0.0.1", port, timeout=timeout)
    conn.request(method, path, body=b"" if body is None else json.dumps(body).encode(),
                 headers={"Content-Type": "application/json", "Connection": "close"})
    r = conn.getresponse()
    text = r.read().decode("utf-8", "replace")
    conn.close()
    return r.status, text


def admit_joiner(port, joiner):
    """The operator's step: an admin of the session admits `joiner` as member. (status, answer)."""
    status, text = http(port, "POST", "/api/governance/admit", {"principal": joiner, "role": "member"}, timeout=10)
    try:
        ok = status == 200 and json.loads(text).get("success") is True
    except (ValueError, AttributeError):
        ok = False
    return ok, f"{status} {text[:300]}"


def alive(pid):
    try:
        os.kill(int(pid), 0)
        return True
    except (OSError, ValueError):
        return False


def ports_of(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None


class Lock:
    def __init__(self, run):
        self.f = open(run / "sessions.lock", "a")

    def __enter__(self):
        fcntl.flock(self.f, fcntl.LOCK_EX)

    def __exit__(self, *exc):
        fcntl.flock(self.f, fcntl.LOCK_UN)


def starts(sdir):
    f = sdir / "starts"
    return [line.split() for line in f.read_text().splitlines() if line.strip()] if f.exists() else []


def mint(ids, extra):
    args = [os.environ["GV07_BOOTSTRAP"], "--label", "gv07-" + "-".join(ids), "--founder", ids[0]]
    for other in ids[1:] + extra:
        args += ["--admin", other]
    done = subprocess.run(args, capture_output=True, text=True)
    if done.returncode != 0:
        raise RuntimeError(f"gov_bootstrap: {done.stderr[-300:]}")
    return done.stdout


def extra_for(ids):
    spec = os.environ.get("GV07_EXTRA", "")
    if not spec:
        return []
    want, add = spec.split(":")
    return add.split(",") if sorted(want.split(",")) == ids else []


def prepare(pid):
    me, mode = os.environ["REPLICA_ID"], os.environ["GV07_MODE"]
    run = Path(os.environ["GV07_RUN"])
    (run / "sessions").mkdir(parents=True, exist_ok=True)
    (run / "nodes").mkdir(parents=True, exist_ok=True)
    cwd = os.path.realpath(os.getcwd())
    ports_file = os.environ.get("PORTS_FILE", "")
    exports = {}
    rows = [line.split() for line in (HERE / "joiners.tsv").read_text().splitlines() if line.strip() and not line.startswith("#")]
    sessions = run / "sessions"

    def record(key, role):
        with open(run / "starts.txt", "a") as f:
            f.write(f"{me} {pid} {key}:{role} {now_ms()}\n")

    joined = None
    with Lock(run):
        for row in rows:
            if row[0] != me:
                continue
            for sdir in sorted(sessions.iterdir()):
                ids_f = sdir / "ids"
                if ids_f.exists() and ids_f.read_text().split() == sorted(row[1:]) and any(alive(s[1]) for s in starts(sdir)):
                    joined = sdir
        if joined is not None:
            with open(joined / "joiners", "a") as f:
                f.write(f"{me} {pid}\n")
    if joined is not None:
        key = joined.name
        if mode == "lite":
            live = [s for s in starts(joined) if alive(s[1]) and ports_of(s[2])]
            admin = next((s for s in live if (ports_of(s[2]) or {}).get("http_port")), None)
            ok, answer = admit_joiner(int(ports_of(admin[2])["http_port"]), me) if admin else (False, "no live admin")
            if not ok:
                record(key, "admit-failed")
                print(f"GV07 session.py: the admit of {me} failed: {answer}", file=sys.stderr)
                return 65
            base = run / "nodes" / f"{me}.{pid}"
            peers = ",".join(f"{s[0]}:127.0.0.1:{ports_of(s[2])['listen_port']}" for s in live)
            Path(f"{base}.private-peers").write_text(peers)
            exports.update(MOIRAI_GOVERNANCE="lite", MOIRAI_GOVERNANCE_GENESIS=str(joined / "genesis.json"),
                           PEERS_FILE=f"{base}.private-peers", PORTS_FILE=f"{base}.private-ports.json",
                           GV07_REAL_PORTS=ports_file)
        record(key, "joiner")
    else:
        key = hashlib.sha1(cwd.encode()).hexdigest()[:12]
        sdir = sessions / key
        with Lock(run):
            sdir.mkdir(exist_ok=True)
            ids = (sdir / "ids").read_text().split() if (sdir / "ids").exists() else None
            if ids is None:
                with open(sdir / "starts", "a") as f:
                    f.write(f"{me} {pid} {ports_file or '-'}\n")
                (sdir / "cwd").write_text(cwd)
        role = "founder"
        if ids is not None:
            if me not in ids:
                record(key, "unplaced")
                print(f"GV07 session.py: {me} started in {cwd}, whose session {ids} is minted", file=sys.stderr)
                return 64
            role = "restart"
            with open(sdir / "starts", "a") as f:
                f.write(f"{me} {pid} {ports_file or '-'}\n")
        else:
            time.sleep(SETTLE)
            with Lock(run):
                if not (sdir / "ids").exists():
                    ids = sorted({s[0] for s in starts(sdir)})
                    extra = extra_for(ids)
                    if mode == "lite":
                        try:
                            (sdir / "genesis.json").write_text(mint(ids, extra))
                        except RuntimeError as e:
                            record(key, "unplaced")
                            print(f"GV07 session.py: {e}", file=sys.stderr)
                            return 64
                    (sdir / "extra").write_text(" ".join(extra))
                    (sdir / "ids").write_text(" ".join(ids))
        if mode == "lite":
            exports.update(MOIRAI_GOVERNANCE="lite", MOIRAI_GOVERNANCE_GENESIS=str(sdir / "genesis.json"))
        record(key, role)
    for k, v in exports.items():
        print(f"export {k}={shlex.quote(v)}")
    return 0


def watch(pid, me, ports, real_ports, peers, node_peers):
    """While the node lives, under $GV07_RUN/nodes/<id>.<pid>: a copy of the harness's PEERS_FILE
    (.peers), its last GET /api/governance (.json, .code; every 0.1 s once it names a port), about once
    a second the counters of each log that answer lists (.metrics.<log>.json), and the epoch ms at
    which it saw the node gone (.end). The first read waits up to 10 s (later ones 1 s), sent once the
    PEERS_FILE the node reads exists: the node reports its HTTP port before it serves, and a request
    queued there is answered the moment it serves, ahead of the harness's own health check, so a node
    the harness stops right after that check is still read once. For a lite joiner (real_ports given): the epoch ms at which its
    own answer listed it (.admitted), then its ports file renamed into the harness's path; after
    ADMIT_WAIT without that, .admit_timeout and the release all the same, so the test goes on and
    check editor_lite fails it."""
    base = Path(os.environ["GV07_RUN"]) / "nodes" / f"{me}.{pid}"
    out = lambda ext: base.with_name(base.name + ext)
    released, born, n, answered = not real_ports, time.monotonic(), 0, False
    while alive(pid):
        if peers and Path(peers).is_file() and not out(".peers").exists():
            out(".peers").write_text(Path(peers).read_text())
        port = (ports_of(ports) or {}).get("http_port")
        if port and (not node_peers or Path(node_peers).is_file()):
            try:
                code, text = http(port, "GET", "/api/governance", timeout=1 if answered else 10)
                answered = True
                out(".tmp").write_text(text)
                out(".tmp").rename(out(".json"))
                out(".code").write_text(str(code))
                view = json.loads(text) if code == 200 else {}
                if not released and any(m.get("id") == me for m in view.get("members") or []):
                    out(".admitted").write_text(str(now_ms()))
                if n % 10 == 0:
                    for log in (view.get("admission") or {}):
                        c, t = http(port, "GET", f"/api/model/{log}/metrics")
                        if c == 200:
                            out(f".metrics.{log}.json").write_text(t)
                n += 1
            except (OSError, ValueError, hc.HTTPException, AttributeError):
                pass
        if not released and (out(".admitted").exists() or time.monotonic() - born > ADMIT_WAIT):
            if not out(".admitted").exists():
                out(".admit_timeout").write_text(str(now_ms()))
            if Path(ports).is_file():
                Path(real_ports + ".staging").write_text(Path(ports).read_text())
                os.replace(real_ports + ".staging", real_ports)
                released = True
        time.sleep(0.1)
    out(".end").write_text(str(now_ms()))
    out(".tmp").unlink(missing_ok=True)


if __name__ == "__main__":
    if sys.argv[1] == "prepare":
        sys.exit(prepare(sys.argv[2]))
    watch(*sys.argv[2:8])
