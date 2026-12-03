#!/usr/bin/env python3
"""ST.27 nodes (vault spec/items/ST.27.md): MOIRAI_DATA_DIR on real model_node processes, which are
killed with SIGKILL and whose directory a second process reads (--reader, the test st27_reader of
adapters/store). Checks, each printed as "ST27 nodes <check> PASS" or "... FAIL: <why>":
  off        unset or empty: no file anywhere, no "moirai-store" thread, no sync, no "store" in the metrics
  held       SQLite's write lock is held by this script: 100 edits answer, nothing is saved; let go, all
             are; the event loop's thread never syncs
  hour       an interval of one hour: 100 edits answer, no thread syncs, SIGKILL leaves none of them
  kill       SIGKILL with a batch waiting leaves the batch before it whole and none of this one; after
             the commit, all of it; six kills at a random moment: rows 1 to k, k at least the saved mark
  interval   unset it is one second: 100 edits over 3 s are saved in a few steps, soon after the last
  off_pair, lite_pair, signed_pair   a and b write apart and together, in two logs: each one's file, after
             SIGKILL, holds what the node had delivered and replays to what its HTTP reads answered
  refused    start refusals: exit not 0, the variable, the path and the cause on stderr, and the directory
             stays as it was
  modes      under umask 000 the directory is 0700 and its files 0600
  failing    a commit that fails is logged once, shown, and retried: edits answer, nothing is lost
Prints "ST27 NODES PASS" or "ST27 NODES FAIL"; exit 0, 1, or 2 on a set-up error. --only picks checks.
Run it in a network namespace with only loopback: "off", "held" and "hour" use strace, which needs root
in that namespace; "refused" and "modes" need a user who is not root. The rig's helpers are GV.00's
(tests/gv00/http_diff.py, imported).
"""
import argparse, http.client as hc, json, os, random, resource, shutil, sqlite3, subprocess, sys, threading, time, traceback
from pathlib import Path

sys.dont_write_bytecode = True  # tests/gv00 must gain no file
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "gv00"))
from http_diff import LOG_ID, Fail, Proc, SetUp, free_port, http, until  # noqa: E402

HOUR = "3600000"
A = {}


class Node(Proc):
    def __init__(self, name, nid, data=None, interval=None, peers="", port="0", env=None, strace=False, umask=-1):
        home = A["out"] / A["check"]
        self.cwd, self.tmp = home / f"{name}-cwd", home / f"{name}-tmp"
        for d in (self.cwd, self.tmp):
            d.mkdir(parents=True, exist_ok=True)
        self.nid, self.name, self.data = nid, name, data
        self.log, self.ports, self.trace = home / f"{name}.log", home / f"{name}.ports.json", home / f"{name}.strace"
        self.ports.unlink(missing_ok=True)
        full = {"PATH": os.environ.get("PATH", ""), "HOME": str(self.tmp), "TMPDIR": str(self.tmp), "PORTS_FILE": str(self.ports),
                "REPLICA_ID": nid, "HTTP_PORT": "0", "HTTP_BIND_ADDR": "127.0.0.1", "LOG_ID": LOG_ID, "HOSTNAME": "127.0.0.1",
                "MOIRAI_TRANSPORT": "tcp", "LISTEN_PORT": port, "RECONCILE_SECS": "1", "PEERS": peers, "METAMODEL_DIR": str(A["mm"])}
        if data is not None:
            full["MOIRAI_DATA_DIR"] = str(data)
        if interval is not None:
            full["MOIRAI_SAVE_INTERVAL_MS"] = interval
        full.update(env or {})
        cmd = [str(A["node"])]
        if strace:
            cmd = ["strace", "-f", "-qq", "-e", "trace=execve,fsync,fdatasync,sync,syncfs,sync_file_range", "-o", str(self.trace)] + cmd
        # SIGXFSZ stays ignored, as Python has it: a file at its size limit is an error, not a signal.
        with open(self.log, "ab") as out:
            self.child = subprocess.Popen(cmd, env=full, cwd=self.cwd, stdin=subprocess.DEVNULL, stdout=out,
                                          stderr=subprocess.STDOUT, umask=umask, restore_signals=False)
        A["procs"].append(self)

    def up(self):
        self.port = self.http_port()
        try:
            until(lambda: http(self.port, "GET", "/api/health")[0] == 200 or None, f"{self.name} /api/health")
            until(lambda: "Entering main event loop" in self.log.read_text(errors="replace") or None, f"{self.name}'s event loop")
        except Fail as e:
            raise SetUp(f"{e}\n{self.tail()}")
        return self

    def pid(self):
        return json.loads(self.ports.read_text())["pid"]

    def stop(self):
        if self.child.poll() is None and self.ports.exists():
            try:
                os.kill(self.pid(), 9)
            except (OSError, ValueError, KeyError):
                pass
        super().stop()

    def get(self, path):
        status, _, value = http(self.port, "GET", path)
        if status != 200:
            raise Fail(f"{self.name} GET {path} answered {status}: {str(value)[:200]}")
        return value

    def store(self):
        got = self.get("/api/metrics").get("store")
        if not isinstance(got, dict) or not all(isinstance(got.get(k), int) for k in ("saved", "queued")):
            raise Fail(f"{self.name}'s metrics have store {got}, not saved and queued")
        return got

    def saved(self):
        """Waits until nothing is queued and something is saved."""
        def ok():
            s = self.store()
            return s if s["queued"] == 0 and s["saved"] > 0 else None
        return until(ok, f"{self.name}: its rows are not all saved")

    def write(self, key, path="/api/op"):
        status, _, v = http(self.port, "POST", path, op(key))
        if status != 200 or not isinstance(v, dict) or v.get("success") is not True:
            raise Fail(f"{self.name} refuses the write {key}: {status} {str(v)[:200]}")

    def open(self):
        status, _, v = http(self.port, "POST", "/api/op", A["opening"])
        if status != 200 or v.get("success") is not True:
            raise SetUp(f"{self.name} refuses the opening op: {v}")

    def threads(self):
        out = []
        for t in Path(f"/proc/{self.pid()}/task").iterdir():
            out.append((t / "comm").read_text().strip())
        return sorted(out)

    def syncs(self):
        """(thread, line) of every sync so far; the first line names the main thread."""
        lines = self.trace.read_text(errors="replace").splitlines()
        main = lines[0].split()[0] if lines else "?"
        return main, [(x.split()[0], x) for x in lines if "sync" in x.split("(")[0]]


def op(key):
    return json.loads(json.dumps(A["ops"]["ops"]["a1"]).replace('"a1"', json.dumps(key)))


def data(name="data"):
    home = A["out"] / A["check"]
    home.mkdir(parents=True, exist_ok=True)
    return home / name


def reader(directory, logs=(LOG_ID,), genesis=None):
    if not A["reader"]:
        raise Fail("there is no store crate, so no reader")
    env = {"PATH": os.environ.get("PATH", ""), "ST27_READ": str(directory), "ST27_LOGS": ",".join(logs)}
    if genesis:
        env["ST27_GENESIS"] = str(genesis)
    r = subprocess.run([str(A["reader"]), "st27_reader", "--exact", "--nocapture", "--test-threads=1"], env=env,
                       capture_output=True, text=True, timeout=120)
    # The harness may put "test ... " before it on the line.
    line = [x[x.index("ST27 {"):] for x in r.stdout.splitlines() if "ST27 {" in x]
    if r.returncode != 0 or len(line) != 1:
        raise Fail(f"the reader of {directory}: exit {r.returncode}; {(r.stdout + r.stderr)[-400:]}")
    got = json.loads(line[0][5:])
    if "error" in got:
        raise Fail(f"{directory} does not read: {got['error']}")
    numbers = [row[0] for row in got["rows"]]
    if numbers != list(range(1, len(numbers) + 1)):
        raise Fail(f"{directory}: the rows are numbered {numbers[:20]}")
    if got["order"]:
        raise Fail(f"{directory}: {got['order']}")
    got["ops"] = [row for row in got["rows"] if row[1] == "op"]
    return got


def fits(got, log, state, why):
    """The rows of "log" replay to "state"."""
    if "replay" in got:
        raise Fail(f"{why}: the rows do not replay: {got['replay']}")
    if got["logs"].get(log, {}).get("state") != state:
        raise Fail(f"{why}: log {log} replays to {str(got['logs'].get(log))[:300]}, the node showed {str(state)[:300]}")


def hold(directory):
    path = directory / "store.sqlite"
    if not path.is_file():
        raise Fail(f"no file {path}")
    lock = sqlite3.connect(path, isolation_level=None, timeout=10)
    lock.execute("BEGIN IMMEDIATE")
    return lock


def listing(directory):
    return sorted((str(p.relative_to(directory)), p.stat().st_mode & 0o777, p.read_bytes() if p.is_file() else b"")
                  for p in directory.rglob("*"))


def off():
    seen = {}
    for name, d in (("unset", None), ("empty", "")):
        n = Node(name, "a", d, interval="50", strace=True).up()
        n.open()
        for k in range(20):
            n.write(f"k{k}")
        time.sleep(1.5)
        main, syncs = n.syncs()
        found = [str(p) for d in (n.cwd, n.tmp) for p in d.rglob("*")]
        if found or syncs:
            raise Fail(f"{name}: files {found[:5]}, syncs {syncs[:3]}")
        if "store" in n.get("/api/metrics"):
            raise Fail(f"{name}: the metrics have a store")
        seen[name] = n.threads()
        if any("moirai-store" in t for t in seen[name]):
            raise Fail(f"{name}: threads {seen[name]}")
        n.stop()
    if seen["unset"] != seen["empty"]:
        raise Fail(f"unset and empty do not run the same threads: {seen}")
    n = Node("set", "a", data(), interval="50").up()
    n.open()
    n.saved()
    got = n.threads()
    if got != sorted(seen["unset"] + ["moirai-store"]):
        raise Fail(f"the threads with a directory are {got}, without {seen['unset']}: not one moirai-store more")


def held():
    d = data()
    n = Node("a", "a", d, interval="100", strace=True).up()
    n.open()
    n.saved()
    main, before = n.syncs()
    lock = hold(d)
    mark = n.store()["saved"]
    start = time.monotonic()
    for k in range(100):
        n.write(f"k{k}")
    took = time.monotonic() - start
    time.sleep(0.5)
    s = n.store()
    if s["saved"] != mark or s["queued"] < 100:
        raise Fail(f"with the writer held: {s}, {mark} were saved before")
    if took > 15:
        raise Fail(f"with the writer held, 100 edits took {took:.1f} s")
    state = n.get("/api/state")
    lock.execute("ROLLBACK")
    lock.close()
    n.saved()
    _, after = n.syncs()
    own = [x for tid, x in after[len(before):] if tid == main]
    if own:
        raise Fail(f"the event loop's thread syncs: {own[:3]}")
    if len(after) == len(before):
        raise Fail("100 edits were saved and no thread synced")
    n.stop()
    got = reader(d)
    if len(got["ops"]) != 101:
        raise Fail(f"{len(got['ops'])} op rows, not 101")
    fits(got, LOG_ID, state, "after the lock was let go")


def hour():
    d = data()
    n = Node("a", "a", d, interval=HOUR, strace=True).up()
    n.store()
    _, before = n.syncs()
    n.open()
    for k in range(100):
        n.write(f"k{k}")
    time.sleep(1.5)
    s = n.store()
    _, after = n.syncs()
    if s["saved"] != 0 or s["queued"] < 101:
        raise Fail(f"before the interval has passed: {s}")
    if len(after) != len(before):
        raise Fail(f"syncs before the interval has passed: {after[len(before):][:3]}")
    if sorted(n.get("/api/state")) != sorted(f"k{k}" for k in range(100)):
        raise Fail("the edits are not in the state")
    n.stop()
    got = reader(d)
    if got["rows"] or got["owner"] != "a":
        raise Fail(f"killed before the commit: owner {got['owner']}, {len(got['rows'])} rows")


def kill():
    d = data("before")
    n = Node("before", "a", d, interval="300").up()
    n.open()
    for k in range(5):
        n.write(f"k{k}")
    mark, state = n.saved()["saved"], n.get("/api/state")
    lock = hold(d)
    for k in range(30):
        n.write(f"late{k}")
    time.sleep(1)
    n.stop()
    lock.execute("ROLLBACK")
    lock.close()
    got = reader(d)
    if (len(got["rows"]), len(got["ops"])) != (mark, 6):
        raise Fail(f"killed before the second commit: {len(got['rows'])} rows, {len(got['ops'])} ops; {mark} rows, 6 ops were saved")
    fits(got, LOG_ID, state, "killed before the second commit")

    d = data("after")
    n = Node("after", "a", d, interval="300").up()
    n.open()
    for k in range(30):
        n.write(f"k{k}")
    mark, state = n.saved()["saved"], n.get("/api/state")
    n.stop()
    got = reader(d)
    if (len(got["rows"]), len(got["ops"])) != (mark, 31):
        raise Fail(f"killed after the commit: {len(got['rows'])} rows of {mark}, {len(got['ops'])} ops of 31")
    fits(got, LOG_ID, state, "killed after the commit")

    rng = random.Random(27)
    for i in range(6):
        d = data(f"random{i}")
        n = Node(f"random{i}", "a", d, interval="20").up()
        n.open()
        answered, mark, done = [0], [0], threading.Event()

        def edits():
            try:
                while not done.is_set():
                    n.write(f"k{answered[0]}")
                    answered[0] += 1
                    if answered[0] % 5 == 0:
                        mark[0] = n.store()["saved"]
            except (OSError, hc.HTTPException, ValueError, Fail):
                pass  # it was killed
        t = threading.Thread(target=edits)
        t.start()
        time.sleep(1 + rng.random())
        os.kill(n.pid(), 9)
        done.set()
        t.join()
        n.stop()
        got = reader(d)
        if mark[0] == 0 or answered[0] < 10:
            raise Fail(f"random kill {i}: {answered[0]} edits, saved mark {mark[0]}")
        if not mark[0] <= len(got["rows"]):
            raise Fail(f"random kill {i}: {len(got['rows'])} rows, and {mark[0]} were saved")
        # The opening op, the edits answered, and one that was not answered yet.
        if [r[4] for r in got["ops"]] != list(range(1, len(got["ops"]) + 1)) or len(got["ops"]) > answered[0] + 2:
            raise Fail(f"random kill {i}: op numbers {[r[4] for r in got['ops']][-5:]} of {answered[0]} edits")


def interval():
    n = Node("a", "a", data()).up()
    n.open()
    start, marks = time.monotonic(), set()
    for k in range(100):
        n.write(f"k{k}")
        marks.add(n.store()["saved"])
        time.sleep(max(0.0, start + 0.03 * (k + 1) - time.monotonic()))
    took = time.monotonic() - start
    last = time.monotonic()
    n.saved()
    if not 2 <= len(marks) <= took + 3:
        raise Fail(f"100 edits over {took:.1f} s were saved in {len(marks)} steps: {sorted(marks)}")
    if time.monotonic() - last > 5:
        raise Fail(f"the last edit was saved {time.monotonic() - last:.1f} s later")


def mint(mode):
    r = subprocess.run([str(A["bootstrap"]), "--mode", mode, "--label", "st27", "--founder", "a", "--member", "b"],
                       capture_output=True, text=True)
    try:
        doc = json.loads(r.stdout)
        ids = {"a": doc["founder"], **{m["seed"]: m["id"] for m in doc["members"]}}
        assert r.returncode == 0 and sorted(ids) == ["a", "b"]
    except (ValueError, KeyError, TypeError, AssertionError) as e:
        raise SetUp(f"gov_bootstrap: {e!r}; {r.stderr[-300:]}")
    bare, whole = data("genesis.json"), data("session.json")
    bare.write_text(json.dumps(doc["genesis"]))
    whole.write_text(r.stdout)
    return bare, whole, ids


def pair(mode):
    genesis, ids, env = None, {"a": "a", "b": "b"}, {}
    if mode != "off":
        genesis, whole, ids = mint(mode)
        env = {"MOIRAI_GOVERNANCE": mode, "MOIRAI_GOVERNANCE_GENESIS": str(whole)}
    ports = {w: str(free_port()) for w in "ab"}
    nodes = {}
    for w, other in (("a", "b"), ("b", "a")):
        seed = {"MOIRAI_GOV_SEED": w} if mode == "signed" else {}
        nodes[w] = Node(w, ids[w], data(f"data-{w}"), interval="200", peers=f"{ids[other]}:127.0.0.1:{ports[other]}",
                        port=ports[w], env={**env, **seed})
    a, b = (nodes[w].up() for w in "ab")
    until(lambda: all(p.get("status") == "Connected" for n in (a, b) for p in n.get("/api/peers")["peers"]) or None, "a and b connect")
    time.sleep(2)
    try:
        a.open()
        until(lambda: b.get("/api/metrics")["delivered_ops"] == 1 or None, "b never took the opening op")
        # A second log, made by a; b takes it as a state, whose ops are no rows of b.
        status, _, v = http(a.port, "POST", "/api/models", {"metamodel_id": A["ops"]["digest"]})
        if not 200 <= status < 300:
            raise Fail(f"a makes no model: {status} {v}")
        second = v["model_id"]
        status, _, v = http(b.port, "POST", "/api/models", {"metamodel_id": A["ops"]["digest"], "model_id": second})
        if not 200 <= status < 300:
            raise Fail(f"b does not join it: {status} {v}")
        for log, path in ((LOG_ID, "/api/op"), (second, f"/api/model/{second}/op")):
            until(lambda: http(b.port, "POST", path, op("b-first"))[2].get("success") or None, f"b writes in {log}")
            for k in range(10):
                a.write(f"a{k}", path)
                b.write(f"b{k}", path)
        if mode != "off":
            status, _, v = http(a.port, "POST", "/api/governance/admit", {"principal": "c" if mode == "lite" else "ab" * 32, "role": "member"})
            if mode == "lite" and status != 200:
                raise Fail(f"a admits no one: {status} {v}")
        paths = {LOG_ID: "/api/state", second: f"/api/model/{second}/state"}

        def agree():
            return all(len(a.get(p)) == 21 and a.get(p) == b.get(p) for p in paths.values()) or None
        until(agree, "a and b never agreed")
        if mode != "off":
            until(lambda: a.get("/api/governance")["heads"] == b.get("/api/governance")["heads"] or None, "G never agreed")
        if f"adopted state from {ids['a']} for log {LOG_ID}" in b.log.read_text(errors="replace"):
            raise Fail("b adopted the default log, where it should have been sent the ops")
    except Fail as e:
        raise SetUp(str(e))
    for n, logs in ((a, (LOG_ID, second)), (b, (LOG_ID,))):
        n.saved()
        states = {log: n.get(paths[log]) for log in logs}
        view = n.get("/api/governance") if mode != "off" else None
        export = n.get("/api/governance/export")["ops"] if mode != "off" else []
        metrics = {log: n.get(f"/api/model/{log}/metrics")["delivered_ops"] for log in logs}
        n.stop()
        got = reader(n.data, logs, genesis)
        if got["owner"] != n.nid:
            raise Fail(f"{n.name}: the owner is {got['owner']}")
        for log in logs:
            mine = [r for r in got["ops"] if r[2] == log]
            if len(mine) != metrics[log]:
                raise Fail(f"{n.name}: {len(mine)} rows of log {log}, {metrics[log]} ops delivered")
            if any(r[5] != (r[3] == n.nid) for r in mine) or len({r[3] for r in mine}) != 2:
                raise Fail(f"{n.name}: authors {sorted({r[3] for r in mine})}, or local is wrong")
            fits(got, log, states[log], n.name)
        gov = [r for r in got["rows"] if r[1] == "gov"]
        if len(gov) != len(export):
            raise Fail(f"{n.name}: {len(gov)} governance rows, G holds {len(export)}")
        if view and got["fold"] != [view[k] for k in ("session", "heads", "members", "invited")]:
            raise Fail(f"{n.name}: the fold replays to {str(got['fold'])[:300]}")
        if not {r[2] for r in got["rows"] if r[1] == "member"} >= set(ids.values()):
            raise Fail(f"{n.name}: member rows {[r for r in got['rows'] if r[1] == 'member']}")


def refused():
    def start(name, d, words, nid="a", interval=None, keep=True):
        before = listing(d) if d.is_dir() and os.access(d, os.X_OK | os.R_OK) else None
        n = Node(name, nid, d, interval=interval)
        try:
            code = n.child.wait(timeout=15)
        except subprocess.TimeoutExpired:
            n.stop()
            raise Fail(f"{name}: the node started")
        text = n.log.read_text(errors="replace")
        missing = [w for w in words if w not in text]
        if code == 0 or missing:
            raise Fail(f"{name}: exit {code}, the message lacks {missing}: {text[-400:]}")
        if "panicked" in text:
            raise Fail(f"{name}: it panicked: {text[-300:]}")
        if before is not None and keep and listing(d) != before:
            raise Fail(f"{name}: the directory changed")

    d = data("mine")
    n = Node("mine", "anna", d, interval="100").up()
    n.open()
    n.saved()
    start("in use", d, ["MOIRAI_DATA_DIR", str(d), "locked"], nid="anna", keep=False)
    n.write("still")
    n.saved()
    n.stop()
    start("another owner", d, ["MOIRAI_DATA_DIR", str(d), "anna", "bert"], nid="bert", keep=False)
    start("rows in it", d, ["MOIRAI_DATA_DIR", str(d), "restart"], nid="anna", keep=False)
    if len(reader(d)["ops"]) != 2:
        raise Fail("the refused starts changed the rows")
    d = data("readonly")
    d.mkdir(mode=0o500)
    start("not writable", d, ["MOIRAI_DATA_DIR", str(d), "Permission denied"])
    d = data("letter")
    d.mkdir(mode=0o700)
    (d / "store.sqlite").write_text("a letter, long enough to be a header. " * 40)
    letter = (d / "store.sqlite").read_bytes()
    start("not a store", d, ["MOIRAI_DATA_DIR", str(d), "not a store"], keep=False)
    if (d / "store.sqlite").read_bytes() != letter:
        raise Fail("the file that is no store was changed")
    d = data("open")
    d.mkdir()
    d.chmod(0o755)
    start("open to others", d, ["MOIRAI_DATA_DIR", str(d), "0755"])
    d = data("file")
    d.write_text("x")
    start("a file", d, ["MOIRAI_DATA_DIR", str(d)])
    start("no parent", data("none") / "data", ["MOIRAI_DATA_DIR", str(data("none") / "data")])
    for bad in ("soon", "-1", "1.5"):
        start(f"interval {bad}", data(f"bad{bad}"), ["MOIRAI_SAVE_INTERVAL_MS", bad], interval=bad)
    d = data("own-empty")
    n = Node("own-empty", "a", d, interval=HOUR).up()
    n.store()
    n.stop()
    n = Node("own-empty-again", "a", d, interval="100").up()  # its own directory with no row in it
    n.open()
    n.saved()


def modes():
    d = data()
    n = Node("a", "a", d, interval="50", umask=0).up()
    n.open()
    n.saved()
    got = {name: oct(mode) for name, mode, _ in listing(d)}
    if d.stat().st_mode & 0o777 != 0o700 or set(got.values()) != {"0o600"} or "store.sqlite" not in got:
        raise Fail(f"the directory is {oct(d.stat().st_mode & 0o777)}, its files {got}")


def failing():
    d = data()
    n = Node("a", "a", d, interval="100").up()
    n.open()
    n.saved()
    wal = d / "store.sqlite-wal"
    if not wal.is_file():
        raise Fail(f"no write-ahead file among {[x[0] for x in listing(d)]}")
    _, hard = resource.prlimit(n.pid(), resource.RLIMIT_FSIZE)
    mark = n.store()["saved"]
    resource.prlimit(n.pid(), resource.RLIMIT_FSIZE, (wal.stat().st_size, hard))
    for k in range(30):
        n.write(f"k{k}")
    s = until(lambda: n.store() if n.store().get("error") else None, "a commit fails and the metrics do not say it")
    time.sleep(1.5)
    n.write("more")
    s = n.store()
    lines = [x for x in n.log.read_text(errors="replace").splitlines() if "cannot save" in x]
    if s["saved"] != mark or s["queued"] < 31 or not s.get("error"):
        raise Fail(f"while commits fail: {s}, {mark} were saved before")
    if len(lines) != 1 or str(d) not in lines[0] or s["error"] not in lines[0]:
        raise Fail(f"{len(lines)} lines \"cannot save\": {lines[:3]}; the metrics say {s['error']}")
    resource.prlimit(n.pid(), resource.RLIMIT_FSIZE, (hard, hard))
    n.saved()
    if "error" in n.store():
        raise Fail(f"it is saved again, and the metrics still say {n.store()}")
    state = n.get("/api/state")
    n.stop()
    got = reader(d)
    if len(got["ops"]) != 32:
        raise Fail(f"{len(got['ops'])} op rows, not 32")
    fits(got, LOG_ID, state, "after commits failed")


CHECKS = {"off": off, "held": held, "hour": hour, "kill": kill, "interval": interval, "off_pair": lambda: pair("off"),
          "lite_pair": lambda: pair("lite"), "signed_pair": lambda: pair("signed"), "refused": refused, "modes": modes,
          "failing": failing}


def main():
    p = argparse.ArgumentParser()
    for name in ("--node", "--out", "--ops", "--descriptor", "--bootstrap"):
        p.add_argument(name, required=True, type=Path)
    p.add_argument("--reader", default="")
    p.add_argument("--only", default=",".join(CHECKS))
    args = p.parse_args()
    if os.geteuid() == 0 and {"refused", "modes"} & set(args.only.split(",")):
        print("ST27 NODES SETUP: refused and modes run as a user who is not root")
        return 2
    shutil.rmtree(args.out, ignore_errors=True)
    args.out.mkdir(parents=True)
    ops = json.loads(args.ops.read_text())
    A.update(out=args.out, node=args.node, bootstrap=args.bootstrap, reader=args.reader, ops=ops, mm=args.out / "metamodels", procs=[])
    A["mm"].mkdir()
    shutil.copy(args.descriptor, A["mm"] / "json.json")
    A["opening"] = {"Install": {"model_id": "st27", "metamodel_id": ops["digest"], "descriptor": args.descriptor.read_text()}}
    failed = False
    for name in args.only.split(","):
        A["check"] = name
        try:
            CHECKS[name]()
            print(f"ST27 nodes {name} PASS", flush=True)
        except SetUp as e:
            print(f"ST27 nodes {name} SETUP: {str(e)[:900]}", flush=True)
            return 2
        except (Fail, OSError, hc.HTTPException, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error, subprocess.TimeoutExpired) as e:
            failed = True
            where = "" if isinstance(e, Fail) else f" at line {traceback.extract_tb(e.__traceback__)[-1].lineno}"
            print(f"ST27 nodes {name} FAIL: {type(e).__name__}{where}: {str(e)[:700]}", flush=True)
        finally:
            for proc in A["procs"]:
                proc.stop()
            A["procs"].clear()
    print("ST27 NODES " + ("FAIL" if failed else "PASS"))
    return 1 if failed else 0


sys.exit(main())
