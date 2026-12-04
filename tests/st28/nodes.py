#!/usr/bin/env python3
"""ST.28 nodes (vault spec/items/ST.28.md): what a model_node with MOIRAI_DATA_DIR sends, on real
processes read over HTTP. c has the directory; a, b and d have none. Checks, each printed as
"ST28 nodes <check> PASS" or "... FAIL: <why>"; <m> is off, lite or signed:
  <m>_sent    c's writer held: c's edits, in two logs, are answered and shown at c, and reach nobody; an
              edit of a still reaches b through c; let go: everything arrives, once
  <m>_asked   c's writer held, and c's link to b cut and back twice: b, which asks c for what it lacks,
              gets no unsaved edit the first time, and gets it the second time, once it is saved
  <m>_joiner  d joins through c, which has unsaved edits: d is told that c is saving, shows none of them,
              and has everything once they are saved
  <m>_full    c's disk is full: edits go on and stay at c; past MOIRAI_UNSAVED_ROWS a's operations are not
              taken (governance operations are) and edits still are; with room again everything is
              saved, sent and taken, in two logs
  <m>_first   c starts for the first time while a and b do not answer: its edits wait for an answer, then go
  <m>_lost    c starts again under its name with an empty directory while a and b do not answer, and makes
              fewer edits than it had made: none of them, and no later one, reaches anyone; they stay at c
              and in its file
  <m>_lost_more  the same, with more edits than it had made
  kill        SIGKILL with edits unsaved: nobody has one and the file has none; five kills at a random moment:
              the file holds every operation of c that a holds
  bytes       MOIRAI_UNSAVED_BYTES, as the rows in <m>_full (off)
  created     a log that c made itself waits for no answer (off)
  start       start refusals: a store file that cannot be written, and limits that are no number
Every edit must answer within EDIT seconds, whatever the disk does. Prints "ST28 NODES PASS" or
"ST28 NODES FAIL"; exit 0, 1, or 2 on a set-up error. --only picks checks. Run it as a user who is not
root, in a network namespace with only loopback. The rig is ST.27's (tests/st27/nodes.py).
"""
import argparse, contextlib, http.client as hc, json, os, random, resource, shutil, signal, sqlite3, subprocess, sys, threading, time, traceback
from pathlib import Path

HERE = Path(__file__).resolve().parent
RIG = HERE.parent / "st27" / "nodes.py"
text, end = RIG.read_text(), "\nsys.exit(main())\n"
assert text.endswith(end)  # ST.27's file runs when imported, so its last line is left out
rig = {"__file__": str(RIG), "__name__": "st27_rig"}
exec(compile(text[: -len(end)], str(RIG), "exec"), rig)
A, Node, data, hold, http, listing, op, reader, until = (rig[k] for k in ("A", "Node", "data", "hold", "http", "listing", "op", "reader", "until"))
Fail, SetUp, LOG_ID, free_port, HOUR = (rig[k] for k in ("Fail", "SetUp", "LOG_ID", "free_port", "HOUR"))
EDIT = 2.0
MODES = ("off", "lite", "signed")


def claim(ok, why):
    if not ok:
        raise Fail(why)


@contextlib.contextmanager
def set_up():
    """What fails in here is the rig, not the claim."""
    try:
        yield
    except Fail as e:
        raise SetUp(str(e))


class Rig:
    """The nodes of one check. names: who is a member (and, governed, whose edits are taken)."""

    def __init__(self, mode, names="abc"):
        self.mode, self.ids, self.env, self.nodes = mode, {w: w for w in names}, {}, {}
        self.ports = {w: str(free_port()) for w in names}
        if mode != "off":
            cmd = [str(A["bootstrap"]), "--mode", mode, "--label", "st28", "--founder", names[0]]
            for w in names[1:]:
                cmd += ["--member", w]
            r = subprocess.run(cmd, capture_output=True, text=True)
            try:
                doc = json.loads(r.stdout)
                self.ids = {names[0]: doc["founder"], **{m["seed"]: m["id"] for m in doc["members"]}}
                assert r.returncode == 0 and sorted(self.ids) == sorted(names)
            except (ValueError, KeyError, TypeError, AssertionError) as e:
                raise SetUp(f"gov_bootstrap: {e!r}; {r.stderr[-300:]}")
            whole = data("session.json")
            whole.write_text(r.stdout)
            self.env = {"MOIRAI_GOVERNANCE": mode, "MOIRAI_GOVERNANCE_GENESIS": str(whole)}

    def start(self, w, peers, directory=None, interval="100", name=None, env=None):
        seed = {"MOIRAI_GOV_SEED": w} if self.mode == "signed" else {}
        n = Node(name or w, self.ids[w], directory, interval=interval if directory else None, port=self.ports[w],
                 peers=",".join(f"{self.ids[p]}:127.0.0.1:{self.ports[p]}" for p in peers), env={**self.env, **seed, **(env or {})})
        n.up()
        self.nodes[w] = n
        return n

    def mesh(self):
        def ok(n):
            listed = {p["id"]: p["status"] for p in n.get("/api/peers")["peers"]}
            return all(listed.get(o.nid) == "Connected" for o in self.nodes.values() if o is not n)
        until(lambda: all(ok(n) for n in self.nodes.values()) or None, "the nodes do not connect")

    def trio(self, env=None, interval="100"):
        """a, b and c connected, a's opening op everywhere, c knowing that a and b hold nothing of c."""
        with set_up():
            for w in "abc":
                self.start(w, [p for p in "abc" if p != w], data("data-c") if w == "c" else None, interval, env=env if w == "c" else None)
            self.mesh()
            a, b, c = (self.nodes[w] for w in "abc")
            a.open()
            for n in (b, c):
                until(lambda: count(n, a) == 1 or None, f"{n.name} never took the opening op")
            edit(c, "c-first")
            for n in (a, b):
                until(lambda: "c-first" in keys(n) or None, f"c's first edit never reached {n.name}")
        return a, b, c

    def second(self, maker="c"):
        """A second log, made by one node and joined by the others."""
        with set_up():
            status, _, v = http(self.nodes[maker].port, "POST", "/api/models", {"metamodel_id": A["ops"]["digest"]})
            if not 200 <= status < 300:
                raise SetUp(f"{maker} makes no model: {status} {v}")
            log = v["model_id"]
            for w, n in self.nodes.items():
                if w != maker:
                    status, _, v = http(n.port, "POST", "/api/models", {"metamodel_id": A["ops"]["digest"], "model_id": log})
                    if not 200 <= status < 300:
                        raise SetUp(f"{w} does not join it: {status} {v}")
            for w, n in self.nodes.items():
                until(lambda: write_once(n, f"{w}-second", log) or None, f"{w} writes nothing in the second log")
            want = sorted(f"{w}-second" for w in self.nodes)
            until(lambda: all(keys(n, log) == want for n in self.nodes.values()) or None, "the second log never agreed")
        return log

    def agree(self, log, want, why, nodes=None):
        """Every node shows exactly these keys, the same state and the same counts, and dropped nothing."""
        nodes = nodes or list(self.nodes.values())
        want = sorted(want)
        try:
            until(lambda: all(keys(n, log) == want for n in nodes) or None, why)
        except Fail as e:
            raise Fail(f"{e}; " + "; ".join(f"{n.name} lacks {sorted(set(want) - set(keys(n, log)))[:5]}, has beside {sorted(set(keys(n, log)) - set(want))[:5]}" for n in nodes))
        until(lambda: len({json.dumps([n.get(f"/api/model/{log}/state"), counts(n, log)], sort_keys=True) for n in nodes}) == 1 or None, f"{why}: not the same state or counts")
        for n in nodes:
            m = n.get(f"/api/model/{log}/metrics")
            claim("lost_ops" not in m and m["pending_ops"] == 0, f"{why}: {n.name} dropped {m.get('lost_ops')}, waits for {m['pending_ops']}")


def path(log):
    return f"/api/model/{log}"


def keys(n, log=LOG_ID):
    return sorted(n.get(path(log) + "/state") or {})  # null before the log is opened


def counts(n, log=LOG_ID):
    return n.get(path(log) + "/version")


def count(n, author, log=LOG_ID):
    """How many operations of that author n has delivered in that log."""
    return counts(n, log).get(author.nid, 0)


def unsent(n):
    got = n.store().get("unsent")
    if not isinstance(got, int):
        raise Fail(f"{n.name}'s metrics have no store.unsent: {n.store()}")
    return got


def write_once(n, key, log):
    status, _, v = http(n.port, "POST", path(log) + "/op", op(key))
    return status == 200 and isinstance(v, dict) and v.get("success") is True


def edit(n, key, log=LOG_ID):
    """One edit: answered in time, and shown at once."""
    start = time.monotonic()
    n.write(key, path(log) + "/op")
    took = time.monotonic() - start
    claim(took <= EDIT, f"{n.name}'s edit {key[:20]} took {took:.1f} s")
    claim(key in keys(n, log), f"{n.name} does not show its edit {key[:20]}")


def batch(n, names, log=LOG_ID):
    start = time.monotonic()
    status, _, v = http(n.port, "POST", path(log) + "/ops", {"ops": [op(k) for k in names]})
    took = time.monotonic() - start
    claim(status == 200 and v.get("outcome") == "applied", f"{n.name} refuses a batch: {status} {str(v)[:200]}")
    claim(took <= EDIT, f"{n.name}'s batch took {took:.1f} s")
    claim(set(names) <= set(keys(n, log)), f"{n.name} does not show its batch")


def link(n, verb, other):
    status, _, v = http(n.port, "POST", f"/api/{verb}/{other.nid}")
    if status != 200 or not v.get("success"):
        raise SetUp(f"{n.name} does not {verb} {other.name}: {status} {v}")


def settled(n):
    """Everything n made is saved and sent."""
    until(lambda: n.store()["queued"] == 0 and unsent(n) == 0 or None, f"{n.name}: not everything is saved and sent")


def release(lock):
    lock.execute("ROLLBACK")
    lock.close()


def no_room(n):
    """n's files cannot grow: its next commit fails. Answers the old limit."""
    wal = n.data / "store.sqlite-wal"
    if not wal.is_file():
        raise SetUp(f"no write-ahead file among {[x[0] for x in listing(n.data)]}")
    _, hard = resource.prlimit(n.pid(), resource.RLIMIT_FSIZE)
    resource.prlimit(n.pid(), resource.RLIMIT_FSIZE, (wal.stat().st_size, hard))
    return hard


def room(n, hard):
    resource.prlimit(n.pid(), resource.RLIMIT_FSIZE, (hard, hard))


def sent(mode):
    r = Rig(mode)
    a, b, c = r.trio()
    second = r.second()
    logs = (LOG_ID, second)
    with set_up():
        c.saved()
        until(lambda: all(count(n, c, log) == count(c, c, log) for n in (a, b) for log in logs) or None, "a and b lack an edit of c")
    before = {log: count(c, c, log) for log in logs}
    lock = hold(c.data)
    late = [f"late{k}" for k in range(5)]
    for log in logs:
        for k in late[:3]:
            edit(c, k, log)
        batch(c, late[3:], log)
    link(a, "pause", b)
    link(b, "pause", a)
    edit(a, "a-relayed")
    with set_up():
        until(lambda: "a-relayed" in keys(c) or None, "c never took a's edit")
    link(b, "pause", c)
    link(b, "resume", c)  # b asks c for what it lacks
    until(lambda: "a-relayed" in keys(b) or None, "a's edit does not reach b through c while c saves")
    time.sleep(1.5)
    for log in logs:
        for n in (a, b):
            claim(count(n, c, log) == before[log] and not set(late) & set(keys(n, log)), f"{n.name} holds {count(n, c, log)} operations of c, {before[log]} were saved ({log})")
            claim(n.get(path(log) + "/metrics")["pending_ops"] == 0, f"{n.name} holds an operation of c that waits for an earlier one")
    claim(unsent(c) == 10, f"c made 10 edits that are not saved, and shows {c.store()}")
    release(lock)
    settled(c)
    link(a, "resume", b)
    link(b, "resume", a)
    for log in logs:
        mine = ["a-relayed", "c-first"] if log == LOG_ID else [f"{w}-second" for w in "abc"]
        r.agree(log, mine + late, "after c's writer was let go")
    listed = json.dumps(a.get("/api/operations"))
    claim(all(listed.count(json.dumps(k)) == 1 for k in late), f"a received c's edits {[listed.count(json.dumps(k)) for k in late]} times")


def asked(mode):
    r = Rig(mode)
    a, b, c = r.trio()
    with set_up():
        settled_or_saved(c)
    before = count(b, c)
    lock = hold(c.data)
    link(c, "pause", b)  # a frame that c sends now does not go to b
    edit(c, "late")
    link(c, "resume", b)  # c asks b; b sees that c has more, and asks back
    time.sleep(2)
    claim(count(b, c) == before, f"b asked c and holds {count(b, c)} operations of c, {before} were saved")
    link(c, "pause", b)
    release(lock)
    until(lambda: "late" in keys(a) or None, "c's edit does not reach a once it is saved")
    link(c, "resume", b)
    r.agree(LOG_ID, ["c-first", "late"], "after the link came back")
    settled(c)


def settled_or_saved(n):
    """As settled, for the set-up of a check: the base has no store.unsent."""
    until(lambda: n.store()["queued"] == 0 and n.store().get("unsent", 0) == 0 or None, f"{n.name}: not everything is saved")


def joiner(mode):
    r = Rig(mode, "cd")
    with set_up():
        c = r.start("c", [], data("data-c"))
        c.open()
        for k in range(3):
            c.write(f"early{k}")
        c.saved()
    before = count(c, c)
    lock = hold(c.data)
    edit(c, "late0")
    edit(c, "late1")
    with set_up():
        d = r.start("d", "c")
    for k in range(14):  # 7 s: d asks every 2 s
        time.sleep(0.5)
        claim(count(d, c) <= before and not any(k.startswith("late") for k in keys(d)), f"d holds {count(d, c)} operations of c, {before} were saved")
        if k % 4 == 0:
            edit(c, f"late{2 + k}")
    told = [x for x in d.log.read_text(errors="replace").splitlines() if "will not serve a state transfer" in x]
    claim(any("saving" in x for x in told), f"c never told d that it is saving: {told[:2]}")
    want = keys(c)
    release(lock)
    r.agree(LOG_ID, want, "after c's writer was let go")
    until(lambda: write_once(d, "from-d", LOG_ID) or None, "d, which has joined, writes nothing")
    edit(c, "after")
    r.agree(LOG_ID, want + ["from-d", "after"], "after d has joined")
    settled(c)


def full(mode):
    r = Rig(mode, "abc" if mode == "off" else "abcz")
    a, b, c = r.trio(env={"MOIRAI_UNSAVED_ROWS": "30"})
    second = r.second()
    with set_up():
        c.saved()
        c.store()
    logs = (LOG_ID, second)
    want = {LOG_ID: ["c-first"], second: [f"{w}-second" for w in "abc"]}
    before = {log: count(c, c, log) for log in logs}
    mark = c.store()["saved"]
    hard = no_room(c)
    for log in logs:
        for k in range(5):
            edit(c, f"c{k}", log)
        edit(a, "a-below", log)
        want[log] += [f"c{k}" for k in range(5)] + ["a-below"]
        until(lambda: "a-below" in keys(c, log) or None, "below the limit c does not take a's edit")
    until(lambda: c.store().get("error"), "a commit fails and the metrics do not say it")
    claim("full" not in c.store(), f"below the limit c says it is full: {c.store()}")
    for k in range(30):
        edit(c, f"past{k}")
        want[LOG_ID].append(f"past{k}")
    had = {log: count(c, a, log) for log in logs}
    for log in logs:
        for k in range(8):
            edit(a, f"a-past{k}", log)
            want[log].append(f"a-past{k}")
        until(lambda: f"a-past7" in keys(b, log) or None, "b does not take a's edits")
    time.sleep(2)
    for log in logs:
        claim(count(c, a, log) == had[log], f"past the limit c took {count(c, a, log) - had[log]} operations of a ({log})")
    for k in range(5):
        edit(c, f"still{k}", second)
        want[second].append(f"still{k}")
    s = c.store()
    claim(isinstance(s.get("full"), str) and "30" in s["full"], f"past the limit of 30 rows the metrics do not say it: {s}")
    claim(s["saved"] == mark and s["queued"] >= 47, f"while commits fail: {s}, {mark} were saved before")
    lines = [x for x in c.log.read_text(errors="replace").splitlines() if "not taking operations from others" in x]
    claim(len(lines) == 1 and "30" in lines[0], f"{len(lines)} lines \"not taking operations from others\": {lines[:2]}")
    claim(unsent(c) == 45, f"c made 45 edits that are not saved, and shows {s}")
    for log in logs:
        for n in (a, b):
            claim(count(n, c, log) == before[log], f"{n.name} holds {count(n, c, log)} operations of c, {before[log]} were saved")
    if mode != "off":
        status, _, v = http(a.port, "POST", "/api/governance/revoke", {"principal": r.ids["z"]})
        with set_up():
            claim(status == 200 and v.get("success"), f"a revokes no one: {status} {v}")
        until(lambda: c.get("/api/governance")["heads"] == a.get("/api/governance")["heads"] or None, "past the limit c takes no governance operation")
    room(c, hard)
    settled(c)
    for log in logs:
        r.agree(log, want[log], "after there was room again")
    s = c.store()
    claim("full" not in s and "error" not in s, f"everything is saved, and the metrics still say {s}")
    edit(a, "a-after")
    edit(c, "c-after")
    r.agree(LOG_ID, want[LOG_ID] + ["a-after", "c-after"], "after there was room again, later edits")
    settled(c)
    c.stop()
    rows = reader(c.data)["ops"]
    claim(len(rows) == len({tuple(x[2:5]) for x in rows}) and sum(x[5] for x in rows if x[2] == LOG_ID) == count(a, c), f"c's file holds {len(rows)} rows")


def bytes_():
    r = Rig("off")
    a, b, c = r.trio(env={"MOIRAI_UNSAVED_BYTES": "20000"})
    with set_up():
        c.saved()
    lock = hold(c.data)
    edit(c, "small")
    edit(a, "a-below")
    until(lambda: "a-below" in keys(c) or None, "below the limit c does not take a's edit")
    long = [f"{k}" + "x" * 5000 for k in range(6)]
    for k in long:
        edit(c, k)
    edit(a, "a-past")
    until(lambda: "a-past" in keys(b) or None, "b does not take a's edit")
    time.sleep(1.5)
    claim("a-past" not in keys(c), "past the limit of bytes c took a's edit")
    claim("20000" in str(c.store().get("full")), f"past the limit of 20000 bytes the metrics do not say it: {c.store()}")
    edit(c, "still")
    release(lock)
    settled(c)
    r.agree(LOG_ID, ["c-first", "small", "a-below", "a-past", "still"] + long, "after c's writer was let go")


def freeze(*nodes):
    for n in nodes:
        os.kill(n.pid(), signal.SIGSTOP)


def thaw(*nodes):
    for n in nodes:
        os.kill(n.pid(), signal.SIGCONT)


def first(mode):
    r = Rig(mode)
    with set_up():
        a, b = r.start("a", "bc"), r.start("b", "ac")
        until(lambda: any(p["status"] == "Connected" for p in a.get("/api/peers")["peers"]) or None, "a and b do not connect")
        a.open()
        until(lambda: count(b, a) == 1 or None, "b never took the opening op")
        edit(a, "a-first")
        until(lambda: "a-first" in keys(b) or None, "b never took a's edit")
    freeze(a, b)
    with set_up():
        c = r.start("c", "ab", data("data-c"))
        c.open()
    edit(c, "n0")
    edit(c, "n1")
    c.saved()
    time.sleep(0.5)
    claim(unsent(c) == 3, f"nobody has answered c, which made 3 operations, and it shows {c.store()}")
    thaw(a, b)
    r.agree(LOG_ID, ["a-first", "n0", "n1"], "after a and b answered")
    settled(c)
    claim("data_lost" not in c.get("/api/metrics"), "c lost nothing and warns")
    edit(c, "n2")
    r.agree(LOG_ID, ["a-first", "n0", "n1", "n2"], "a later edit of c")


def lost(mode, more):
    """c made 3 operations; its new life makes 2, or 5, before anyone answers."""
    r = Rig(mode, "abcd")
    d = data("data-c")
    with set_up():
        a, b = r.start("a", "bcd"), r.start("b", "acd")
        c = r.start("c", "ab", d)
        until(lambda: count(c, a) == 0 or None, "c")
        a.open()
        for n in (b, c):
            until(lambda: count(n, a) == 1 or None, f"{n.name} never took the opening op")
        for k in range(3):
            edit(c, f"old{k}")
        for n in (a, b):
            until(lambda: count(n, c) == 3 or None, f"{n.name} never took c's edits")
    freeze(a, b)
    c.stop()
    shutil.move(d, data("data-c-lost"))
    with set_up():
        c = r.start("c", "ab", d, name="c-again")
        c.open()
    new = [f"new{k}" for k in range(4 if more else 1)]
    for k in new:
        edit(c, k)
    c.saved()
    thaw(a, b)

    def quiet(nodes, what):
        for n in nodes:
            claim(not any(k.startswith(("new", "after")) for k in keys(n)), f"{what}: {n.name} shows an edit of c's new life")
            claim(count(n, c) <= 3, f"{what}: {n.name} holds {count(n, c)} operations of c, not its 3 old ones")
            m = n.get(path(LOG_ID) + "/metrics")
            claim("lost_ops" not in m, f"{what}: {n.name} received operations of c and dropped them: {m.get('lost_ops')}")
    # Signed, only a member's signed edit proves to c that its old operations exist.
    time.sleep(4)
    quiet((a, b), "before anything proved the loss")
    edit(a, "a-proof")
    until(lambda: c.get("/api/metrics").get("data_lost", {}).get("shown") == 3 or None, "c does not notice that it lost its data")
    until(lambda: c.get("/api/health").get("data_lost") or None, "c's health answer does not say it")
    time.sleep(2)
    quiet((a, b), "once c noticed")
    edit(c, "after")
    time.sleep(2)
    quiet((a, b), "after the next edit")
    claim(c.get("/api/health")["replica_id"] == r.ids["c"], "c has another name")
    claim(unsent(c) == len(new) + 2, f"c holds {len(new) + 2} operations back and shows {c.store()}")
    claim(set(new + ["after"]) <= set(keys(c)), "c does not show its edits")
    with set_up():
        n = r.start("d", "c")
    time.sleep(5)
    quiet((n,), "joined through c")
    edit(a, "a-more")  # the others go on
    until(lambda: "a-more" in keys(b) or None, "b does not take a's edit")
    quiet((a, b), "at the end")
    claim({f"old{k}" for k in range(3)} <= set(keys(a)), "a lost c's old edits")
    c.saved()
    c.stop()
    # Not the reader: a's later edits name c's old operations, whose numbers c's new ones have here.
    file = sqlite3.connect(d / "store.sqlite")
    mine = file.execute("SELECT count(*) FROM entries WHERE kind = 'op' AND author = ? AND local", [r.ids["c"]]).fetchone()[0]
    file.close()
    claim(mine == len(new) + 2, f"c's file holds {mine} operations of its new life, it made {len(new) + 2}")


def created():
    """c, alone: what it makes in a log of its own waits for nobody."""
    r = Rig("off", "c")
    with set_up():
        c = r.start("c", [], data("data-c"))
        status, _, v = http(c.port, "POST", "/api/models", {"metamodel_id": A["ops"]["digest"]})
        if not 200 <= status < 300:
            raise SetUp(f"c makes no model: {status} {v}")
    edit(c, "mine", v["model_id"])
    claim(count(c, c, v["model_id"]) >= 2, "set-up: c made no operation in it")
    settled(c)


def kill():
    r = Rig("off")
    a, b, c = r.trio()
    with set_up():
        c.saved()
    before = count(a, c)
    lock = hold(c.data)
    for k in range(5):
        edit(c, f"late{k}")
    time.sleep(1.5)
    c.stop()
    release(lock)
    time.sleep(0.5)
    own = lambda directory: [x[4] for x in reader(directory)["ops"] if x[2] == LOG_ID and x[5]]
    claim(own(c.data) == list(range(1, before + 1)), f"killed before the commit: the file holds {own(c.data)} of c, {before} were saved")
    for n in (a, b):
        claim(count(n, c) == before, f"killed before the commit: {n.name} holds {count(n, c)} operations of c, {before} were saved")
    for n in (a, b):
        n.stop()
    rng = random.Random(28)
    home = A["check"]
    for i in range(5):
        A["check"] = f"{home}/random{i}"
        r = Rig("off")
        a, b, c = r.trio(interval="300")
        answered, done = [0], threading.Event()

        def edits():
            try:
                while not done.is_set():
                    c.write(f"k{answered[0]}")
                    answered[0] += 1
            except (OSError, hc.HTTPException, ValueError, Fail):
                pass  # it was killed
        t = threading.Thread(target=edits)
        t.start()
        time.sleep(1.5 + rng.random())
        os.kill(c.pid(), 9)
        done.set()
        t.join()
        c.stop()
        time.sleep(1)
        rows = own(c.data)
        with set_up():
            claim(answered[0] >= 10 and max(count(n, c) for n in (a, b)) >= 2, f"random kill {i}: {answered[0]} edits, a holds {count(a, c)}")
        claim(rows == list(range(1, len(rows) + 1)), f"random kill {i}: c's numbers in the file are {rows[-5:]}")
        for n in (a, b):
            claim(count(n, c) <= len(rows), f"random kill {i}: {n.name} holds {count(n, c)} operations of c, its file {len(rows)}")
        for n in (a, b):
            n.stop()
    A["check"] = home


def start():
    def refused(name, d, words, env=None):
        n = Node(name, "a", d, interval="100", env=env)
        try:
            code = n.child.wait(timeout=15)
        except subprocess.TimeoutExpired:
            n.stop()
            raise Fail(f"{name}: the node started")
        said = n.log.read_text(errors="replace")
        claim(code != 0 and all(w in said for w in words) and "panicked" not in said, f"{name}: exit {code}, {words} wanted: {said[-400:]}")

    d = data("store")
    n = Node("made", "a", d, interval=HOUR)
    with set_up():
        n.up()
        n.store()
    n.stop()
    d.joinpath("store.sqlite").chmod(0o400)
    refused("not writable", d, ["MOIRAI_DATA_DIR", str(d), "store.sqlite", "Permission denied"])
    for name in ("MOIRAI_UNSAVED_ROWS", "MOIRAI_UNSAVED_BYTES"):
        for bad in ("many", "-1", "1.5"):
            refused(f"{name}-{bad}", data(f"{name}{bad}"), [name, bad], env={name: bad})


CHECKS = {"start": start, "kill": kill, "bytes": bytes_, "created": created}
for m in MODES:
    for name, check in (("sent", sent), ("asked", asked), ("joiner", joiner), ("full", full), ("first", first),
                        ("lost", lambda m: lost(m, False)), ("lost_more", lambda m: lost(m, True))):
        CHECKS[f"{m}_{name}"] = lambda check=check, m=m: check(m)


def main():
    p = argparse.ArgumentParser()
    for name in ("--node", "--out", "--ops", "--descriptor", "--bootstrap"):
        p.add_argument(name, required=True, type=Path)
    p.add_argument("--reader", required=True)
    p.add_argument("--only", default=",".join(CHECKS))
    args = p.parse_args()
    if os.geteuid() == 0:
        print("ST28 NODES SETUP: run it as a user who is not root")
        return 2
    shutil.rmtree(args.out, ignore_errors=True)
    args.out.mkdir(parents=True)
    ops = json.loads(args.ops.read_text())
    A.update(out=args.out, node=args.node, bootstrap=args.bootstrap, reader=args.reader, ops=ops, mm=args.out / "metamodels", procs=[])
    A["mm"].mkdir()
    shutil.copy(args.descriptor, A["mm"] / "json.json")
    A["opening"] = {"Install": {"model_id": "st28", "metamodel_id": ops["digest"], "descriptor": args.descriptor.read_text()}}
    failed = False
    for name in args.only.split(","):
        A["check"] = name
        try:
            CHECKS[name]()
            print(f"ST28 nodes {name} PASS", flush=True)
        except SetUp as e:
            print(f"ST28 nodes {name} SETUP: {str(e)[:900]}", flush=True)
            return 2
        except (Fail, OSError, hc.HTTPException, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error, subprocess.TimeoutExpired) as e:
            failed = True
            where = "" if isinstance(e, Fail) else f" at line {traceback.extract_tb(e.__traceback__)[-1].lineno}"
            print(f"ST28 nodes {name} FAIL: {type(e).__name__}{where}: {str(e)[:700]}", flush=True)
        finally:
            for proc in A["procs"]:
                proc.stop()
            A["procs"].clear()
    print("ST28 NODES " + ("FAIL" if failed else "PASS"))
    return 1 if failed else 0


sys.exit(main())
