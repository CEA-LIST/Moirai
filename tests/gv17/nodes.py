#!/usr/bin/env python3
"""GV.17 nodes (vault spec/items/GV.17.md): the signed history that a model_node writes under
MOIRAI_HISTORY_DIR, on real processes. Checks, each printed as "GV17 nodes <check> PASS" or "... FAIL: <why>":
  run         DT.35's schedule (moirai-detune archive/detune-integration-d300ea1, dt35_history_capture_l2): b makes a
              model; a and c join and write; one copy of an operation comes unsigned and is refused; two operations
              are held, then released by a governance operation; a checkpoint after 10 s; 70 edits in one batch, a
              checkpoint after 64; SIGTERM. The records are in the order of application. Default logs that a node
              made are written, joined logs are not
  survived    an operation whose fence a survivor lifts is written as fence-admit
  held        SQLite's write lock is held by this script: 85 edits answer, no line and no checkpoint appears; let
              go, both do; held again and SIGKILL: no line without its row
  kill        six SIGKILLs at a random moment under batches of 70: no line without its row, every checkpoint is
              right; the next start completes the lines from the rows, mends a torn last line, and refuses a line
              that is not its row's
  pair_kill   SIGKILL between a .bin and its .sig: the pairs before are right; the next start writes the .sig
  loop        the event loop's thread never touches the history directory
  full        the history directory is full: edits answer, are sent and are saved; capture_invariant_broken says so
              with the cause; no later line or checkpoint; another model is written once there is room; exit 0
  readonly    the history directory is read-only: the same for a checkpoint that cannot be made, and for a new model
  term_off, term_signed   SIGTERM with nothing saved yet: all is saved and sent, the last checkpoint covers every
              record, exit 0
  term_busy   SIGTERM while edits come in: every edit that was answered is saved and in the history, exit 0
  term_full_off, term_full_signed   SIGTERM with the disk full: an exit that is not 0, and how many edits were not saved
  drain       40,000 edits are queued while the disk is full; with room again every new edit answers in time and the
              queue is sent; again with 3,000, and then the other node holds every edit once, within 60 s
  audit_only  no MOIRAI_DATA_DIR: lines and checkpoints, no other file, and no edit is held back
  refused     start refusals, with their cause
  modes       under umask 000 the directories are 0700 and the files 0600
  nothing     neither variable set: no file, no key, and SIGTERM ends the node as before
Every edit must answer within 2 s. Prints "GV17 NODES PASS" or "GV17 NODES FAIL"; exit 0, 1, or 2 on a set-up error.
--only picks checks. Run it in a network namespace with only loopback: loop and pair_kill use strace on a running
process, which needs root in that namespace; the others run as a user who is not root. --small is an empty
directory on a file system of 2 MiB, for full. The rig is ST.28's (tests/st28/nodes.py); the record format is read
by note 28's own script (dt28_vectors.py), which no part of the node shares.
"""
import argparse, collections, hashlib, http.client as hc, importlib.util, json, os, random, re, shutil, signal, sqlite3, subprocess, sys, threading, time, traceback
from pathlib import Path

sys.dont_write_bytecode = True  # the earlier items' folders must gain no file
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "gv08"))
from fail_closed import Proxy  # noqa: E402 (GV.08's)

spec = importlib.util.spec_from_file_location("dt28", HERE / "dt28_vectors.py")
F = importlib.util.module_from_spec(spec)
spec.loader.exec_module(F)

RIG = HERE.parent / "st28" / "nodes.py"
text, end = RIG.read_text(), "\nsys.exit(main())\n"
assert text.endswith(end)  # ST.28's file runs when imported, so its last line is left out
rig = {"__file__": str(RIG), "__name__": "st28_rig"}
exec(compile(text[: -len(end)], str(RIG), "exec"), rig)
A, Rig, Node, data, hold, http, listing, op, until, claim, set_up = (rig[k] for k in (
    "A", "Rig", "Node", "data", "hold", "http", "listing", "op", "until", "claim", "set_up"))
keys, count, edit, batch, link, release, no_room, room, path, settled_or_saved = (rig[k] for k in (
    "keys", "count", "edit", "batch", "link", "release", "no_room", "room", "path", "settled_or_saved"))
Fail, SetUp, LOG_ID, HOUR, EDIT = (rig[k] for k in ("Fail", "SetUp", "LOG_ID", "HOUR", "EDIT"))
HISTORY = "MOIRAI_HISTORY_DIR"
NO_LOG = {"LOG_ID": "none"}  # the wrapper of A["node"] unsets it: the node makes its default log
FOR_A_START, FOR_AN_END, ALL_THERE = 20, 25, 60


# ---- The files

def rows(directory, log):
    """The operations that are saved, in order: (author, seq, local, survived, heads, frame)."""
    file = sqlite3.connect(f"file:{directory}/store.sqlite?mode=ro", uri=True, timeout=10)
    got = file.execute("SELECT author, seq, local, survived, heads, body FROM entries WHERE kind = 'op' AND log = ? ORDER BY n", [log]).fetchall()
    file.close()
    return got


class Export:
    """The files of one log, read once. Lines first: a row is there before its line."""

    def __init__(self, root, log, directory=None):
        self.dir, self.log = root / log, log
        claim(self.dir.is_dir(), f"no directory {log} in the history directory, which holds {sorted(p.name for p in root.iterdir()) if root.is_dir() else None}")
        self.names = sorted(p.name for p in self.dir.iterdir())
        claim("records.jsonl" in self.names, f"no records.jsonl among {self.names}")
        self.numbers = {}
        for name in self.names:
            m = re.fullmatch(r"checkpoint-([1-9][0-9]*)\.(bin|sig)", name)
            claim(m or name == "records.jsonl", f"{log}: an unexpected file {name}")
            if m:
                self.numbers.setdefault(int(m[1]), {})[m[2]] = (self.dir / name).read_bytes()
        *lines, self.torn = (self.dir / "records.jsonl").read_bytes().split(b"\n")
        self.recs = []
        for i, line in enumerate(lines, 1):
            try:
                rec = F.parse_line(line)
            except F.Reject as e:
                raise Fail(f"{log}: line {i}: {e}: {line[:200]!r}")
            claim(F.json_line(rec, rec["link"]) == line + b"\n", f"{log}: line {i} has other bytes than format 1: {line[:200]!r}")
            self.recs.append(rec)
        self.raw = [line + b"\n" for line in lines]
        self.rows = rows(directory, log) if directory else None

    def pairs(self):
        """The numbers of the checkpoints that have both files."""
        return sorted(n for n, files in self.numbers.items() if len(files) == 2)

    def last(self):
        return max(self.pairs(), default=0)

    def keys(self, n=None):
        """The key that each of the first n records writes, None for another operation."""
        out = []
        for rec in self.recs[:n]:
            o = json.loads(F.parse_preimage(rec["preimage"])["op"])
            out.append(o["Instance"]["Variant"][1]["Field"][1]["Map"]["Update"]["key"]["Str"] if "Instance" in o else None)
        return out


def judge(root, log, recorder, session, directory=None, half=False, whole=False, fence=False, heads=()):
    """Reads one log's export and judges it against its rows, when it has a store, and against note 28."""
    x = Export(root, log, directory)
    at = f"{log}"
    prev = F.link0(log, bytes.fromhex(recorder))
    for i, rec in enumerate(x.recs, 1):
        pre = F.parse_preimage(rec["preimage"])
        prev = F.link_next(prev, F.record_bytes(rec))
        author = rec["author"].hex()
        claim(rec["link"] == prev and rec["index"] == i and rec["log_id"] == pre["log_id"] == log and pre["origin"] == author
              and rec["op_digest"] == F.sha(rec["preimage"]), f"{at}: record {i} is not linked, numbered or bound to the log: {rec['index']}")
        verified(rec["author"], rec["signature"], rec["preimage"], f"{at}: record {i}")
        if x.rows is None:
            continue
        claim(i <= len(x.rows), f"{at}: line {i} has no row: {len(x.rows)} rows are saved")
        who, seq, local, survived, row_heads, frame = x.rows[i - 1]
        event, cut = json.loads(frame)["payload"]["Governed"]
        want = {"issue": "local" if local else "remote", "admission": "local-ungated" if local else "fence-admit" if survived else "gate-admit",
                "author": who, "signature": cut["signature"], "heads": sorted(row_heads.split("\n"))}
        got = {"issue": rec["issue"], "admission": rec["admission"], "author": author,
               "signature": F.base64.b64encode(rec["author"] + rec["signature"]).decode(), "heads": [h.hex() for h in rec["receiver_heads"]]}
        claim(want == got, f"{at}: record {i} is {got}, its row is {want}")
        claim(pre["seq"] == seq and json.loads(pre["op"]) == event["op"] and sorted(pre["gref"]) == sorted(map(F.base64.b64decode, cut["gref"])),
              f"{at}: record {i} is not the operation of its row ({who[:8]} {seq})")
        claim(not local or pre["gref"] == rec["receiver_heads"], f"{at}: own record {i} names other heads than it was made at")
    if whole:
        claim(not x.torn and (x.rows is None or len(x.recs) == len(x.rows)), f"{at}: {len(x.recs)} lines (torn: {bool(x.torn)}) of {x.rows and len(x.rows)} rows")
    for n, files in x.numbers.items():
        claim("bin" in files, f"{at}: checkpoint-{n}.sig has no .bin")
        if "sig" not in files:
            claim(half and n == max(x.numbers), f"{at}: checkpoint-{n}.bin has no .sig")
            continue
        checkpoint(x, n, files, recorder, session, fence, heads)
    return x


def verified(key, signature, message, what):
    try:
        F.Ed25519PublicKey.from_public_bytes(key).verify(signature, message)
    except (F.InvalidSignature, ValueError):
        raise Fail(f"{what}: the signature does not verify")


def jcs(v):
    return json.dumps(v, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def checkpoint(x, n, files, recorder, session, fence, heads):
    at = f"{x.log}: checkpoint-{n}"
    claim(n <= len(x.recs), f"{at} covers more than the {len(x.recs)} lines")
    try:
        cp = F.parse_checkpoint(files["bin"])
    except F.Reject as e:
        raise Fail(f"{at}: {e}")
    claim(cp["last"] == n and cp["log_id"] == x.log and cp["recorder"].hex() == recorder and cp["session"].hex() == session
          and cp["head"] == x.recs[n - 1]["link"], f"{at} is not the one of record {n}: {cp}")
    verified(cp["recorder"], files["sig"], files["bin"], at)
    front = {}
    for rec in x.recs[:n]:
        front[rec["author"].hex()] = front.get(rec["author"].hex(), 0) + 1
    claim([list(p) for p in frontier(files["bin"], x.log)] == sorted([k, c] for k, c in front.items()), f"{at}: the frontier is not the count of records by author")
    claim(cp["rules_digest"].hex() == A["ops"]["digest"], f"{at}: rules {cp['rules_digest'].hex()}")
    known = [sorted(h.hex() for h in rec["receiver_heads"]) for rec in x.recs] + [sorted(h) for h in heads]
    claim([h.hex() for h in cp["gov_heads"]] in known, f"{at}: governance heads {cp['gov_heads']}")
    wrote = [k for k in x.keys(n) if k is not None]
    if wrote:  # the state after exactly n records: every key holds "x", as the node serves it
        export = jcs({k: "x" for k in wrote})
        payload = jcs({"content_length": len(export), "content_sha256": hashlib.sha256(export).hexdigest(), "format": "cea-crdt/detune-version",
                       "format_version": 1, "frontier": front, "governance_session": session, "model_id": x.log,
                       "rules_digest": A["ops"]["digest"], "selection": "whole-document"})
        claim(cp["version_digest"] == F.sha(b"cea-crdt/detune-version\n" + payload), f"{at}: its version is not the state after record {n}")
    if not fence:
        pins = {"checkpoint_digest": F.sha(files["bin"]), "recorder": bytes.fromhex(recorder), "log_id": x.log, "session": bytes.fromhex(session)}
        said = F.verify_through_step12(b"".join(x.raw[:n]), files["bin"], files["sig"], pins)
        claim(said == "causal-ok", f"{at}: note 28's steps 1 to 9 and 12 say {said}")


def frontier(data, log):
    r = F.Reader(data)
    r.take(len(F.CHECKPOINT_TAG) + 1 + 4 + len(log.encode()) + 32 + 8 + 32)
    return [(r.take(32).hex(), r.u64()) for _ in range(r.u32())]


# ---- The nodes

def ask_for(n, log, what):
    return n.get(path(log) + "/metrics").get(what)


def broken(n, log):
    return ask_for(n, log, "capture_invariant_broken")


def make(n):
    status, _, v = http(n.port, "POST", "/api/models", {"metamodel_id": A["ops"]["digest"]})
    claim(200 <= status < 300, f"{n.name} makes no model: {status} {v}")
    return v["model_id"]


def own_default(n):
    m = re.search(r"log id: (\S+)", n.log.read_text(errors="replace"))
    if not m:
        raise SetUp(f"{n.name} names no default log")
    return m[1]


def heads(n):
    return sorted(n.get("/api/governance")["heads"])


def session(n):
    return n.get("/api/governance")["session"]


def term(n):
    """SIGTERM; the exit code."""
    os.kill(n.pid(), signal.SIGTERM)
    try:
        return n.child.wait(timeout=FOR_AN_END)
    except subprocess.TimeoutExpired:
        raise Fail(f"{n.name} runs on {FOR_AN_END} s after SIGTERM")


def ended(n):
    code = term(n)
    claim(code == 0, f"{n.name} ends with {code} on SIGTERM, not 0: {n.tail()[-500:]}")


def env_of(r, w, hist=None, **more):
    out = {**r.env, **({"MOIRAI_GOV_SEED": w} if r.mode == "signed" else {}), **more}
    if hist is not None:
        out[HISTORY] = str(hist)
    return out


def no_start(n, words):
    try:
        code = n.child.wait(timeout=FOR_A_START)
    except subprocess.TimeoutExpired:
        n.stop()
        raise Fail(f"{n.name}: the node started")
    said = n.log.read_text(errors="replace")
    claim(code > 0 and all(w in said for w in words) and "panicked" not in said, f"{n.name}: exit {code}, {words} wanted: {said[-500:]}")


def again(r, w, hist, directory, words=("MOIRAI_DATA_DIR", "restart"), k=0):
    """The next start of w. It is refused (restart is another item), after the export was completed."""
    no_start(Node(f"{w}-again{k}", r.ids[w], directory, interval="100", port=r.ports[w], env=env_of(r, w, hist)), words)


def alone(interval="100", env=None, small=None):
    """A signed node c, its history, and a model of its own."""
    r = Rig("signed", "c")
    hist = small or data("history")
    with set_up():
        c = r.start("c", "", data("data-c"), interval, env={HISTORY: str(hist), **(env or {})})
        log = make(c)
    return r, c, hist, log


def written(n, hist, log, why):
    """Waits until everything n saved in log is in its export; that export."""
    until(lambda: (hist / log / "records.jsonl").is_file() or None, f"{why}: no records.jsonl of {log} in {hist}")
    return until(lambda: whole(n, hist, log), f"{why}: the saved operations are not all in the export")


def whole(n, hist, log):
    """The export if it has every row; else None. The queue is asked first: what it held is then a row that is read."""
    if n.store()["queued"]:
        return None
    x = Export(hist, log, n.data)
    return x if not x.torn and len(x.recs) == len(x.rows) else None


def covered(n, hist, log, why):
    """Waits until a checkpoint covers everything n saved in log; that export."""
    written(n, hist, log, why)

    def ok():
        x = whole(n, hist, log)
        return x if x and x.last() == len(x.rows) else None
    return until(ok, f"{why}: no checkpoint covers the last record")


def strip(what):
    return lambda d, kind, v: d == "a2b" and kind == what and v.pop("signature", None) is not None


def relink(n, other):
    link(n, "pause", other)
    time.sleep(0.5)
    link(n, "resume", other)


def behind_proxies(directory, hist):
    """a, the founder, and c, linked; b reaches both through proxies that can take signatures off. All are signed."""
    r = Rig("signed")
    with set_up():
        a = r.start("a", "", data("data-a"), env={HISTORY: str(data("hist-a")), **NO_LOG})
        c = r.start("c", "a")
        folder = data("proxies")
        for w in "ac":
            (folder / w).mkdir(parents=True)
        pa, pc = (Proxy(int(r.ports[w]), folder / w) for w in "ac")
        peers = f"{r.ids['a']}:127.0.0.1:{pa.listen},{r.ids['c']}:127.0.0.1:{pc.listen}"
        b = r.start("b", "", directory, env={HISTORY: str(hist), **NO_LOG, "PEERS": peers})
        until(lambda: sum(p["status"] == "Connected" for p in b.get("/api/peers")["peers"]) >= 2 or None, "b does not connect")
        log = make(b)
        for n in (a, c):
            status, _, v = http(n.port, "POST", "/api/models", {"metamodel_id": A["ops"]["digest"], "model_id": log})
            if not 200 <= status < 300:
                raise SetUp(f"{n.name} does not join: {status} {v}")
        for n, k in ((c, "c1"), (a, "a1")):
            until(lambda: rig["write_once"](n, k, log) or None, f"{n.name} writes nothing in the model")
            until(lambda: k in keys(b, log) or None, f"b never took {k}")
    return r, a, b, c, pa, pc, log


def admission(n, log):
    return n.get("/api/governance")["admission"][log]


# ---- The checks

def run():
    hist = data("hist-b")
    r, a, b, c, pa, pc, log = behind_proxies(data("data-b"), hist)
    try:
        with set_up():
            for n in (a, b):
                n.open()
                edit(n, f"{n.name}-default", own_default(n))
            pc.rule = strip("cut")
            edit(c, "c2", log)
            until(lambda: admission(b, log)["refused"] >= 1 or None, "b refuses no unsigned copy")
            pc.rule = None
            relink(b, c)
            until(lambda: "c2" in keys(b, log) or None, "b never took the signed c2")
            h0 = heads(b)
            pa.rule = pc.rule = strip("g")
            e = json.loads(subprocess.run([str(A["bootstrap"]), "--mode", "signed", "--label", "st28", "--founder", "e"], capture_output=True, text=True).stdout)["founder"]
            status, _, v = http(a.port, "POST", "/api/governance/admit", {"principal": e, "role": "member"})
            claim(status == 200 and v.get("success"), f"a admits no one: {status} {v}")
            until(lambda: heads(c) == heads(a) or None, "c never took the admission")
            claim(heads(b) == h0 != heads(a), "b took the unsigned admission")
            for k, n in enumerate((a, c), 1):
                edit(n, ("a2", "c3")[k - 1], log)
                until(lambda: admission(b, log)["held"] == k or None, f"b does not hold {n.name}'s operation")
            edit(b, "b1", log)
            pa.rule = pc.rule = None
            relink(b, a)
            relink(b, c)
            until(lambda: {"a2", "c3"} <= set(keys(b, log)) or None, "b never released what it held")
            h1 = heads(b)
            edit(b, "b2", log)
        x = covered(b, hist, log, "in 10 s")
        claim(broken(b, log) is False, f"b's metrics of its model have capture_invariant_broken {broken(b, log)}")
        for n, other in ((a, log), (c, log), (c, LOG_ID)):
            claim(broken(n, other) is None, f"{n.name} did not make {other}, and its metrics have capture_invariant_broken")
        start, was = time.monotonic(), x.last()
        edit(b, "b3", log)
        until(lambda: Export(hist, log).last() > was or None, "no checkpoint after one more edit")
        took = time.monotonic() - start
        claim(8 <= took <= 14, f"one edit was covered after {took:.1f} s, not 10")
        many = [f"many{k:02}" for k in range(70)]
        batch(b, many, log)
        start = time.monotonic()
        until(lambda: Export(hist, log).last() >= was + 1 + 64 or None, "no checkpoint after 64 records")
        claim(time.monotonic() - start <= 6, "no checkpoint soon after 64 records")
        edit(b, "b4", log)
        c_state = b.get(path(log) + "/capture")["version_digest"]
        want = b.get(path(log) + "/version")
        sess = session(b)
        claim(len(x.recs) and Export(hist, log).last() < sum(want.values()), "SIGTERM would have nothing left to cover")
        ended(b)
    finally:
        pa.close()
        pc.close()
    me = r.ids["b"]
    x = judge(hist, log, me, sess, b.data, whole=True)
    total = len(x.recs)
    claim(x.last() == total == sum(want.values()), f"{total} records, checkpoints {x.pairs()}, b had delivered {want}")
    claim(F.parse_checkpoint(x.numbers[total]["bin"])["version_digest"].hex() == c_state, "the last checkpoint's version is not the one that was captured")
    claim(sorted(map(list, frontier(x.numbers[total]["bin"], log))) == sorted(map(list, want.items())), "the last frontier is not the one that was served")
    got = [k for k in x.keys() if k is not None]
    claim(sorted(got[4:6]) == ["a2", "c3"], f"released after {got[:4]}: {got[4:6]}")
    claim(got[:4] + got[6:] == ["c1", "a1", "c2", "b1", "b2", "b3"] + many + ["b4"], f"the order is {got[:9]} ... {got[-2:]}")
    at = {k: [h.hex() for h in rec["receiver_heads"]] for k, rec in zip(x.keys(), x.recs)}
    claim(all(at[k] == h0 for k in got[:4]) and all(at[k] == h1 for k in got[4:]), "the receiver's heads do not change where the admission came")
    ended(a)
    for n, root, logs in ((b, hist, [own_default(b), log]), (a, data("hist-a"), [own_default(a)])):
        claim(sorted(p.name for p in root.iterdir()) == sorted(logs), f"{n.name} wrote the history of {sorted(p.name for p in root.iterdir())}, it made {logs}")
        y = judge(root, own_default(n), r.ids[n.name], sess, n.data, whole=True, heads=(h0, h1))
        claim(y.last() == 2 and y.keys() == [None, f"{n.name}-default"], f"{n.name}'s default log: {y.keys()}, checkpoints {y.pairs()}")


def survived():
    hist = data("hist-b")
    r, a, b, c, pa, pc, log = behind_proxies(data("data-b"), hist)
    try:
        with set_up():
            pa.rule = pc.rule = strip("cut")
            edit(c, "c2", log)
            until(lambda: "c2" in keys(a, log) or None, "a never took c2")
            edit(a, "a2", log)
            status, _, v = http(a.port, "POST", "/api/governance/revoke", {"principal": r.ids["c"]})
            claim(status == 200 and v.get("success"), f"a revokes no one: {status} {v}")
            until(lambda: heads(b) == heads(a) or None, "b never took the revocation")
            pa.rule = None
            relink(b, a)
            until(lambda: {"c2", "a2"} <= set(keys(b, log)) or None, "b never took c2 and a2")
            settled_or_saved(b)
            claim([row[3] for row in rows(b.data, log)].count(1) == 1, "no row survived a fence")
        sess = session(b)
        written(b, hist, log, "after the fence was lifted")
        ended(b)
    finally:
        pa.close()
        pc.close()
    x = judge(hist, log, r.ids["b"], sess, b.data, whole=True, fence=True)
    claim([k for k, rec in zip(x.keys(), x.recs) if rec["admission"] == "fence-admit"] == ["c2"], "not exactly c2 is fence-admit")


def held():
    r, c, hist, log = alone()
    x = covered(c, hist, log, "before")
    lock = hold(c.data)
    late = [f"late{k}" for k in range(80)]
    batch(c, late, log)
    for k in range(5):
        edit(c, f"one{k}", log)
    time.sleep(3)
    y = Export(hist, log, c.data)
    claim(len(y.rows) == len(x.rows), "set-up: the writer is not held")
    claim(len(y.recs) == len(x.recs) and not y.torn, f"{len(y.recs) - len(x.recs)} lines have no row")
    claim(y.names == x.names, f"a checkpoint covers records that are not written: {sorted(set(y.names) - set(x.names))}")
    release(lock)
    y = written(c, hist, log, "let go")
    claim(len(y.recs) == len(x.recs) + 85, f"{len(y.recs)} lines")
    until(lambda: Export(hist, log).last() >= len(x.recs) + 64 or None, "let go: no checkpoint")
    sess = session(c)
    lock = hold(c.data)
    batch(c, [f"lost{k}" for k in range(80)], log)
    time.sleep(2)
    c.stop()
    release(lock)
    z = judge(hist, log, r.ids["c"], sess, c.data, whole=True)
    claim(len(z.recs) == len(y.recs), f"killed before the commit: {len(z.recs)} lines, {len(y.recs)} were saved")


def kill():
    rng, home, most = random.Random(17), A["check"], 0
    for i in range(6):
        A["check"] = f"{home}/random{i}"
        r, c, hist, log = alone("20")
        sess, done, n = session(c), threading.Event(), [0]

        def edits():
            try:
                while not done.is_set():
                    status, _, v = http(c.port, "POST", path(log) + "/ops", {"ops": [op(f"k{n[0]}-{j}") for j in range(70)]})
                    n[0] += status == 200
            except (OSError, hc.HTTPException, ValueError):
                pass  # it was killed
        t = threading.Thread(target=edits)
        t.start()
        time.sleep(1.5 + 1.5 * rng.random())
        os.kill(c.pid(), 9)
        done.set()
        t.join()
        c.stop()
        x = judge(hist, log, r.ids["c"], sess, c.data, half=True)
        with set_up():
            claim(n[0] >= 2, f"random kill {i}: {n[0]} batches")
        most = max(most, len(x.recs))
        records = hist / log / "records.jsonl"
        if i == 5:  # a kill can tear the last line, and lose some
            claim(x.recs, "killed at random: no line")
            records.write_bytes(b"".join(x.raw[:-1]) + x.raw[-1][:20])
        again(r, "c", hist, c.data)
        y = judge(hist, log, r.ids["c"], sess, c.data, whole=True)
        claim(y.pairs()[: len(x.pairs())] == x.pairs() or i == 5, "the next start took a checkpoint away")
    claim(most > 70, f"six kills: at most {most} lines")
    records.write_bytes(records.read_bytes().replace(b'"index":2,', b'"index":3,', 1))
    was = listing(hist)
    again(r, "c", hist, c.data, (HISTORY, log, "line 2"), 1)
    claim(listing(hist) == was, "a line that is not its row's: the next start changed the history")
    A["check"] = home


def strace(n, *args):
    child = subprocess.Popen(["strace", "-f", "-p", str(n.pid()), *args], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for line in child.stdout:
        if "attached" in line:
            return child
        if "rror" in line or "ermitted" in line:
            break
    raise SetUp(f"strace does not attach: {line}")


OPENS = "openat,open,creat,rename,renameat,renameat2,link,linkat"


def pair_kill():
    r, c, hist, log = alone()
    sess = session(c)
    x = covered(c, hist, log, "before")
    n = len(x.recs) + 1
    tracer = strace(c, "-P", str(hist / log / f"checkpoint-{n}.sig"), "-e", f"trace={OPENS}", "-e", f"inject={OPENS}:signal=SIGKILL")
    edit(c, "late", log)
    try:
        c.child.wait(timeout=20)
    except subprocess.TimeoutExpired:
        raise Fail(f"20 s after one edit no checkpoint-{n}.sig was made")
    finally:
        tracer.terminate()
        tracer.wait()
    y = judge(hist, log, r.ids["c"], sess, c.data, half=True, whole=True)
    claim(set(y.numbers.get(n, {})) == {"bin"}, f"killed before checkpoint-{n}.sig: {y.names}")
    claim(y.pairs() == x.pairs(), f"the pairs before are {y.pairs()}, they were {x.pairs()}")
    again(r, "c", hist, c.data)
    z = judge(hist, log, r.ids["c"], sess, c.data, whole=True)
    claim(z.last() == n and z.numbers[n]["bin"] == y.numbers[n]["bin"], f"the next start did not sign checkpoint-{n}: {z.names}")


def loop():
    r, c, hist, log = alone()
    written(c, hist, log, "before")
    out = data("trace")
    tracer = strace(c, "-y", "-o", str(out), "-e", "trace=%file,write,pwrite64,writev,fsync,fdatasync,ftruncate,read,pread64,getdents64")
    try:
        other = make(c)
        edit(c, "one", log)
        batch(c, [f"many{k}" for k in range(80)], log)
        until(lambda: Export(hist, log).last() > 64 or None, "no checkpoint after 64 records")
        written(c, hist, other, "another model")
    finally:
        tracer.terminate()
        tracer.wait()
    touch = [x for x in out.read_text(errors="replace").splitlines() if str(hist) in x]
    claim(touch, "nothing wrote the history")
    mine = [x for x in touch if x.split()[0] == str(c.pid())]
    claim(not mine, f"the event loop's thread touches the history directory: {mine[:3]}")


def fill(directory):
    with open(directory / "filler", "wb", buffering=0) as f:
        try:
            while True:
                f.write(b"x" * 4096)
        except OSError:
            pass


def says_broken(n, log, cause):
    until(lambda: broken(n, log) or None, f"the export of {log} stopped, and capture_invariant_broken does not say it")
    got = ask_for(n, log, "capture_invariant_cause")
    claim(isinstance(got, str) and cause in got, f"capture_invariant_cause is {got}, not {cause}")
    health = n.get("/api/health").get("capture_invariant_broken")
    claim(isinstance(health, dict) and health.get(log) == got, f"the health answer has {health}")
    lines = until(lambda: [x for x in n.log.read_text(errors="replace").splitlines() if "capture_invariant_broken" in x and log in x] or None,
                  f"no log line says that the export of {log} stopped")
    claim(len(lines) == 1 and cause in lines[0], f"{len(lines)} log lines with capture_invariant_broken: {lines[:2]}")


def full():
    small = A["small"]
    for p in small.iterdir():
        shutil.rmtree(p) if p.is_dir() else p.unlink()
    hist = small / "history"
    r = Rig("signed")
    a, b, c = r.trio(env={HISTORY: str(hist)})
    log = r.second()
    want = [f"{w}-second" for w in "abc"]
    written(c, hist, log, "before")
    claim(broken(c, log) is False and "capture_invariant_broken" not in c.get("/api/health"), f"before: {broken(c, log)}, {c.get('/api/health')}")
    fill(small)
    for k in range(20):
        edit(c, f"c{k}", log)
    batch(c, [f"many{k}" for k in range(70)], log)
    edit(a, "a-more", log)
    want += [f"c{k}" for k in range(20)] + [f"many{k}" for k in range(70)] + ["a-more"]
    says_broken(c, log, "No space left")
    r.agree(log, want, "while the history directory is full")
    settled_or_saved(c)
    claim("error" not in c.store(), f"while the history directory is full: {c.store()}")
    (small / "filler").unlink()
    at = [(name, mode, body) for name, mode, body in listing(hist)]
    for k in range(70):
        edit(c, f"later{k}", log)
    want += [f"later{k}" for k in range(70)]
    other = make(c)
    edit(c, "other", other)
    written(c, hist, other, "another model, once there is room")
    time.sleep(12)
    claim([x for x in listing(hist) if x[0].startswith(log)] == [x for x in at if x[0].startswith(log)], "the export of a log that is broken went on")
    claim(broken(c, log) is True and broken(c, other) is False, f"once there is room: {broken(c, log)}, {broken(c, other)}")
    r.agree(log, want, "at the end")
    sess = session(c)
    ended(c)
    x = judge(hist, log, r.ids["c"], sess, c.data)
    claim(len(x.recs) < len(x.rows) == len(want) + 1, f"{len(x.recs)} lines, {len(x.rows)} rows, {len(want)} edits")
    y = judge(hist, other, r.ids["c"], sess, c.data, whole=True)
    claim(y.last() == len(y.recs) == 2, f"the other model: {y.names}")
    again(r, "c", hist, c.data)
    z = judge(hist, log, r.ids["c"], sess, c.data, whole=True)
    claim(z.pairs() == x.pairs(), f"the next start made a checkpoint: {z.pairs()}")


def readonly():
    r, c, hist, log = alone()
    covered(c, hist, log, "before")
    (hist / log).chmod(0o500)
    try:
        names = [f"many{k}" for k in range(70)]
        batch(c, names, log)
        says_broken(c, log, "Permission denied")
        edit(c, "more", log)
        hist.chmod(0o500)
        other = make(c)
        edit(c, "other", other)
        says_broken(c, other, "Permission denied")
        settled_or_saved(c)
        claim("error" not in c.store() and c.store()["unsent"] == 0, f"while the history directory is read-only: {c.store()}")
    finally:
        hist.chmod(0o700)
        (hist / log).chmod(0o700)
    sess = session(c)
    ended(c)
    judge(hist, log, r.ids["c"], sess, c.data)
    claim([row[1] for row in rows(c.data, other)] == [1, 2], "the other model's edits are not saved")


def term_(mode):
    r = Rig(mode)
    hist = data("history") if mode == "signed" else None
    with set_up():
        a, b = r.start("a", "bc"), r.start("b", "ac")
        c = r.start("c", "ab", data("data-c"), HOUR, env={HISTORY: str(hist)} if hist else None)
        r.mesh()
        a.open()
        for n in (b, c):
            until(lambda: count(n, a) == 1 or None, f"{n.name} never took the opening op")
    log = make(c)
    mine = [f"c{k}" for k in range(5)]
    for k in mine:
        edit(c, k)
        edit(c, k, log)
    if hist:
        sess, version = session(c), c.get(path(log) + "/version")
    time.sleep(1)
    with set_up():
        claim(c.store()["saved"] == 0 and not any(count(n, c) for n in (a, b)), f"something is saved or sent before SIGTERM: {c.store()}")
    ended(c)
    r.agree(LOG_ID, mine, "after c's SIGTERM", (a, b))
    own = [row[1] for row in rows(c.data, LOG_ID) if row[2]]
    claim(own == [1, 2, 3, 4, 5] and len(rows(c.data, log)) == 6, f"c's file holds {own} and {len(rows(c.data, log))} rows")
    if hist:
        x = judge(hist, log, r.ids["c"], sess, c.data, whole=True)
        claim(x.last() == len(x.recs) == 6 == sum(version.values()), f"{len(x.recs)} records, checkpoints {x.pairs()}")


def term_busy():
    r, c, hist, log = alone("300")
    sess, good, done = session(c), [], threading.Event()

    def edits(t):
        k = 0
        try:
            while not done.is_set():
                status, _, v = http(c.port, "POST", path(log) + "/op", op(f"k{t}-{k}"))
                if status == 200 and v.get("success"):
                    good.append(f"k{t}-{k}")
                k += 1
        except (OSError, hc.HTTPException, ValueError, AttributeError):
            pass  # it ended
    ts = [threading.Thread(target=edits, args=(t,)) for t in range(4)]
    for t in ts:
        t.start()
    time.sleep(3)
    try:
        ended(c)
    finally:
        done.set()
        for t in ts:
            t.join()
    x = judge(hist, log, r.ids["c"], sess, c.data, whole=True)
    with set_up():
        claim(len(good) >= 50, f"{len(good)} edits were answered")
    claim(set(good) <= set(x.keys()), f"{len(set(good) - set(x.keys()))} edits were answered and are not saved")
    claim(x.last() == len(x.recs), f"{len(x.recs)} records, checkpoints {x.pairs()}")


def term_full(mode):
    r = Rig(mode)
    a, b, c = r.trio(env={HISTORY: str(data("history"))} if mode == "signed" else None)
    with set_up():
        settled_or_saved(c)
    no_room(c)
    mine = [f"c{k}" for k in range(7)]
    for k in mine:
        edit(c, k)
    for k in range(2):
        edit(a, f"a{k}")
    until(lambda: {"a0", "a1"} <= set(keys(c)) or None, "c does not take a's edits")
    until(lambda: c.store().get("error"), "a commit fails and the metrics do not say it")
    code = term(c)
    said = c.log.read_text(errors="replace")
    claim(code > 0, f"the disk is full and c ends with {code}: {said[-300:]}")
    claim(re.search(r"\b7 edits not saved", said) and "panicked" not in said, f"c does not say \"7 edits not saved\": {said[-500:]}")
    time.sleep(1)
    claim(not any(set(mine) & set(keys(n)) for n in (a, b)), "an edit that is not saved was sent")


def outage(batches):
    """c queues that many batches of 100 edits while its disk is full, then there is room: every new edit answers in
    time and the queue is sent. Answers a, c, the number of new edits and the moment there was room."""
    r = Rig("off", "ac")
    with set_up():
        a, c = r.start("a", "c"), r.start("c", "a", data("data-c"))
        r.mesh()
        a.open()
        until(lambda: count(c, a) == 1 or None, "c never took the opening op")
        edit(c, "c-first")
        until(lambda: "c-first" in keys(a) or None, "c's first edit never reached a")
        settled_or_saved(c)
    hard, todo, lock, wrong = no_room(c), iter(range(batches)), threading.Lock(), []

    def work():
        while not wrong:
            with lock:
                k = next(todo, None)
            if k is None:
                return
            try:
                status, _, v = http(c.port, "POST", path(LOG_ID) + "/ops", {"ops": [op(f"q{k}-{j}") for j in range(100)]})
                if status != 200 or v.get("outcome") != "applied":
                    wrong.append(str(v)[:200])
            except (OSError, hc.HTTPException, ValueError) as e:
                wrong.append(repr(e))
    ts = [threading.Thread(target=work) for _ in range(4)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    claim(not wrong, f"while the disk is full: {wrong[:2]}")
    with set_up():
        until(lambda: c.store().get("error"), "no commit fails")
        claim(c.store()["unsent"] >= 100 * batches, f"{c.store()}")
    room(c, hard)
    since = time.monotonic()
    n, worst, end = 0, 0.0, since + 180
    while time.monotonic() < end:
        start = time.monotonic()
        c.write(f"new{n}")
        worst, n = max(worst, time.monotonic() - start), n + 1
        s = c.store()
        if s["unsent"] < 50 and s["queued"] < 50:
            break
        time.sleep(0.02)
    claim(worst <= EDIT, f"the disk has room again, and an edit waits {worst:.1f} s while the queue is sent")
    claim(s["unsent"] < 50, f"the queue is not sent in 180 s: {s}")
    return a, c, n, since


def drain():
    a, c, n, _ = outage(400)
    claim(count(c, c) == 40001 + n, f"c made {40001 + n} operations and counts {count(c, c)}")
    for node in (a, c):  # what a holds of 40,000 is not asked: see the spec
        node.stop()
    A["check"] += "2"
    a, c, n, since = outage(30)
    want = sorted(["c-first"] + [f"q{k}-{j}" for k in range(30) for j in range(100)] + [f"new{k}" for k in range(n)])
    got, took = 0, 0.0
    while got != len(want) and took <= ALL_THERE:
        time.sleep(0.5)
        status, _, v = http(a.port, "GET", path(LOG_ID) + "/version")  # a may be too busy to answer
        got, took = v.get(c.nid, 0) if status == 200 else got, time.monotonic() - since
    print(f"GV17 nodes drain: a counts {got} of {len(want)} operations of c {took:.1f} s after there was room", flush=True)
    claim(got == len(want) == count(c, c) and took <= ALL_THERE, f"after {took:.1f} s a counts {got} operations of c, c made {len(want)} and counts {count(c, c)}")
    claim(keys(a) == keys(c) == want, "a and c do not hold exactly the edits that were made")
    times = collections.Counter(re.findall('"([^"]*)"', json.dumps(a.get("/api/operations"))))
    claim(all(times[k] == 1 for k in want), f"a lists an edit other than once: {[(k, times[k]) for k in want if times[k] != 1][:5]}")
    m = a.get("/api/metrics")
    claim(m["pending_ops"] == 0 and "lost_ops" not in m, f"a waits for {m['pending_ops']} operations, dropped {m.get('lost_ops')}")


def audit_only():
    r = Rig("signed", "ab")
    hist = data("history")
    with set_up():
        a = r.start("a", "b")
        b = r.start("b", "a", env={HISTORY: str(hist), "MOIRAI_SAVE_INTERVAL_MS": HOUR})
        r.mesh()
        log = make(b)
    status, _, v = http(a.port, "POST", "/api/models", {"metamodel_id": A["ops"]["digest"], "model_id": log})
    with set_up():
        claim(200 <= status < 300, f"a does not join: {status} {v}")
    until(lambda: rig["write_once"](a, "a-first", log) or None, "a does not get the model at once")
    until(lambda: "a-first" in keys(b, log) or None, "b never took a's edit")
    for k in range(3):
        edit(b, f"b{k}", log)
    start = time.monotonic()
    until(lambda: "b2" in keys(a, log) or None, "b holds its edits back")
    claim(time.monotonic() - start <= 3, "b holds its edits back")
    sess, version = session(b), b.get(path(log) + "/version")
    ended(b)
    x = judge(hist, log, r.ids["b"], sess, whole=True)
    claim(x.keys()[-4:] == ["a-first", "b0", "b1", "b2"] and x.last() == len(x.recs) == sum(version.values()), f"{x.keys()}, checkpoints {x.pairs()}")
    left = [str(p) for n in (b.cwd, b.tmp) for p in n.rglob("*")] + [str(p) for p in (A["out"] / A["check"]).rglob("store.sqlite*")]
    claim(not left and sorted(p.name for p in hist.iterdir()) == [log], f"other files: {left}, {sorted(p.name for p in hist.iterdir())}")
    was = listing(hist)
    no_start(Node("b-again", r.ids["b"], port=r.ports["b"], env=env_of(r, "b", hist)), (HISTORY, str(hist), "holds records"))
    claim(listing(hist) == was, "a refused start changed the history")


def refused():
    def start(name, r, w, hist, words, directory=None):
        was = listing(hist) if hist.is_dir() and os.access(hist, os.R_OK | os.X_OK) else None
        no_start(Node(name, r.ids[w] if r else "a", directory, port="0", env=env_of(r, w, hist) if r else {HISTORY: str(hist), "MOIRAI_GOVERNANCE": w}), words)
        claim(was is None or listing(hist) == was, f"{name}: the directory changed")

    lite = Rig("lite", "a")
    for k, mode in enumerate(("", "off")):
        start(f"off{k}", None, mode, data(f"off{k}"), (HISTORY, "signed"))
    start("lite", lite, "a", data("lite"), (HISTORY, "signed", "lite"))
    start("lite-with-data", lite, "a", data("lite-data"), (HISTORY, "signed", "lite"), data("data-lite"))
    signed = Rig("signed", "a")
    for mode in (0o755, 0o750, 0o701, 0o704, 0o720):
        d = data(f"open{mode:o}")
        d.mkdir()
        d.chmod(mode)
        start(f"open{mode:o}", signed, "a", d, (HISTORY, str(d), f"{mode:04o}"))
    d = data("file")
    d.write_text("x")
    start("file", signed, "a", d, (HISTORY, str(d)))
    start("no-parent", signed, "a", data("none") / "history", (HISTORY, str(data("none"))))
    # A history with records, and a new store that has no row of them.
    r = Rig("signed", "c")
    hist = data("history")
    with set_up():
        c = r.start("c", "", data("data-c"), env={HISTORY: str(hist)})
    log = make(c)
    written(c, hist, log, "before")
    ended(c)
    start("other-store", r, "c", hist, (HISTORY, str(hist), "holds records"), data("data-new"))
    # Neither is refused: an empty variable, and an empty directory.
    n = Node("empty", "a", env={HISTORY: ""})
    with set_up():
        n.up()
    d = data("empty")
    d.mkdir(mode=0o700)
    n = Node("fresh", signed.ids["a"], env=env_of(signed, "a", d))
    n.up()


def modes():
    r = Rig("signed", "c")
    hist = data("history")
    c = Node("c", r.ids["c"], data("data-c"), interval="50", port=r.ports["c"], env=env_of(r, "c", hist), umask=0)
    with set_up():
        c.up()
    log = make(c)
    covered(c, hist, log, "before")
    ended(c)
    got = {name: oct(mode) for name, mode, _ in listing(hist)}
    want = {log: "0o700", f"{log}/records.jsonl": "0o600"}
    claim(hist.stat().st_mode & 0o777 == 0o700 and want.items() <= got.items() and set(got.values()) == {"0o700", "0o600"}
          and sum(m == "0o700" for m in got.values()) == 1, f"the directory is {oct(hist.stat().st_mode & 0o777)}, in it {got}")


def nothing():
    for mode in ("off", "signed"):
        r = Rig(mode, "abc")
        with set_up():
            a, b = r.start("a", "b"), r.start("b", "a")
            c = r.start("c", "", data(f"data-{mode}"))
            until(lambda: any(p["status"] == "Connected" for p in a.get("/api/peers")["peers"]) or None, "a and b do not connect")
            a.open()
            c.open()
            until(lambda: count(b, a) == 1 or None, "b never took the opening op")
            edit(a, "one")
            until(lambda: "one" in keys(b) or None, "b never took a's edit")
        for n in (a, b, c):
            found = [str(p) for d in (n.cwd, n.tmp) for p in d.rglob("*")]
            claim(not found, f"{mode}: {n.name} made {found[:5]}")
            for where in ("/api/metrics", "/api/health"):
                extra = [k for k in n.get(where) if re.search("capture|history" + ("" if n is c else "|store"), k)]
                claim(not extra, f"{mode}: {n.name}'s {where} has {extra}")
        for n in (a, b):
            code = term(n)
            claim(code == -signal.SIGTERM, f"{mode}: with neither variable set {n.name} ends with {code} on SIGTERM")
        for n in (a, b, c):
            n.stop()
        A["check"] += "2"


CHECKS = {"run": run, "survived": survived, "held": held, "kill": kill, "pair_kill": pair_kill, "loop": loop, "full": full, "readonly": readonly,
          "term_off": lambda: term_("off"), "term_signed": lambda: term_("signed"), "term_busy": term_busy,
          "term_full_off": lambda: term_full("off"), "term_full_signed": lambda: term_full("signed"), "drain": drain,
          "audit_only": audit_only, "refused": refused, "modes": modes, "nothing": nothing}


def main():
    p = argparse.ArgumentParser()
    for name in ("--node", "--out", "--ops", "--descriptor", "--bootstrap"):
        p.add_argument(name, required=True, type=Path)
    p.add_argument("--small", type=Path)
    p.add_argument("--only", default=",".join(CHECKS))
    args = p.parse_args()
    only = args.only.split(",")
    traced = {"loop", "pair_kill"}
    if (os.geteuid() == 0 and set(only) - traced) or (os.geteuid() != 0 and set(only) & traced):
        print("GV17 NODES SETUP: loop and pair_kill run as root of the namespace, the others as another user")
        return 2
    shutil.rmtree(args.out, ignore_errors=True)
    args.out.mkdir(parents=True)
    ops = json.loads(args.ops.read_text())
    wrapper = args.out / "model_node"
    wrapper.write_text(f'#!/bin/sh\n[ "$LOG_ID" = none ] && unset LOG_ID\nexec "{args.node}"\n')
    wrapper.chmod(0o755)
    A.update(out=args.out, node=wrapper, bootstrap=args.bootstrap, reader="", ops=ops, mm=args.out / "metamodels", procs=[], small=args.small)
    A["mm"].mkdir()
    shutil.copy(args.descriptor, A["mm"] / "json.json")
    A["opening"] = {"Install": {"model_id": "gv17", "metamodel_id": ops["digest"], "descriptor": args.descriptor.read_text()}}
    failed = False
    for name in only:
        A["check"] = name
        try:
            CHECKS[name]()
            print(f"GV17 nodes {name} PASS", flush=True)
        except SetUp as e:
            print(f"GV17 nodes {name} SETUP: {str(e)[:900]}", flush=True)
            return 2
        except (Fail, F.Reject, OSError, hc.HTTPException, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error, subprocess.SubprocessError) as e:
            failed = True
            where = "" if isinstance(e, Fail) else f" at line {traceback.extract_tb(e.__traceback__)[-1].lineno}"
            print(f"GV17 nodes {name} FAIL: {type(e).__name__}{where}: {str(e)[:700]}", flush=True)
        finally:
            for proc in A["procs"]:
                proc.stop()
            A["procs"].clear()
    print("GV17 NODES " + ("FAIL" if failed else "PASS"))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
