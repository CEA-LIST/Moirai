#!/usr/bin/env python3
"""DT.164a7 (spec: cea-cdrt-knowledge/spec/items/DT.164a7.md): the normalized observables of
one node_diff.sh run of one scenario.

  observe.py tokens <run>              print the run's value tokens, one per line
  observe.py lines <run> <fixed>       print the run's normalized lines, sorted

<run> is one side's folder for one scenario: obs/nodes/<REPLICA_ID>.<k>/ (node_wrap.sh),
obs/http.log (dt14_common's tap: every answer the test's HTTP client got) and the history
folders the nodes were started with. One line per observable, prefixed by the node:
  (1) "hist": each operation of each history records.jsonl, as origin, seq, op digest,
      author, signature, issue and admission, sorted per origin by seq (cross-origin order
      is timing);
  (2) "exit": the code the node passed to exit() ("none": signal or return from main);
      "post": every answer a POST got (status and body); "get <route>": the last answer
      the test got on each route but NOT_READ, or, in a scenario whose test reads no node through
      dt14_common, the last 200 answer node_wrap.sh read on /api/metrics, /api/governance,
      /api/state, /api/models and each model's version, metrics and state;
  (3) "err"/"out": the set of the node's stderr and stdout lines that are refusal or
      governance lines (AUDIT, less NOT_AUDIT); "ckpt": the name and sha256 of each history file other
      than records.jsonl, of the checkpoints the last one only (they also fall due on a
      timer);
  (4) the digests and reads are the "get" lines of (2): version, governance, state.
Normalization, the same on every side: paths, ports, pids, timestamps and durations are
replaced (STRIP); every value token (hex of 8 or more, base64 of 40 or more with a capital,
uuid) that is
not in <fixed> (the tokens both 388715b runs produced) becomes <v>, so a value drawn at
random is not compared and one computed the same way twice is compared byte for byte; then
JSON answers are re-encoded with sorted keys and sorted arrays (an order of random ids is
not an observable; masked keys that repeat are kept as a sorted list of pairs), volatile
keys blanked (VOLATILE_KEY), DROP_KEYS dropped, and in POST answers the door's
"receipt" and "also_placed" (whether gossip brought the operation first) dropped and the
numbers in "message" texts replaced.
"""
import base64
import hashlib
import json
import os
import re
import struct
import sys

TOKEN = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
                   r"|(?<![0-9A-Za-z+/])(?=[A-Za-z0-9+/]*[A-Z])[A-Za-z0-9+/]{40,}={0,2}|(?<![0-9a-f])[0-9a-f]{8,}(?![0-9a-f])")
STRIP = [
    (re.compile(r"(/volatile|/tmp|/home)/[^\s\"',;)`]*"), "<path>"),
    (re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?"), "<ts>"),
    (re.compile(r"(127\.0\.0\.1|localhost|0\.0\.0\.0|\[::1?\]):\d+"), r"\1:<port>"),
    (re.compile(r"\b(pid|port|PID)( |=|: ?)\d+"), r"\1\2<n>"),
    (re.compile(r"\b\d+(\.\d+)?(ns|µs|us|ms|s)\b"), "<dur>"),
]
VOLATILE_KEY = re.compile(r"(^|_)(pid|port|ports|at|ms|time|timestamp|elapsed|uptime|since|ts|now)$")
AUDIT = re.compile(r"refus|reject|denied|revok|govern|principal|witness|foreign|not hosted|will not|"
                   r"cannot|invalid|error|fail|stale|seed|genesis|admin|held|drop", re.I)
# Whether a joiner gets a state transfer or falls back to a delta sync is timing on 388715b;
# the transfer refusals by cause are compared in the metrics (transfer_refused) instead.
# The answer side is the same timing: a donor whose requester closed the connection first
# prints "Failed to answer the state request" (generic.rs, the same line on 388715b and A).
# DT.166a: a sync request whose peer closed the connection first (generic.rs "Failed to request sync
# from"), seen in one of two 388715b runs of nw18_tcp_gov_l3; other IO errors stay compared.
NOT_AUDIT = re.compile(r"state transfer|state request"
                       r"|Failed to request sync from \S+: IO error: (Broken pipe|Connection reset by peer)")
# Keys 388715b does not reproduce between two runs: GET /api/models' "seen" (the unhosted
# logs whose frames happened to arrive).
DROP_KEYS = {"seen"}
# Routes whose answers are transport state, timing on 388715b (a paused link's buffered count).
NOT_READ = {"/api/peers"}
HOSTS = re.compile(r"it hosts ([^)]*)\)")


def strip(text):
    for pattern, repl in STRIP:
        text = pattern.sub(repl, text)
    return text


def read(path):
    with open(path, "rb") as f:
        return f.read().decode("utf-8", "replace")


def preimage_origin_seq(b64):
    """moirai/model/v2: tag, version byte, log (u32 len), origin (u32 len), seq (u64)."""
    raw = base64.b64decode(b64)
    at = len(b"moirai/model/v2\0") + 1
    (n,) = struct.unpack(">I", raw[at:at + 4]); at += 4 + n
    (n,) = struct.unpack(">I", raw[at:at + 4]); origin = raw[at + 4:at + 4 + n].decode(); at += 4 + n
    (seq,) = struct.unpack(">Q", raw[at:at + 8])
    return origin, seq


def raw_lines(run):
    out = []
    nodes = os.path.join(run, "obs", "nodes")
    port_of = {}
    tap = os.path.join(run, "obs", "http.log")
    taps = read(tap).splitlines() if os.path.exists(tap) else []
    for node in sorted(os.listdir(nodes)) if os.path.isdir(nodes) else []:
        d = os.path.join(nodes, node)
        if not os.path.isdir(d):
            continue
        p = os.path.join(d, "port")
        if os.path.exists(p):
            port_of[read(p).strip()] = node
        env = {}
        for line in read(os.path.join(d, "env")).splitlines():
            out.append((node, "env", line))
            k, _, v = line.partition("=")
            env[k] = v
        e = os.path.join(d, "exit")
        out.append((node, "exit", read(e).strip() if os.path.exists(e) else "none"))
        for stream, tag in (("stderr", "err"), ("stdout", "out")):
            f = os.path.join(d, stream)
            for line in set(read(f).splitlines()) if os.path.exists(f) else ():
                if AUDIT.search(line) and not NOT_AUDIT.search(line):
                    out.append((node, tag, line))
        http = os.path.join(d, "http")
        if not taps:
            for name in sorted(os.listdir(http)):
                if not name.startswith("."):
                    out.append((node, "get " + name, read(os.path.join(http, name))))
        hist = env.get("MOIRAI_HISTORY_DIR")
        if hist and os.path.isdir(hist):
            for log in sorted(os.listdir(hist)):
                ld = os.path.join(hist, log)
                if not os.path.isdir(ld):
                    continue
                rows = []
                names = os.listdir(ld)
                last = max((int(m.group(1)) for m in map(re.compile(r"checkpoint-(\d+)\.bin$").match, names) if m),
                           default=None)
                for name in sorted(names):
                    f = os.path.join(ld, name)
                    if name == "records.jsonl":
                        for line in read(f).splitlines():
                            r = json.loads(line)
                            origin, seq = preimage_origin_seq(r["preimage"])
                            rows.append((origin, seq, r["op_digest"], r["author"], r["signature"], r["issue"], r["admission"]))
                    elif name in (f"checkpoint-{last}.bin", f"checkpoint-{last}.sig") or not name.startswith("checkpoint-"):
                        with open(f, "rb") as fh:
                            out.append((node, "ckpt", f"{log} {name} {hashlib.sha256(fh.read()).hexdigest()}"))
                for row in sorted(rows):
                    out.append((node, "hist", log + " " + " ".join(map(str, row))))
    last_get = {}
    for line in taps:
        base, method, path, status, body = line.split(" ", 4)
        node = port_of.get(base.rsplit(":", 1)[-1].strip("/"), "unmapped")
        if path in NOT_READ:
            continue
        if method == "POST":
            out.append((node, "post", f"{path} {status} {json.loads(body)}"))
        else:
            last_get[(node, path)] = f"{status} {json.loads(body)}"
    out.extend((node, "get " + path, text) for (node, path), text in sorted(last_get.items()))
    return out


def canon(cls, text):
    """A JSON answer re-encoded: sorted keys, sorted arrays, volatile keys blanked."""
    head, _, body = text.partition(" ") if re.match(r"\d{3} |/", text) else ("", "", text)
    if cls == "post":
        path, _, body = body.partition(" ")
        head = f"{head} {path}"
    def pairs(items):  # masked keys can repeat: keep every pair, in a sorted list
        keys = [k for k, _ in items]
        return dict(items) if len(set(keys)) == len(keys) else {"<pairs>": sorted(map(list, items), key=json.dumps)}
    try:
        value = json.loads(body, object_pairs_hook=pairs)
    except ValueError:
        return text

    def walk(v):
        if isinstance(v, dict):
            return {k: ("<n>" if VOLATILE_KEY.search(k) else walk(x)) for k, x in v.items()
                    if k not in DROP_KEYS and not (cls == "post" and k in ("receipt", "also_placed"))}
        if isinstance(v, list):
            return sorted((walk(x) for x in v), key=lambda x: json.dumps(x, sort_keys=True))
        if cls == "post" and isinstance(v, str) and re.search(r"\d", v) and " " in v:
            return re.sub(r"\d+", "<n>", v)
        return v
    encoded = json.dumps(walk(value), sort_keys=True, separators=(",", ":"))
    return f"{head} {encoded}" if head else encoded


def tokens(run):
    seen = set()
    for node, cls, text in raw_lines(run):
        seen.update(TOKEN.findall(strip(f"{node} {cls} {text}")))
    return seen


def lines(run, fixed):
    mask = lambda s: TOKEN.sub(lambda m: m.group(0) if m.group(0) in fixed else "<v>", strip(s))
    result = []
    for node, cls, text in raw_lines(run):
        node, cls, text = mask(node), mask(cls), mask(text)
        if cls in ("err", "out"):
            text = HOSTS.sub(lambda m: "it hosts " + ", ".join(sorted(m.group(1).split(", "))) + ")", text)
        elif cls == "post" or cls.startswith("get"):
            text = canon(cls, text)
        result.append(f"{node} {cls} {text}")
    return sorted(result)


if __name__ == "__main__":
    mode, run = sys.argv[1], sys.argv[2]
    if mode == "tokens":
        sys.stdout.write("".join(t + "\n" for t in sorted(tokens(run))))
    elif mode == "lines":
        with open(sys.argv[3]) as f:
            fixed = set(f.read().split())
        sys.stdout.write("".join(l + "\n" for l in lines(run, fixed)))
    else:
        sys.exit("usage: observe.py tokens <run> | lines <run> <fixed>")
