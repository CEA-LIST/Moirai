#!/usr/bin/env python3
"""GV.01 check 4 (vault spec/items/GV.01.md): the inline test code moved from governance-plane
eab1c73 keeps its text. Every fn inside a #[cfg(test)] mod, and every fn of testkit.rs and
key_lite.rs, is keyed by module path; a fn whose eab1c73 text names none of the protocol types the
port changes (PORT below) must be equal after normalising (whitespace, trailing commas, the seam
path, the crypto feature name); a fn that names one may change, but its count of checks (CHECK)
must not drop. Every eab1c73 #[test] must still exist; no new #[test] may appear.
Usage: moved_tests.py <repo root> <base commit> [<repo holding the base commit>, default the root]. Prints one line per finding, exit 0 when none."""
import re, subprocess, sys, pathlib

PORT = re.compile(r"\b(EventId|Interner|Resolver|ReplicaIdx|ReplicaId|ReplicaIdOwned|Lamport|Version|Seq|Event|Tcsb|Replica|intern_str|with_signature)\b")
CHECK = re.compile(r"\b(?:debug_)?assert(?:_eq|_ne|_matches)?!|\bpanic!|\bunreachable!|\bmatches!|\.(?:expect|expect_err|unwrap|unwrap_err|unwrap_or_else)\(")
TEST_FILES = {"testkit", "key_lite"}

def mask(s):
    """Blank out comments, strings and char literals, keeping offsets."""
    out, i, n = list(s), 0, len(s)
    def blank(a, b):
        for k in range(a, b):
            if out[k] != "\n": out[k] = " "
    while i < n:
        c = s[i]
        if s.startswith("//", i):
            j = s.find("\n", i); j = n if j < 0 else j; blank(i, j); i = j
        elif s.startswith("/*", i):
            d, j = 1, i + 2
            while j < n and d:
                if s.startswith("/*", j): d += 1; j += 2
                elif s.startswith("*/", j): d -= 1; j += 2
                else: j += 1
            blank(i, j); i = j
        elif (m := re.match(r'b?r(#*)"', s[i:])) and (i == 0 or not (s[i-1].isalnum() or s[i-1] == "_")):
            end = '"' + m.group(1); j = s.find(end, i + m.end()); j = n if j < 0 else j + len(end); blank(i, j); i = j
        elif c == '"' or (c == "b" and s.startswith('b"', i) and (i == 0 or not s[i-1].isalnum())):
            j = i + (2 if c == "b" else 1)
            while j < n and s[j] != '"': j += 2 if s[j] == "\\" else 1
            blank(i, j + 1); i = j + 1
        elif c == "'" and (m := re.match(r"'(\\.[^']*|[^\\'])'", s[i:])):
            blank(i, i + m.end()); i += m.end()
        else:
            i += 1
    return "".join(out)

def match_brace(m, i):
    d = 0
    for j in range(i, len(m)):
        if m[j] == "{": d += 1
        elif m[j] == "}":
            d -= 1
            if d == 0: return j
    raise ValueError("unbalanced")

def fns(src, modpath):
    """{key: (text, is_test)} for the test-only fns of one file."""
    m = mask(src)
    mods = []  # (start, end, name, is_test)
    for mm in re.finditer(r"\bmod\s+(\w+)\s*\{", m):
        b = mm.end() - 1
        head = m[max(0, mm.start() - 300):mm.start()]
        head = head[max(head.rfind("}"), head.rfind(";")) + 1:]
        mods.append((b, match_brace(m, b), mm.group(1), "#[cfg(test)]" in head.replace(" ", "")))
    whole = modpath.split("::")[-1] in TEST_FILES or modpath.endswith("key_lite")
    out, seen, pos = {}, {}, 0
    for fm in re.finditer(r"\bfn\s+(\w+)", m):
        if fm.start() < pos: continue
        j, d = fm.end(), 0
        while j < len(m):
            ch = m[j]
            if ch in "([": d += 1
            elif ch in ")]": d -= 1
            elif d == 0 and ch in "{;": break
            j += 1
        if j >= len(m) or m[j] == ";": continue
        end = match_brace(m, j); pos = end
        encl = [x for x in mods if x[0] < fm.start() < x[1]]
        if not (whole or any(x[3] for x in encl)): continue
        attrs = m[max(0, fm.start() - 400):fm.start()]
        attrs = attrs[max(attrs.rfind("}"), attrs.rfind(";")) + 1:].replace(" ", "")
        key = "::".join([p for p in [modpath] + [x[2] for x in sorted(encl)] if p] + [fm.group(1)])
        seen[key] = seen.get(key, 0) + 1
        if seen[key] > 1: key += "#%d" % seen[key]
        out[key] = (src[j:end + 1], "#[test]" in attrs, src[fm.start():j], m[j:end + 1])
    return out

def norm(t):
    t = re.sub(r"(?:moirai_protocol|moirai_governance|crate|super)::(?:governance|seam)::", "@::", t)
    t = t.replace('"gov-crypto"', '"crypto"')
    t = re.sub(r"\s+", "", t)
    return re.sub(r",([)\]}])", r"\1", t)

def modpath(rel):
    p = pathlib.PurePosixPath(rel)
    parts = list(p.with_suffix("").parts)
    if parts[:3] == ["moirai-protocol", "src", "governance"]: parts = ["seam"] + parts[3:]
    elif parts[:2] == ["moirai-governance", "src"]: parts = parts[2:]
    else: return None
    if parts and parts[-1] in ("mod", "lib"): parts = parts[:-1]
    return "::".join(parts)

def collect(files, read):
    out = {}
    for rel in files:
        mp = modpath(rel)
        if mp is None or not rel.endswith(".rs"): continue
        for k, v in fns(read(rel), mp).items(): out[k] = v
    return out

def main():
    root, base = sys.argv[1], sys.argv[2]
    brepo = sys.argv[3] if len(sys.argv) > 3 else root
    git = lambda *a: subprocess.run(["git", "-C", brepo, *a], check=True, capture_output=True, text=True).stdout
    bfiles = git("ls-tree", "-r", "--name-only", base, "moirai-governance/src", "moirai-protocol/src/governance").split()
    B = collect(bfiles, lambda r: git("show", f"{base}:{r}"))
    croot = pathlib.Path(root)
    cfiles = [str(p.relative_to(croot)) for p in (croot / "moirai-governance/src").rglob("*.rs")] if (croot / "moirai-governance/src").is_dir() else []
    C = collect(cfiles, lambda r: (croot / r).read_text())
    bad = 0
    def say(s):
        nonlocal bad; bad += 1; print(s)
    nb = sum(1 for v in B.values() if v[1])
    for k, (body, is_test, sig, mbody) in sorted(B.items()):
        ported = bool(PORT.search(sig + body))
        if k not in C:
            if is_test or not ported: say(f"MISSING {'test' if is_test else 'helper'} {k}")
            continue
        cb = C[k][0]
        if not ported:
            if norm(sig + body) != norm(C[k][2] + cb): say(f"CHANGED {k} (names no ported type, must keep its text)")
        else:
            a, c = len(CHECK.findall(mbody)), len(CHECK.findall(C[k][3]))
            if c < a: say(f"FEWER_CHECKS {k}: {c} < {a} at {base[:7]}")
    for k, v in sorted(C.items()):
        if v[1] and k not in B: say(f"NEW_TEST {k}")
    print(f"moved_tests: {len(B)} fns at {base[:7]} ({nb} tests, {sum(1 for k,v in B.items() if PORT.search(v[2]+v[0]))} may change), {len(C)} in the candidate, {bad} findings")
    sys.exit(1 if bad else 0)

if __name__ == "__main__":
    main()
