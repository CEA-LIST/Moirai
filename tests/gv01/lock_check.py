#!/usr/bin/env python3
"""GV.01 check 1c (vault spec/items/GV.01.md): Cargo.lock only gains what moirai-governance needs.
Every package of the base lockfile keeps its version, source, checksum and dependency names; every
added package is reachable from moirai-governance in the new lockfile's graph (optional
dependencies included, as Cargo locks them). Usage: lock_check.py <repo root> <base commit>.
Prints the added packages, one finding per line; exit 0 when there are none."""
import subprocess, sys, tomllib, pathlib

def pkgs(text):
    return {(p["name"], p["version"]): p for p in tomllib.loads(text).get("package", [])}

def main():
    root, base = sys.argv[1], sys.argv[2]
    old = pkgs(subprocess.run(["git", "-C", root, "show", f"{base}:Cargo.lock"], check=True, capture_output=True, text=True).stdout)
    new = pkgs((pathlib.Path(root) / "Cargo.lock").read_text())
    bad = []
    names = lambda p: sorted(d.split(" ")[0] for d in p.get("dependencies", []))
    for k, p in old.items():
        q = new.get(k)
        if q is None: bad.append(f"REMOVED {k[0]} {k[1]}"); continue
        for f in ("source", "checksum"):
            if p.get(f) != q.get(f): bad.append(f"CHANGED {k[0]} {k[1]} {f}")
        if names(p) != names(q): bad.append(f"CHANGED {k[0]} {k[1]} dependencies")
    by_name = {}
    for (n, v) in new: by_name.setdefault(n, []).append(v)
    def resolve(dep):
        parts = dep.split(" ")
        vs = by_name.get(parts[0], [])
        return (parts[0], parts[1] if len(parts) > 1 else (vs[0] if len(vs) == 1 else None))
    gov = [k for k in new if k[0] == "moirai-governance"]
    if not gov: bad.append("ABSENT moirai-governance")
    seen, todo = set(), list(gov)
    while todo:
        k = todo.pop()
        if k in seen or k not in new: continue
        seen.add(k); todo += [resolve(d) for d in new[k].get("dependencies", [])]
    added = sorted(set(new) - set(old))
    for k in added:
        if k not in seen: bad.append(f"UNNEEDED {k[0]} {k[1]} (not reachable from moirai-governance)")
    print("lock_check: added " + (", ".join(f"{n} {v}" for n, v in added) or "nothing"))
    for b in bad: print(b)
    sys.exit(1 if bad else 0)

if __name__ == "__main__":
    main()
