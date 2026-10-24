#!/usr/bin/env bash
# NW.23, the structural check (vault spec/items/NW.23.md, section 4.1): the tree carries zenoh
# 1.10.1 as published plus exactly upstream commit 646f2d1b730e (eclipse-zenoh/zenoh PR #2779),
# and nothing else in the build moved.
#
#   tests/nw23/structural.sh <out-dir>
#
# Ground truth: the zenoh-1.10.1 .crate in cargo's cache, accepted only if its sha256 equals the
# checksum the lock at the baseline c8e925a records for it (crates.io's), extracted afresh; the
# upstream diff kept beside this script as a fixture, accepted only by its sha256. The reference
# tree is that extraction with the fixture applied by patch -p2 at zero fuzz; it is compared with
# the vendored tree as committed at HEAD (git archive), not as it sits in the worktree.
#
# Checks, each printed PASS or FAIL; exit 0 only when every one passes:
#   S1 FIXTURE   the fixture's sha256 and its three files
#   S2 REFERENCE the .crate's sha256 equals the baseline lock's checksum; the fixture applies
#                with no offset and no fuzz
#   S3 VENDOR    diff -r of the committed vendor/zenoh-1.10.1 and the reference: no difference
#                (cargo's extraction marker .cargo-ok is not part of the crate, so it may not be
#                there either); the worktree holds no change to the vendored tree, Cargo.toml or
#                Cargo.lock
#   S4 PATCH     root Cargo.toml: [patch.crates-io] is exactly zenoh = { path = "vendor/zenoh-1.10.1" },
#                the file names issue 2581, PR 2779 and commit 646f2d1b730e, and apart from the
#                patch table and workspace.exclude it parses equal to the baseline's
#   S5 SCOPE     every path changed since the baseline is Cargo.toml, Cargo.lock,
#                vendor/zenoh-1.10.1/** or tests/nw23/**; so every zenoh = "=1.10.1" requirement
#                (moirai-network, moirai-router, moirai-interp) stands as it was
#   S6 MEMBERS   cargo metadata's workspace members equal members-c8e925a.txt (no zenoh among them)
#   S7 LOCK      Cargo.lock at HEAD against the baseline's: the only package entry that differs is
#                zenoh 1.10.1, which loses its registry source and checksum and keeps its
#                dependencies; every other entry identical, none added or removed
#   S8 TREE      cargo tree -i zenoh (the workspace with all features; moirai-interp with network;
#                moirai-router) roots at zenoh v1.10.1 (<root>/vendor/zenoh-1.10.1), and no zenoh
#                from the registry is anywhere in the workspace's tree
set -uo pipefail
export LC_ALL=C

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
OUT="${1:?out dir}"
BASE=c8e925a1b750d7eb0a62d4e885ddcc4fb5b5b761
REV=HEAD
FIX="$HERE/zenoh-646f2d1b730e.diff"
FIX_SHA=41a4f7881c57d642e1afca7797f5d965ce7e3430cfca85347da1fa17b95bc2d4
CRATE="$HOME/.cargo/registry/cache/index.crates.io-1949cf8c6b5b557f/zenoh-1.10.1.crate"
VENDOR=vendor/zenoh-1.10.1
LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
CARGO=(flock "$LOCK" nice -n 10 cargo)
[ -e "$OUT" ] && { echo "NW.23 STRUCTURAL: REFUSED $OUT exists (an output directory is used once)"; exit 2; }
mkdir -p "$OUT"
fails=0
check() { # id PASS|FAIL detail
    printf '%s %s %s\n' "$1" "$2" "$3" | tee -a "$OUT/checks.txt"
    [ "$2" = PASS ] || fails=$((fails + 1))
}
cd "$ROOT" || exit 2
echo "NW.23 STRUCTURAL: tree $ROOT at $(git rev-parse HEAD) on $(git branch --show-current), baseline $BASE" | tee "$OUT/checks.txt"

# S1
sha="$(sha256sum "$FIX" | cut -c1-64)"
files="$(grep -E '^diff --git ' "$FIX" | awk '{print $3}' | sed 's#^a/##' | tr '\n' ' ')"
if [ "$sha" = "$FIX_SHA" ] && [ "$files" = "zenoh/src/net/protocol/gossip.rs zenoh/src/net/routing/hat/peer/interests.rs zenoh/src/net/runtime/orchestrator.rs " ]; then
    check S1-FIXTURE PASS "sha256 $sha, files [$files]"
else check S1-FIXTURE FAIL "sha256 $sha (want $FIX_SHA), files [$files]"; fi

# S2
want_ck="$(git show "$BASE:Cargo.lock" | python3 -I -c 'import sys, tomllib
d = tomllib.loads(sys.stdin.read())
print(next(p["checksum"] for p in d["package"] if p["name"] == "zenoh" and p["version"] == "1.10.1"))')"
crate_sha="$(sha256sum "$CRATE" 2>/dev/null | cut -c1-64)"
mkdir -p "$OUT/ref"
ref_ok=0
if [ -n "$crate_sha" ] && [ "$crate_sha" = "$want_ck" ] && tar -xzf "$CRATE" -C "$OUT/ref"; then
    (cd "$OUT/ref/zenoh-1.10.1" && patch -p2 --fuzz=0 --no-backup-if-mismatch < "$FIX") > "$OUT/patch.txt" 2>&1
    prc=$?
    if [ "$prc" -eq 0 ] && [ "$(grep -c '^patching file ' "$OUT/patch.txt")" = 3 ] && ! grep -qiE 'offset|fuzz|fail|reject' "$OUT/patch.txt"; then
        ref_ok=1
        check S2-REFERENCE PASS "crate sha256 $crate_sha = the baseline lock's checksum; fixture applied with no offset or fuzz ($(tr '\n' ' ' < "$OUT/patch.txt"))"
    else check S2-REFERENCE FAIL "patch exit $prc: $(tr '\n' ' ' < "$OUT/patch.txt" | head -c 300)"; fi
else check S2-REFERENCE FAIL "crate sha256 ${crate_sha:-absent}, baseline lock checksum $want_ck"; fi

# S3
mkdir -p "$OUT/committed"
if git cat-file -e "$REV:$VENDOR" 2>/dev/null && git archive "$REV" "$VENDOR" | tar -x -C "$OUT/committed"; then
    if [ "$ref_ok" = 1 ]; then
        diff -r "$OUT/ref/zenoh-1.10.1" "$OUT/committed/$VENDOR" > "$OUT/vendor-diff.txt" 2>&1
        drc=$?
    else drc=9; echo "no reference tree" > "$OUT/vendor-diff.txt"; fi
else drc=9; echo "no $VENDOR at $REV" > "$OUT/vendor-diff.txt"; fi
dirty="$(git status --porcelain --untracked-files=all -- "$VENDOR" Cargo.toml Cargo.lock | head -5 | tr '\n' ' ')"
nfiles="$(find "$OUT/committed/$VENDOR" -type f 2>/dev/null | wc -l)"
if [ "$drc" -eq 0 ] && [ -z "$dirty" ]; then
    check S3-VENDOR PASS "committed $VENDOR ($nfiles files) equals the .crate plus the fixture; worktree clean there"
else check S3-VENDOR FAIL "diff exit $drc: $(head -c 300 "$OUT/vendor-diff.txt" | tr '\n' ' '); worktree changes [$dirty]"; fi

# S4
git show "$BASE:Cargo.toml" > "$OUT/Cargo.toml.base"
git show "$REV:Cargo.toml" > "$OUT/Cargo.toml.rev"
s4="$(python3 -I - "$OUT/Cargo.toml.base" "$OUT/Cargo.toml.rev" <<'PY'
import sys, tomllib
base_text = open(sys.argv[1]).read()
rev_text = open(sys.argv[2]).read()
base, rev = tomllib.loads(base_text), tomllib.loads(rev_text)
why = []
patch = rev.get("patch")
if patch != {"crates-io": {"zenoh": {"path": "vendor/zenoh-1.10.1"}}}:
    why.append(f"patch table is {patch!r}")
for word in ("2581", "2779", "646f2d1b730e"):
    if word not in rev_text:
        why.append(f"no mention of {word}")
def strip(d):
    d = {k: v for k, v in d.items() if k != "patch"}
    if "workspace" in d:
        d["workspace"] = {k: v for k, v in d["workspace"].items() if k != "exclude"}
    return d
if strip(base) != strip(rev):
    keys = sorted(set(strip(base)) | set(strip(rev)))
    why.append("differs from the baseline outside the patch table and workspace.exclude in "
               + ", ".join(k for k in keys if strip(base).get(k) != strip(rev).get(k)))
print("PASS exclude=" + repr(rev.get("workspace", {}).get("exclude")) if not why else "FAIL " + "; ".join(why))
PY
)"
check S4-PATCH "${s4%% *}" "${s4#* }"

# S5
changed="$(git diff --name-only "$BASE" "$REV")"
outside="$(printf '%s\n' "$changed" | grep -vE "^(Cargo\.toml|Cargo\.lock|$VENDOR/.+|tests/nw23/.+)$" | grep -c .)"
reqs="$(git grep -n -E '^zenoh = ' "$REV" -- '*/Cargo.toml' | sed "s/^$REV://" | tr '\n' ' ')"
if [ "$outside" = 0 ]; then
    check S5-SCOPE PASS "$(printf '%s\n' "$changed" | grep -c .) paths changed since the baseline, none outside the scope; zenoh requirements: $reqs"
else check S5-SCOPE FAIL "$outside paths outside the scope: $(printf '%s\n' "$changed" | grep -vE "^(Cargo\.toml|Cargo\.lock|$VENDOR/.+|tests/nw23/.+)$" | head -10 | tr '\n' ' ')"; fi

# S6
("${CARGO[@]}" metadata --format-version 1 --no-deps --locked --offline > "$OUT/metadata.json") 2> "$OUT/metadata.err"
python3 -I -c 'import json, sys
m = json.load(open(sys.argv[1])); root = m["workspace_root"]; pk = {p["id"]: p for p in m["packages"]}
for i in sorted(m["workspace_members"], key=lambda i: pk[i]["manifest_path"]):
    print(pk[i]["name"], pk[i]["version"], pk[i]["manifest_path"].replace(root + "/", ""))' "$OUT/metadata.json" > "$OUT/members.txt" 2>> "$OUT/metadata.err"
if [ -s "$OUT/members.txt" ] && cmp -s "$OUT/members.txt" "$HERE/members-c8e925a.txt"; then
    check S6-MEMBERS PASS "$(wc -l < "$OUT/members.txt") members, as at the baseline"
else check S6-MEMBERS FAIL "members differ: $(diff "$HERE/members-c8e925a.txt" "$OUT/members.txt" | grep '^[<>]' | tr '\n' ' ' | head -c 300) $(head -c 200 "$OUT/metadata.err" | tr '\n' ' ')"; fi

# S7
git show "$BASE:Cargo.lock" > "$OUT/Cargo.lock.base"
git show "$REV:Cargo.lock" > "$OUT/Cargo.lock.rev"
s7="$(python3 -I - "$OUT/Cargo.lock.base" "$OUT/Cargo.lock.rev" <<'PY'
import sys, tomllib
base, rev = (tomllib.loads(open(p).read()) for p in sys.argv[1:3])
why = []
if base.get("version") != rev.get("version"):
    why.append(f"lock version {base.get('version')} -> {rev.get('version')}")
if set(base) != set(rev):
    why.append(f"lock sections {sorted(base)} -> {sorted(rev)}")
key = lambda p: (p["name"], p["version"], p.get("source"))
b = {key(p): p for p in base["package"]}
r = {key(p): p for p in rev["package"]}
reg = "registry+https://github.com/rust-lang/crates.io-index"
gone, new = set(b) - set(r), set(r) - set(b)
if gone != {("zenoh", "1.10.1", reg)}:
    why.append(f"entries gone: {sorted(map(str, gone))}")
if new != {("zenoh", "1.10.1", None)}:
    why.append(f"entries added: {sorted(map(str, new))}")
else:
    z, zb = r[("zenoh", "1.10.1", None)], b.get(("zenoh", "1.10.1", reg), {})
    if set(z) - {"name", "version", "dependencies"}:
        why.append(f"path zenoh entry carries {sorted(set(z) - {'name', 'version', 'dependencies'})}")
    if z.get("dependencies") != zb.get("dependencies"):
        why.append("zenoh's dependencies changed")
changed = sorted(str(k) for k in set(b) & set(r) if b[k] != r[k])
if changed:
    why.append(f"entries changed: {changed[:8]}")
zen = [k for k in r if k[0] == "zenoh"]
if len(zen) != 1:
    why.append(f"{len(zen)} zenoh entries")
print(f"PASS {len(r)} packages, only zenoh 1.10.1 moved (registry source and checksum gone, dependencies kept)" if not why else "FAIL " + "; ".join(why))
PY
)"
check S7-LOCK "${s7%% *}" "${s7#* }"

# S8
want_root="zenoh v1.10.1 ($ROOT/$VENDOR)"
t1="$("${CARGO[@]}" tree -i zenoh --workspace --all-features -e normal,build,dev --locked --offline --prefix none 2>&1)"
t2="$("${CARGO[@]}" tree -i zenoh -p moirai-interp --features network -e normal,build,dev --locked --offline --prefix none 2>&1)"
t3="$("${CARGO[@]}" tree -i zenoh -p moirai-router -e normal,build,dev --locked --offline --prefix none 2>&1)"
all="$("${CARGO[@]}" tree --workspace --all-features -e normal,build,dev --locked --offline --prefix none 2>&1)"
printf '%s\n--\n%s\n--\n%s\n' "$t1" "$t2" "$t3" > "$OUT/tree-i-zenoh.txt"
registry_zenoh="$(printf '%s\n' "$all" | grep -E '^zenoh v' | grep -vF "$want_root" | sort -u | head -3 | tr '\n' ' ')"
consumers="$(printf '%s\n' "$t1" | sed -n '2,$p' | grep -F "($ROOT/" | awk '{print $1}' | sort -u | tr '\n' ' ')"
if [ "$(printf '%s\n' "$t1" | head -1)" = "$want_root" ] && [ "$(printf '%s\n' "$t2" | head -1)" = "$want_root" ] \
   && [ "$(printf '%s\n' "$t3" | head -1)" = "$want_root" ] && [ -z "$registry_zenoh" ] && printf '%s\n' "$all" | grep -qF "$want_root"; then
    check S8-TREE PASS "every inverted tree roots at '$want_root'; workspace packages reaching it: $consumers"
else check S8-TREE FAIL "roots: '$(printf '%s\n' "$t1" | head -1)' / '$(printf '%s\n' "$t2" | head -1)' / '$(printf '%s\n' "$t3" | head -1)'; other zenoh in the tree: [$registry_zenoh]"; fi

if [ "$fails" -eq 0 ]; then echo "NW.23 STRUCTURAL: PASS (8 of 8)" | tee -a "$OUT/checks.txt"; exit 0
else echo "NW.23 STRUCTURAL: FAIL ($fails of 8 failing)" | tee -a "$OUT/checks.txt"; exit 1; fi
