#!/usr/bin/env bash
# NW.18, P0 and P4: the merge and the builds (vault spec/items/NW.18.md, sections P0 and P4).
#
#   tests/nw18/static.sh <spec-commit> <out-dir>
#
# P0  exactly one merge commit Mg in <spec-commit>..HEAD, Mg^1 = <spec-commit>, Mg^2 = 9d1485f;
#     every other commit there and `git diff --name-only <spec-commit> HEAD` inside the scope
#     (tests/nw18/scope.txt); the 44 Zenoh test paths (tests/nw18/zenoh-test-paths.txt)
#     byte-identical to 9d1485f; every test path of 08b6791 byte-identical to 08b6791; the tree
#     clean on akira/detune-component. Recorded, not gated: Mg's tree against
#     `git merge-tree --write-tree <spec-commit> 9d1485f`.
#     Ruling R1 (2026-10-23, vault spec/items/NW.18.md, "Ruling R1"): "every other commit" is
#     every non-merge commit on HEAD's first-parent line since the spec commit, together with
#     every non-merge commit in <spec-commit>..HEAD outside 9d1485f's history (the merge's second
#     parent brings 9d1485f's own commits, which P0-MERGE fixes); the scope is read from the spec
#     commit, never from the tree. One commit is allowed beside the scope: the ruling's own
#     commit R, whose single path is tests/nw18/static.sh and whose static.sh is the registered
#     one (STATIC_PIN below); the diff since the spec commit may then hold static.sh, provided
#     static.sh at HEAD is the registered one. P0-STATIC-PIN: static.sh at HEAD, mode 100755, and
#     the running script are that version. STATIC_PIN is the sha256 of this file with its value
#     replaced by 64 zeros; the vault registers it and the file's own sha256.
# P4  `cargo build -p moirai-network --lib --no-default-features` with the features
#     crypto,zenoh; zenoh; crypto; none; and the default build: each exits 0. DT.11's R1: the lib
#     tests of moirai-protocol, moirai-crdt, moirai-interp and moirai-network, one invocation, the
#     list and statuses of tests/dt11/expected (r1_lib_425602e + protocol_governance_eab1c73).
#     No `#[cfg(test)]` added in any */src/ file (each file's count as at 08b6791, 0 for a file
#     08b6791 lacks). DEFAULT_TRANSPORT is TransportKind::Tcp. moirai-router's zenoh features
#     inside moirai-network's, as `cargo metadata` reads the manifests: the router's set is the
#     union over every zenoh dependency it declares (any kind, any target), the network's is its
#     normal zenoh dependency, each with `default` counted unless default-features = false; the
#     router's set must be non-empty (ruling R1: the check never ran its positive path before).
# Exit 0 only when every gated check passes. Cargo runs under the shared lock, -j 2, nice 10.
set -uo pipefail
export LC_ALL=C

LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
SPEC="${1:?spec commit}"
OUT="${2:?out dir}"
DETUNE=08b6791e070b98f523c872ee3da1321d1955d673
ZENOH=9d1485f6786486c0c9f8837e678b7e0a050a3efb
BRANCH=akira/detune-component
SELF=tests/nw18/static.sh
STATIC_PIN=edb7a4daaacd05d8b3dc9d199950460eaeb88a25f7caa21a33d5c6c00f8f2bdf
mkdir -p "$OUT"
export CARGO_BUILD_JOBS=2
CARGO=(flock "$LOCK" nice -n 10 cargo)
FAILS=0
pass() { printf 'PASS %s\n' "$*"; }
fail() { printf 'FAIL %s\n' "$*"; FAILS=$((FAILS + 1)); }
note() { printf 'RECORD %s\n' "$*"; }
G() { git -C "$ROOT" "$@"; }

SPEC="$(G rev-parse "$SPEC")"
HEAD="$(G rev-parse HEAD)"
note "spec commit $SPEC, HEAD $HEAD"

# ------------------------------------------------------------------ P0
br="$(G branch --show-current)"; dirty="$(G status --porcelain)"
if [ "$br" = "$BRANCH" ] && [ -z "$dirty" ]; then pass "P0-TREE on $BRANCH, clean"
else fail "P0-TREE branch '$br', changed paths: $(printf '%s' "$dirty" | head -5 | tr '\n' ' ')"; fi

merges="$(G rev-list --merges "$SPEC..HEAD")"
n="$(printf '%s' "$merges" | grep -c . || true)"
if [ "$n" = 1 ]; then
    mg="$merges"
    p1="$(G rev-parse "$mg^1")"; p2="$(G rev-parse "$mg^2")"
    if [ "$p1" = "$SPEC" ] && [ "$p2" = "$ZENOH" ]; then pass "P0-MERGE one merge commit $mg, parents $p1 (the spec commit) and $p2 (9d1485f)"
    else fail "P0-MERGE $mg has parents $p1 and $p2; registered $SPEC and $ZENOH"; fi
    mt="$(G merge-tree --write-tree "$SPEC" "$ZENOH" 2>/dev/null | head -1)"
    note "Mg tree $(G rev-parse "$mg^{tree}"), merge-tree of the parents ${mt:-none} (exit status of merge-tree not gated: the merge has conflicts)"
else
    fail "P0-MERGE $n merge commits in $SPEC..HEAD, exactly one registered: $(printf '%s' "$merges" | tr '\n' ' ')"
fi

# Ruling R1: the walk, the scope as at the spec commit, and the one ruling commit R.
ZEROS=0000000000000000000000000000000000000000000000000000000000000000
pin_of() { sed -E "s/^STATIC_PIN=[0-9a-f]{64}\$/STATIC_PIN=$ZEROS/" | sha256sum | cut -c1-64; }
registered() { # commit: its static.sh is the registered version, mode 100755
    [ "$(G show "$1:$SELF" 2>/dev/null | pin_of)" = "$STATIC_PIN" ] && [ "$(G ls-tree "$1" -- "$SELF" | cut -c1-6)" = 100755 ]
}
scope="$(G show "$SPEC:tests/nw18/scope.txt" 2>/dev/null)"
in_scope() { [ -n "$1" ] && printf '%s\n' "$scope" | grep -qxF -- "$1"; }
walk="$( { G rev-list --first-parent --no-merges "$SPEC..HEAD"; G rev-list --no-merges "$SPEC..HEAD" "^$ZENOH"; } | sort -u)"
out_of_scope=''; ruling=''
for c in $walk; do
    paths="$(G diff-tree --no-commit-id --name-only -r "$c")"
    if [ "$paths" = "$SELF" ] && registered "$c"; then ruling="$ruling $c"; continue; fi
    for p in $paths; do in_scope "$p" || out_of_scope="$out_of_scope $c:$p"; done
done
nr="$(printf '%s' "$ruling" | wc -w)"
if [ "$nr" -gt 1 ]; then for c in $ruling; do out_of_scope="$out_of_scope $c:$SELF(one of $nr ruling commits, one allowed)"; done; fi
for p in $(G diff --name-only "$SPEC" HEAD); do
    if [ "$p" = "$SELF" ] && [ "$nr" = 1 ] && registered HEAD; then continue; fi
    in_scope "$p" || out_of_scope="$out_of_scope diff:$p"
done
nwalk="$(printf '%s\n' "$walk" | grep -c . || true)"
if [ -z "$scope" ]; then fail "P0-SCOPE no tests/nw18/scope.txt at the spec commit $SPEC"
elif [ -z "$out_of_scope" ]; then pass "P0-SCOPE every path changed since the spec commit is in the spec commit's tests/nw18/scope.txt or is $SELF by the ruling commit ($(G diff --name-only "$SPEC" HEAD | wc -l) paths; $nwalk commits walked; ruling commit:${ruling:- none})"
else fail "P0-SCOPE paths outside the scope ($nwalk commits walked):$out_of_scope"; fi

if registered HEAD && cmp -s <(G show "HEAD:$SELF") "${BASH_SOURCE[0]}"; then pass "P0-STATIC-PIN $SELF at HEAD (mode 100755) and the running script are ruling R1's registered version (pin $STATIC_PIN, file sha256 $(sha256sum < "${BASH_SOURCE[0]}" | cut -c1-64))"
else fail "P0-STATIC-PIN $SELF is not ruling R1's registered version: HEAD's blob pin $(G show "HEAD:$SELF" 2>/dev/null | pin_of), mode $(G ls-tree HEAD -- "$SELF" | cut -c1-6), the running script's pin $(pin_of < "${BASH_SOURCE[0]}"), registered $STATIC_PIN"; fi

mapfile -t zpaths < "$HERE/zenoh-test-paths.txt"
if [ "${#zpaths[@]}" = 44 ] && G diff --quiet "$ZENOH" HEAD -- "${zpaths[@]}"; then pass "P0-ZENOH-TESTS the 44 Zenoh test paths are byte-identical to 9d1485f"
else fail "P0-ZENOH-TESTS ${#zpaths[@]} paths listed; differing: $(G diff --name-only "$ZENOH" HEAD -- "${zpaths[@]}" | tr '\n' ' ')"; fi

mapfile -t dpaths < <(G ls-tree -r --name-only "$DETUNE" | grep -E '(^|/)tests/|_test\.rs$|(^|/)tests\.rs$')
if G diff --quiet "$DETUNE" HEAD -- "${dpaths[@]}"; then pass "P0-DETUNE-TESTS the ${#dpaths[@]} test paths of 08b6791 are unchanged"
else fail "P0-DETUNE-TESTS changed since 08b6791: $(G diff --name-only "$DETUNE" HEAD -- "${dpaths[@]}" | head -10 | tr '\n' ' ')"; fi

# ------------------------------------------------------------------ P4
line="$(grep -n 'pub const DEFAULT_TRANSPORT' "$ROOT/moirai-network/src/transport_config.rs" 2>&1)"
if printf '%s' "$line" | grep -qE 'pub const DEFAULT_TRANSPORT: TransportKind = TransportKind::Tcp;'; then pass "P4-DEFAULT $line"
else fail "P4-DEFAULT DEFAULT_TRANSPORT is not TransportKind::Tcp: ${line:-no such line}"; fi

build() { # label, cargo args...
    local label=$1 log="$OUT/p4-$1.log"
    shift
    if (cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked -p moirai-network --lib "$@") > "$log" 2>&1; then pass "P4-BUILD-$label cargo build -p moirai-network --lib $*"
    else fail "P4-BUILD-$label cargo build -p moirai-network --lib $*: $(grep -m3 -E '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi
}
build crypto-zenoh --no-default-features --features crypto,zenoh
build zenoh --no-default-features --features zenoh
build crypto --no-default-features --features crypto
build none --no-default-features
build default
note "moirai-network default features: $(cd "$ROOT" && cargo metadata --format-version 1 --no-deps --locked 2>/dev/null | python3 -I -c 'import json,sys; m=json.load(sys.stdin); print([p["features"].get("default") for p in m["packages"] if p["name"]=="moirai-network"])')"

# DT.11's R1, as tests/dt11/oracle.sh runs and parses it.
parse_tests() {
  awk '
    /^ *Running / {
      src = $2; if (src == "unittests") src = $3
      bin = $0; sub(/.*\/deps\//, "", bin); sub(/-[0-9a-f]+(\.exe)?\)[[:space:]]*$/, "", bin)
      next
    }
    /^test .* \.\.\. (ok|FAILED|ignored)/ {
      name = $0; sub(/^test /, "", name); sub(/ \.\.\. .*/, "", name)
      st = $0; sub(/.* \.\.\. /, "", st); sub(/[, ].*/, "", st)
      print bin "|" src "::" name " " st
    }' | sort
}
(cd "$ROOT" && "${CARGO[@]}" test -j 2 --locked -p moirai-protocol -p moirai-crdt -p moirai-interp -p moirai-network --lib --no-fail-fast) > "$OUT/p4-r1.log" 2>&1
parse_tests < "$OUT/p4-r1.log" > "$OUT/p4-r1.list"
d="$(diff <(cat "$ROOT/tests/dt11/expected/r1_lib_425602e.txt" "$ROOT/tests/dt11/expected/protocol_governance_eab1c73.txt" | sort) "$OUT/p4-r1.list")"
if [ -z "$d" ]; then pass "P4-R1 DT.11's lib test list holds ($(wc -l < "$OUT/p4-r1.list") tests, the same list and status)"
else fail "P4-R1 the lib test list differs from DT.11's (< expected, > observed): $(printf '%s' "$d" | head -10 | tr '\n' ' ')"; fi

added=''
while read -r f; do
    now="$(grep -c '#\[cfg(test)\]' "$ROOT/$f" 2>/dev/null || true)"
    was="$(G show "$DETUNE:$f" 2>/dev/null | grep -c '#\[cfg(test)\]' || true)"
    [ "${now:-0}" -le "${was:-0}" ] || added="$added $f($was->$now)"
done < <(cd "$ROOT" && git ls-files | grep -E '^[^/]+/src/.*\.rs$')
if [ -z "$added" ]; then pass "P4-NO-INLINE-TEST no #[cfg(test)] added in any */src/ file since 08b6791"
else fail "P4-NO-INLINE-TEST #[cfg(test)] added:$added"; fi

# The manifests as Cargo reads them (they use TOML 1.1 inline tables, which Python's tomllib
# refuses): each package's declared dependencies, with their features and default-features.
(cd "$ROOT" && "${CARGO[@]}" metadata --format-version 1 --no-deps --locked) > "$OUT/p4-metadata.json" 2> "$OUT/p4-features.err"
feat() { # package, all|normal -> its zenoh feature set, sorted ("none": no zenoh dependency, "empty": no feature)
    python3 -I - "$OUT/p4-metadata.json" "$1" "$2" <<'PY'
import json, sys
path, name, which = sys.argv[1:4]
with open(path) as f:
    pkgs = [p for p in json.load(f)["packages"] if p["name"] == name]
if len(pkgs) != 1:
    print("none")
    sys.exit(0)
found = [d for d in pkgs[0]["dependencies"] if d["name"] == "zenoh"
         and (which == "all" or (d["kind"] is None and d["target"] is None))]
if not found:
    print("none")
    sys.exit(0)
out = set()
for d in found:
    out.update(d["features"])
    if d["uses_default_features"]:
        out.add("default")
print(" ".join(sorted(out)) if out else "empty")
PY
}
rf="$(feat moirai-router all 2>> "$OUT/p4-features.err")"
nf="$(feat moirai-network normal 2>> "$OUT/p4-features.err")"
extra="$(comm -23 <(tr ' ' '\n' <<< "$rf" | sort -u) <(tr ' ' '\n' <<< "$nf" | sort -u) | tr '\n' ' ')"
ok=1
case "$rf" in ''|none|empty) ok=0 ;; esac
case "$nf" in ''|none|empty) ok=0 ;; esac
if [ "$ok" = 1 ] && [ -z "${extra// /}" ]; then pass "P4-ROUTER-FEATURES moirai-router's zenoh features [$rf] inside moirai-network's [$nf]"
else fail "P4-ROUTER-FEATURES moirai-router [$rf], moirai-network [$nf], beyond: [$extra] $(grep -m2 -E 'rror' "$OUT/p4-features.err" | tr '\n' ' ' | head -c 300)"; fi

if [ "$FAILS" -eq 0 ]; then echo "NW.18 STATIC: PASS"; exit 0; fi
echo "NW.18 STATIC: FAIL ($FAILS failing checks)"
exit 1
