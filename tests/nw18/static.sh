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
# P4  `cargo build -p moirai-network --lib --no-default-features` with the features
#     crypto,zenoh; zenoh; crypto; none; and the default build: each exits 0. DT.11's R1: the lib
#     tests of moirai-protocol, moirai-crdt, moirai-interp and moirai-network, one invocation, the
#     list and statuses of tests/dt11/expected (r1_lib_425602e + protocol_governance_eab1c73).
#     No `#[cfg(test)]` added in any */src/ file (each file's count as at 08b6791, 0 for a file
#     08b6791 lacks). DEFAULT_TRANSPORT is TransportKind::Tcp. moirai-router's zenoh features
#     inside moirai-network's.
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

out_of_scope=''
for c in $(G rev-list --no-merges "$SPEC..HEAD"); do
    for p in $(G diff-tree --no-commit-id --name-only -r "$c"); do
        grep -qxF "$p" "$HERE/scope.txt" || out_of_scope="$out_of_scope $c:$p"
    done
done
for p in $(G diff --name-only "$SPEC" HEAD); do
    grep -qxF "$p" "$HERE/scope.txt" || out_of_scope="$out_of_scope diff:$p"
done
if [ -z "$out_of_scope" ]; then pass "P0-SCOPE every path changed since the spec commit is in tests/nw18/scope.txt ($(G diff --name-only "$SPEC" HEAD | wc -l) paths)"
else fail "P0-SCOPE paths outside the scope:$out_of_scope"; fi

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

feat() { # manifest -> zenoh features, sorted
    python3 -I - "$1" <<'PY'
import re, sys
text = open(sys.argv[1]).read()
m = re.search(r'^zenoh\s*=\s*\{[^}]*features\s*=\s*\[([^\]]*)\]', text, re.M)
print(" ".join(sorted(re.findall(r'"([^"]+)"', m.group(1)))) if m else print("none")
PY
}
rf="$(feat "$ROOT/moirai-router/Cargo.toml" 2>/dev/null)"; nf="$(feat "$ROOT/moirai-network/Cargo.toml" 2>/dev/null)"
extra="$(comm -23 <(tr ' ' '\n' <<< "$rf" | sort) <(tr ' ' '\n' <<< "$nf" | sort) | tr '\n' ' ')"
if [ -n "$rf" ] && [ "$rf" != none ] && [ -z "$(printf '%s' "$extra" | tr -d ' ')" ]; then pass "P4-ROUTER-FEATURES moirai-router's zenoh features [$rf] inside moirai-network's [$nf]"
else fail "P4-ROUTER-FEATURES moirai-router [$rf], moirai-network [$nf], beyond: [$extra]"; fi

if [ "$FAILS" -eq 0 ]; then echo "NW.18 STATIC: PASS"; exit 0; fi
echo "NW.18 STATIC: FAIL ($FAILS failing checks)"
exit 1
