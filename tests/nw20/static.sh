#!/usr/bin/env bash
# NW.20, P0 and P1's static and L1/L2 checks (vault spec/items/NW.20.md, section 2).
#
#   tests/nw20/static.sh <spec-commit> <out-dir>
#
# P0  the tree clean on akira/detune-component; every non-merge commit on HEAD's first-parent
#     line since the spec commit, and `git diff --name-only <spec-commit> HEAD`, inside the scope
#     as tests/nw20/scope.txt reads at the spec commit (a `**` line takes every path under its
#     directory); no merge commit there (P0-SCOPE). P0-ORDER (Cam's C5): at least two such
#     commits, and a commit S before the first commit F whose transport_config.rs reads
#     `DEFAULT_TRANSPORT ... = TransportKind::Zenoh`, such that at S the default still reads
#     TransportKind::Tcp, S's Dockerfile builds moirai-router and docker/compose differs from the
#     spec commit; F exists.
# P1  DEFAULT_TRANSPORT reads TransportKind::Zenoh (P1-DEFAULT); the L1 test in the default
#     build, 3 passed (P1-L1); the same file in the lite build (--no-default-features
#     --features crypto), 6 passed (P1-LITE); model_node built, then the L2 test, 3 passed
#     (P1-L2); `cargo build -p moirai-network --lib` with crypto,zenoh; zenoh; crypto; none; and
#     the default, each exit 0 (P1-BUILD-*); DT.11's R1 lib test list holds (P1-R1); no
#     `#[cfg(test)]` added in any */src/ file since the spec commit (P1-NO-INLINE-TEST);
#     moirai-router's zenoh features inside moirai-network's (P1-ROUTER-FEATURES), the last four
#     as NW.18's static.sh (ruling R1) runs them.
# Exit 0 only when every check passes. Cargo under the shared lock, -j 2, nice 10.
set -uo pipefail
export LC_ALL=C

LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
SPEC="${1:?spec commit}"
OUT="${2:?out dir}"
BRANCH=akira/detune-component
mkdir -p "$OUT"
export CARGO_BUILD_JOBS=2
CARGO=(flock "$LOCK" nice -n 10 cargo)
FAILS=0
pass() { printf 'PASS %s\n' "$*"; }
fail() { printf 'FAIL %s\n' "$*"; FAILS=$((FAILS + 1)); }
note() { printf 'RECORD %s\n' "$*"; }
G() { git -C "$ROOT" "$@"; }
for v in MOIRAI_TRANSPORT ZENOH_ROUTER ZENOH_MODE ZENOH_CONFIG MOIRAI_E2E_INTERP_NODE_BIN; do
    [ -z "${!v+x}" ] || { echo "NW.20 STATIC REFUSED: $v is set"; exit 2; }
done

SPEC="$(G rev-parse "$SPEC")"
HEAD="$(G rev-parse HEAD)"
note "spec commit $SPEC, HEAD $HEAD"

# ------------------------------------------------------------------ P0
br="$(G branch --show-current)"; dirty="$(G status --porcelain)"
if [ "$br" = "$BRANCH" ] && [ -z "$dirty" ]; then pass "P0-TREE clean on $BRANCH"; else fail "P0-TREE branch $br, changed: $(printf '%s' "$dirty" | head -5 | tr '\n' ' ')"; fi
G show "$SPEC:tests/nw20/scope.txt" > "$OUT/scope.txt" 2>/dev/null
in_scope() { # path -> 0 when a line of the scope takes it
    local p=$1 line
    while read -r line; do
        [ -n "$line" ] || continue
        case "$line" in
            *'/**') [[ "$p" == "${line%'/**'}/"* ]] && return 0 ;;
            *) [ "$p" = "$line" ] && return 0 ;;
        esac
    done < "$OUT/scope.txt"
    return 1
}
outside=""; walked=0
merges="$(G rev-list --merges "$SPEC..HEAD" | wc -l)"
for c in $(G rev-list --first-parent --no-merges "$SPEC..HEAD"); do
    walked=$((walked + 1))
    for p in $(G diff-tree --no-commit-id --name-only -r "$c"); do in_scope "$p" || outside="$outside ${c:0:7}:$p"; done
done
for p in $(G diff --name-only "$SPEC" HEAD); do in_scope "$p" || outside="$outside diff:$p"; done
if [ -s "$OUT/scope.txt" ] && [ -z "$outside" ] && [ "$merges" = 0 ]; then
    pass "P0-SCOPE $walked commit(s) walked, $(G diff --name-only "$SPEC" HEAD | wc -l) path(s) changed, all in scope, no merge"
else fail "P0-SCOPE outside the scope:$outside; merges $merges; scope read: $(tr '\n' ' ' < "$OUT/scope.txt")"; fi
default_at() { G show "$1:moirai-network/src/transport_config.rs" 2>/dev/null | grep -oE 'pub const DEFAULT_TRANSPORT: TransportKind = TransportKind::[A-Za-z]+' | sed 's/.*:://'; }
F=""; S=""
for c in $(G rev-list --reverse --first-parent --no-merges "$SPEC..HEAD"); do
    k="$(default_at "$c")"
    if [ -z "$F" ] && [ "$k" = Zenoh ]; then F=$c; fi
    if [ -z "$F" ] && [ "$k" = Tcp ] && G show "$c:docker/e2e/Dockerfile" 2>/dev/null | grep -q 'moirai-router' \
        && [ -n "$(G diff --name-only "$SPEC" "$c" -- docker/compose)" ]; then S=$c; fi
done
if [ "$walked" -ge 2 ] && [ -n "$S" ] && [ -n "$F" ]; then pass "P0-ORDER the stack's support ${S:0:7} (TCP still the default, the router built, the compose files changed) before the flip ${F:0:7}"
else fail "P0-ORDER commits $walked; stack commit before the flip '${S:0:7}'; flip '${F:0:7}'"; fi

# ------------------------------------------------------------------ P1
line="$(grep -n 'pub const DEFAULT_TRANSPORT' "$ROOT/moirai-network/src/transport_config.rs" 2>&1)"
if printf '%s' "$line" | grep -qE 'pub const DEFAULT_TRANSPORT: TransportKind = TransportKind::Zenoh;'; then pass "P1-DEFAULT $line"
else fail "P1-DEFAULT DEFAULT_TRANSPORT is not TransportKind::Zenoh: ${line:-no such line}"; fi

tests_pass() { # label, expected passed, cargo args...
    local label=$1 want=$2 log="$OUT/p1-$1.log" got
    shift 2
    (cd "$ROOT" && "${CARGO[@]}" "$@") > "$log" 2>&1
    got="$(grep -E '^test result' "$log" | awk '{p += $4; f += $6} END {print p + 0 " " f + 0}')"
    if [ "$got" = "$want 0" ]; then pass "$label $want passed, 0 failed ($*)"
    else fail "$label passed and failed: $got, $want passed registered; $(grep -m3 -E 'panicked|^error' "$log" | tr '\n' ' ' | head -c 500)"; fi
}
tests_pass P1-L1 3 test -j 2 --locked -p moirai-network --test nw20_default_l1
tests_pass P1-LITE 6 test -j 2 --locked -p moirai-network --no-default-features --features crypto --test nw20_default_l1
(cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked -p moirai-interp --features network --example model_node) > "$OUT/p1-model_node.log" 2>&1
tests_pass P1-L2 3 test -j 2 --locked -p moirai-interp --features network --test nw20_default_node_l2 -- --test-threads=1

build() { # label, cargo args...
    local label=$1 log="$OUT/p1-$1.log"
    shift
    if (cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked -p moirai-network --lib "$@") > "$log" 2>&1; then pass "P1-BUILD-$label cargo build -p moirai-network --lib $*"
    else fail "P1-BUILD-$label cargo build -p moirai-network --lib $*: $(grep -m3 -E '^error' "$log" | tr '\n' ' ' | head -c 400)"; fi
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
(cd "$ROOT" && "${CARGO[@]}" test -j 2 --locked -p moirai-protocol -p moirai-crdt -p moirai-interp -p moirai-network --lib --no-fail-fast) > "$OUT/p1-r1.log" 2>&1
parse_tests < "$OUT/p1-r1.log" > "$OUT/p1-r1.list"
d="$(diff <(cat "$ROOT/tests/dt11/expected/r1_lib_425602e.txt" "$ROOT/tests/dt11/expected/protocol_governance_eab1c73.txt" | sort) "$OUT/p1-r1.list")"
if [ -z "$d" ]; then pass "P1-R1 DT.11's lib test list holds ($(wc -l < "$OUT/p1-r1.list") tests, the same list and status)"
else fail "P1-R1 the lib test list differs from DT.11's (< expected, > observed): $(printf '%s' "$d" | head -10 | tr '\n' ' ')"; fi

added=''
while read -r f; do
    now="$(grep -c '#\[cfg(test)\]' "$ROOT/$f" 2>/dev/null || true)"
    was="$(G show "$SPEC:$f" 2>/dev/null | grep -c '#\[cfg(test)\]' || true)"
    [ "${now:-0}" -le "${was:-0}" ] || added="$added $f($was->$now)"
done < <(cd "$ROOT" && git ls-files | grep -E '^[^/]+/src/.*\.rs$')
if [ -z "$added" ]; then pass "P1-NO-INLINE-TEST no #[cfg(test)] added in any */src/ file since the spec commit"
else fail "P1-NO-INLINE-TEST #[cfg(test)] added:$added"; fi

# The manifests as Cargo reads them (they use TOML 1.1 inline tables, which Python's tomllib
# refuses): each package's declared dependencies, with their features and default-features.
(cd "$ROOT" && "${CARGO[@]}" metadata --format-version 1 --no-deps --locked) > "$OUT/p1-metadata.json" 2> "$OUT/p1-features.err"
feat() { # package, all|normal -> its zenoh feature set, sorted ("none": no zenoh dependency, "empty": no feature)
    python3 -I - "$OUT/p1-metadata.json" "$1" "$2" <<'PY'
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
rf="$(feat moirai-router all 2>> "$OUT/p1-features.err")"
nf="$(feat moirai-network normal 2>> "$OUT/p1-features.err")"
extra="$(comm -23 <(tr ' ' '\n' <<< "$rf" | sort -u) <(tr ' ' '\n' <<< "$nf" | sort -u) | tr '\n' ' ')"
ok=1
case "$rf" in ''|none|empty) ok=0 ;; esac
case "$nf" in ''|none|empty) ok=0 ;; esac
if [ "$ok" = 1 ] && [ -z "${extra// /}" ]; then pass "P1-ROUTER-FEATURES moirai-router's zenoh features [$rf] inside moirai-network's [$nf]"
else fail "P1-ROUTER-FEATURES moirai-router [$rf], moirai-network [$nf], beyond: [$extra] $(grep -m2 -E 'rror' "$OUT/p1-features.err" | tr '\n' ' ' | head -c 300)"; fi

if [ "$FAILS" -eq 0 ]; then echo "NW.20 STATIC: PASS"; exit 0; fi
echo "NW.20 STATIC: FAIL ($FAILS failing checks)"
exit 1
