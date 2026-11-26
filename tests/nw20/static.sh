#!/usr/bin/env bash
# NW.20's static check (388715b's tests/nw20/static.sh, P0 and P1; vault spec/items/NW.20.md),
# ported to A's layout by DT.164a8 (vault spec/items/DT.164a8.md, section "The port"): A is
# akira/moirai-modelstore-dt164a, model-store's line (356242b, "P") with Detune's changes
# ported onto it, not R's branch.
#
#   tests/nw20/static.sh <spec-commit> <out-dir>
#
# Kept as R runs them: the refusal of a set MOIRAI_TRANSPORT, ZENOH_ROUTER, ZENOH_MODE,
# ZENOH_CONFIG or MOIRAI_E2E_INTERP_NODE_BIN; P1-DEFAULT (TransportKind::Zenoh); P1-L1 (3
# passed), P1-LITE (6 passed), P1-L2 (3 passed; under nodes.lock inside cargo.lock, as every
# node test on this machine, the model_node it builds named to the test through
# MOIRAI_E2E_INTERP_NODE_BIN since the target may sit outside the tree); P1-BUILD-*; P1-ROUTER-FEATURES. Mapped to A, as
# tests/nw18/static.sh maps them: P0-TREE (akira/moirai-modelstore-dt164a), P1-R1 (DT.11's
# list inside A's, no lib test failed), P1-NO-INLINE-TEST (no more than at 356242b or 388715b).
# Dropped, with the reason in the DT.164a8 spec: P0-SCOPE and P0-ORDER (the scope and Cam's C5
# commit order of R's NW.20 branch history; A's history is P's and the DT.164a pieces').
# Exit 0 only when every check passes. Cargo under the shared lock, -j 2, nice 10, offline.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true

LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
NODES_LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/nodes.lock
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
SPEC="${1:?spec commit}"
OUT="${2:?out dir}"
P_BASE=356242b
R_REF=388715b
REFREPO="${DT164_REF_REPO:-$(cd "$ROOT/../../.." && pwd)/moirai-detune}"
BRANCH=akira/moirai-modelstore-dt164a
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
note "spec commit $SPEC, HEAD $(G rev-parse HEAD)"

# ------------------------------------------------------------------ P0
br="$(G branch --show-current)"; dirty="$(G status --porcelain)"
if [ "$br" = "$BRANCH" ] && [ -z "$dirty" ]; then pass "P0-TREE clean on $BRANCH"; else fail "P0-TREE branch $br, changed: $(printf '%s' "$dirty" | head -5 | tr '\n' ' ')"; fi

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
# R's run found model_node in the workspace target; here the target may be CARGO_TARGET_DIR, so the
# binary just built is named to the test, and its scratch goes under OUT, not /tmp.
mkdir -p "$OUT/tmp"
CARGO=(env MOIRAI_E2E_INTERP_NODE_BIN="${CARGO_TARGET_DIR:-$ROOT/target}/debug/examples/model_node" TMPDIR="$OUT/tmp" flock "$LOCK" flock "$NODES_LOCK" nice -n 10 cargo)
tests_pass P1-L2 3 test -j 2 --locked -p moirai-interp --features network --test nw20_default_node_l2 -- --test-threads=1
CARGO=(flock "$LOCK" nice -n 10 cargo)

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
cat "$ROOT/tests/dt11/expected/r1_lib_425602e.txt" "$ROOT/tests/dt11/expected/protocol_governance_eab1c73.txt" | sort > "$OUT/p1-r1.expected"
# Keyed by crate, test function and status: P moved module paths. R1 keys whose function P does
# not define in that crate's src at 356242b are not P's to carry (they are listed, not gated).
key() { awk '{split($1,a,"|"); n=split(a[2],p,"::"); print a[1]" "p[n]" "$NF}' "$1" | sort -u; }
for c in moirai-protocol moirai-crdt moirai-interp moirai-network; do
    G grep -hoE 'fn [A-Za-z0-9_]+' "$P_BASE" -- "$c/src" | awk -v b="${c//-/_}" '{print b" "$2}'
done | sort -u > "$OUT/p1-r1.pfns"
key "$OUT/p1-r1.expected" > "$OUT/p1-r1.ekeys"
awk 'NR==FNR{p[$1" "$2]=1; next} ($1" "$2) in p' "$OUT/p1-r1.pfns" "$OUT/p1-r1.ekeys" > "$OUT/p1-r1.kept"
comm -23 "$OUT/p1-r1.ekeys" "$OUT/p1-r1.kept" > "$OUT/p1-r1.notatp"
key "$OUT/p1-r1.list" > "$OUT/p1-r1.akeys"
missing="$(comm -23 "$OUT/p1-r1.kept" "$OUT/p1-r1.akeys")"
failed="$(grep -E ' FAILED$' "$OUT/p1-r1.list")"
if [ -s "$OUT/p1-r1.kept" ] && [ -z "$missing" ] && [ -z "$failed" ] && grep -q '^test result' "$OUT/p1-r1.log"; then
    pass "P1-R1 the $(wc -l < "$OUT/p1-r1.kept") DT.11 R1 keys P carries are in A's list with their status ($(wc -l < "$OUT/p1-r1.notatp") not at P, listed in p4-r1.notatp); none of A's $(wc -l < "$OUT/p1-r1.list") lib tests failed"
else fail "P1-R1 missing or changed: $(printf '%s' "$missing" | grep -c . || true) ($(printf '%s' "$missing" | head -5 | tr '\n' ';')); failed on A: $(printf '%s' "$failed" | head -5 | tr '\n' ' ')"; fi

added=''
while read -r f; do
    case "$f" in */tests.rs|*_test.rs) continue ;; esac # oracle files (VALIDATION.md section 2)
    now="$(grep -c '#\[cfg(test)\]' "$ROOT/$f" 2>/dev/null || true)"
    p="$(G show "$P_BASE:$f" 2>/dev/null | grep -c '#\[cfg(test)\]' || true)"
    r="$(git -C "$REFREPO" show "$R_REF:$f" 2>/dev/null | grep -c '#\[cfg(test)\]' || true)"
    was=$(( ${p:-0} > ${r:-0} ? ${p:-0} : ${r:-0} ))
    [ "${now:-0}" -le "$was" ] || added="$added $f($p,$r->$now)"
done < <(cd "$ROOT" && git ls-files | grep -E '^[^/]+/src/.*\.rs$')
if ! git -C "$REFREPO" cat-file -e "$R_REF^{commit}" 2>/dev/null; then fail "P1-NO-INLINE-TEST $R_REF not readable in $REFREPO"
elif [ -z "$added" ]; then pass "P1-NO-INLINE-TEST no */src/ file holds more #[cfg(test)] than at $P_BASE or $R_REF"
else fail "P1-NO-INLINE-TEST #[cfg(test)] added (P,R->A):$added"; fi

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
