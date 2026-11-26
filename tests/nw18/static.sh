#!/usr/bin/env bash
# NW.18's static check (388715b's tests/nw18/static.sh, P0 and P4; vault spec/items/NW.18.md),
# ported to A's layout by DT.164a8 (vault spec/items/DT.164a8.md, section "The port"): A is
# akira/moirai-modelstore-dt164a, model-store's line (356242b, "P") with Detune's changes
# ported onto it, not R's branch with its NW.18 merge.
#
#   tests/nw18/static.sh <spec-commit> <out-dir>
#
# Kept as R runs them: P4-BUILD-* (moirai-network --lib with crypto,zenoh; zenoh; crypto; none;
# the default), P4-ROUTER-FEATURES. Mapped to A:
#   P0-TREE          clean, on akira/moirai-modelstore-dt164a (R: akira/detune-component);
#   P0-ZENOH-LINE    9d1485f is an ancestor of HEAD (R: one merge commit with 9d1485f as its
#                    second parent; A takes the Zenoh line through P's history);
#   P0-ZENOH-TESTS   the 44 Zenoh test paths byte-identical to P, 356242b (R: to 9d1485f;
#                    NW.20 changed three of them on R itself, and A carries P's versions);
#   P4-R1            every key (crate, test function, status) of DT.11's R1 list (tests/dt11/
#                    expected, R's files) whose function P defines in that crate's src is in A's
#                    lib test list, and no lib test of A fails (R: the list equal);
#   P4-NO-INLINE-TEST no */src/ implementation file holds more #[cfg(test)] lines than at P
#                    (356242b) or at R (388715b), whichever is more (R: than at 08b6791);
#                    files named tests.rs or *_test.rs are oracle files and not counted.
# Dropped, with the reason in the DT.164a8 spec: P0-SCOPE and P0-STATIC-PIN (the scope and the
# ruling commit of R's NW.18 branch history), P0-DETUNE-TESTS (A adapts R's tests through the
# DT.164a shims, checked by name by tests/dt164/a*), P4-DEFAULT (TransportKind::Tcp; NW.20
# flipped the default on R itself, and tests/nw20/static.sh's P1-DEFAULT carries the check).
# Exit 0 only when every check passes. Cargo under the shared lock, -j 2, nice 10, offline.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true

LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
SPEC="${1:?spec commit}"
OUT="${2:?out dir}"
ZENOH=9d1485f6786486c0c9f8837e678b7e0a050a3efb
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

SPEC="$(G rev-parse "$SPEC")"
note "spec commit $SPEC, HEAD $(G rev-parse HEAD)"

# ------------------------------------------------------------------ P0
br="$(G branch --show-current)"; dirty="$(G status --porcelain)"
if [ "$br" = "$BRANCH" ] && [ -z "$dirty" ]; then pass "P0-TREE on $BRANCH, clean"
else fail "P0-TREE branch '$br', changed paths: $(printf '%s' "$dirty" | head -5 | tr '\n' ' ')"; fi

if G merge-base --is-ancestor "$ZENOH" HEAD; then pass "P0-ZENOH-LINE 9d1485f is an ancestor of HEAD"
else fail "P0-ZENOH-LINE 9d1485f is not an ancestor of HEAD"; fi

mapfile -t zpaths < "$HERE/zenoh-test-paths.txt"
if [ "${#zpaths[@]}" = 44 ] && G diff --quiet "$P_BASE" HEAD -- "${zpaths[@]}"; then pass "P0-ZENOH-TESTS the 44 Zenoh test paths are byte-identical to P ($P_BASE)"
else fail "P0-ZENOH-TESTS ${#zpaths[@]} paths listed; differing from $P_BASE: $(G diff --name-only "$P_BASE" HEAD -- "${zpaths[@]}" | tr '\n' ' ')"; fi

# ------------------------------------------------------------------ P4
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
cat "$ROOT/tests/dt11/expected/r1_lib_425602e.txt" "$ROOT/tests/dt11/expected/protocol_governance_eab1c73.txt" | sort > "$OUT/p4-r1.expected"
# Keyed by crate, test function and status: P moved module paths. R1 keys whose function P does
# not define in that crate's src at 356242b are not P's to carry (they are listed, not gated).
key() { awk '{split($1,a,"|"); n=split(a[2],p,"::"); print a[1]" "p[n]" "$NF}' "$1" | sort -u; }
for c in moirai-protocol moirai-crdt moirai-interp moirai-network; do
    G grep -hoE 'fn [A-Za-z0-9_]+' "$P_BASE" -- "$c/src" | awk -v b="${c//-/_}" '{print b" "$2}'
done | sort -u > "$OUT/p4-r1.pfns"
key "$OUT/p4-r1.expected" > "$OUT/p4-r1.ekeys"
awk 'NR==FNR{p[$1" "$2]=1; next} ($1" "$2) in p' "$OUT/p4-r1.pfns" "$OUT/p4-r1.ekeys" > "$OUT/p4-r1.kept"
comm -23 "$OUT/p4-r1.ekeys" "$OUT/p4-r1.kept" > "$OUT/p4-r1.notatp"
key "$OUT/p4-r1.list" > "$OUT/p4-r1.akeys"
missing="$(comm -23 "$OUT/p4-r1.kept" "$OUT/p4-r1.akeys")"
failed="$(grep -E ' FAILED$' "$OUT/p4-r1.list")"
if [ -s "$OUT/p4-r1.kept" ] && [ -z "$missing" ] && [ -z "$failed" ] && grep -q '^test result' "$OUT/p4-r1.log"; then
    pass "P4-R1 the $(wc -l < "$OUT/p4-r1.kept") DT.11 R1 keys P carries are in A's list with their status ($(wc -l < "$OUT/p4-r1.notatp") not at P, listed in p4-r1.notatp); none of A's $(wc -l < "$OUT/p4-r1.list") lib tests failed"
else fail "P4-R1 missing or changed: $(printf '%s' "$missing" | grep -c . || true) ($(printf '%s' "$missing" | head -5 | tr '\n' ';')); failed on A: $(printf '%s' "$failed" | head -5 | tr '\n' ' ')"; fi

added=''
while read -r f; do
    case "$f" in */tests.rs|*_test.rs) continue ;; esac # oracle files (VALIDATION.md section 2)
    now="$(grep -c '#\[cfg(test)\]' "$ROOT/$f" 2>/dev/null || true)"
    p="$(G show "$P_BASE:$f" 2>/dev/null | grep -c '#\[cfg(test)\]' || true)"
    r="$(git -C "$REFREPO" show "$R_REF:$f" 2>/dev/null | grep -c '#\[cfg(test)\]' || true)"
    was=$(( ${p:-0} > ${r:-0} ? ${p:-0} : ${r:-0} ))
    [ "${now:-0}" -le "$was" ] || added="$added $f($p,$r->$now)"
done < <(cd "$ROOT" && git ls-files | grep -E '^[^/]+/src/.*\.rs$')
if ! git -C "$REFREPO" cat-file -e "$R_REF^{commit}" 2>/dev/null; then fail "P4-NO-INLINE-TEST $R_REF not readable in $REFREPO"
elif [ -z "$added" ]; then pass "P4-NO-INLINE-TEST no */src/ file holds more #[cfg(test)] than at $P_BASE or $R_REF"
else fail "P4-NO-INLINE-TEST #[cfg(test)] added (P,R->A):$added"; fi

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
