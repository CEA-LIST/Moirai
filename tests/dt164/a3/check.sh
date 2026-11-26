#!/bin/bash
# DT.164a3's oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a3.md), piece P3 of
# the DT.164a port (vault spec/items/DT.164a-port-design.md, section 4): the
# governance crate's tests, gov-mint and gov-submit on this tree's API. From this
# worktree, every step once:
#   T1 T2  moirai-governance's lib and integration tests, default features and
#          --no-default-features; their names and outcomes must equal names.txt
#          (388715b's own runs of the same targets, prefixed default/lite);
#   X1     the only test-gated lines in moirai-governance/src outside the oracle
#          files are the registered ones (inline_lines.txt);
#   B1     gov-mint and gov-submit build as binaries, --offline --locked;
#   B2     tools/gov-mint and tools/gov-submit are 388715b's files, byte for byte;
#   W1     both are workspace members with their binary target;
#   C1     gov-mint's normal dependency closure holds no networking crate
#          (the static part of 388715b's tests/dt21/oracle.sh, G6);
#   L1     Cargo.lock: every package entry the base 7092539 has is kept, and every
#          entry it gains is one 388715b's Cargo.lock already has;
#   R1     (mode "all" only) DT.164a2's runner: S1..S5, G1, G2, E1 exit 0, the
#          S1..S5 names equal its names.txt, and G3's stub counts are unchanged.
# Exit 0 when all hold, 1 otherwise.
#
#   [DT164A3_SCRATCH=<dir>] tests/dt164/a3/check.sh [all|oracle]
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
MODE=${1:-all}
SCRATCH=${DT164A3_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/DT.164a3}
OUT=$SCRATCH/check
LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
R=388715b
BASE=7092539

P() { (cd "$REPO" && CARGO_TARGET_DIR=$SCRATCH/target CARGO_BUILD_JOBS=2 \
    flock -w 3000 "$LOCK" nice -n 10 cargo "$@"); }

# `<mode> <target> :: <name> <ok|FAILED|ignored>`, target the test file or `unittests`.
names_of() { # mode log
    awk -v m="$1" '/^ *Running /{t=$2; sub(/.*\//,"",t); next}
        /^test .* \.\.\. (ok|FAILED|ignored)/{n=$0; sub(/^test /,"",n); sub(/ \.\.\. .*/,"",n);
        s=$0; sub(/.* \.\.\. /,"",s); sub(/[, ].*/,"",s); print m" "t" :: "n" "s}' "$2"
}

rm -rf "$OUT" && mkdir -p "$OUT"
status=0
report() { # id code detail
    echo "$1 $([ "$2" = 0 ] && echo PASS || echo FAIL)${3:+ $3}"
    [ "$2" = 0 ] || status=1
}

T="test -j 2 --offline --locked --no-fail-fast -p moirai-governance --lib --tests"
P $T >"$OUT/T1.log" 2>&1; t1=$?
P $T --no-default-features >"$OUT/T2.log" 2>&1; t2=$?
{ names_of default "$OUT/T1.log"; names_of lite "$OUT/T2.log"; } | sort >"$OUT/names.txt"
if diff "$HERE/names.txt" "$OUT/names.txt" >"$OUT/names.diff"; then d=0; else d=1; fi
report T1 "$t1" "exit $t1"
report T2 "$t2" "exit $t2"
report NAMES "$d" "$(wc -l <"$OUT/names.txt") observed, $(wc -l <"$HERE/names.txt") registered; $(grep -c '^<' "$OUT/names.diff") registered lines missing or changed, $(grep -c '^>' "$OUT/names.diff") observed lines not registered"
[ "$d" = 0 ] || grep '^[<>]' "$OUT/names.diff" | head -60

(cd "$REPO" && grep -r -A2 -E 'cfg\((all\()?test' moirai-governance/src --exclude=tests.rs --exclude='*_test.rs' | grep -vx -- '--' | sort) >"$OUT/inline_lines.txt"
diff "$HERE/inline_lines.txt" "$OUT/inline_lines.txt" >"$OUT/inline.diff"; x=$?
report X1 "$x" "test-gated lines in moirai-governance/src outside oracle files"
[ "$x" = 0 ] || head -20 "$OUT/inline.diff"

P build -j 2 --offline --locked -p gov-mint -p gov-submit >"$OUT/B1.log" 2>&1; b1=$?
if [ "$b1" = 0 ] && [ -x "$SCRATCH/target/debug/gov-mint" ] && [ -x "$SCRATCH/target/debug/gov-submit" ]; then b1=0; else b1=1; fi
report B1 "$b1" "$(grep -m2 '^error' "$OUT/B1.log" | tr '\n' ' ')"

b2=0
git -C "$REPO" diff --quiet "$R" -- tools/gov-mint tools/gov-submit >/dev/null 2>&1 || b2=1
diff <(git -C "$REPO" ls-tree -r --name-only "$R" -- tools/gov-mint tools/gov-submit) \
     <(git -C "$REPO" ls-files --cached --others --exclude-standard -- tools/gov-mint tools/gov-submit | sort) >/dev/null 2>&1 || b2=1
report B2 "$b2" "tools/gov-mint and tools/gov-submit against $R"

(cd "$REPO" && cargo metadata --format-version 1 --no-deps --locked --offline) >"$OUT/metadata.json" 2>"$OUT/metadata.err"
python3 -I - "$OUT/metadata.json" >"$OUT/W1.txt" 2>&1 <<'PY'
import json, sys
m = json.load(open(sys.argv[1]))
members = set(m["workspace_members"])
ok = True
for name in ("gov-mint", "gov-submit"):
    pkgs = [p for p in m["packages"] if p["name"] == name]
    bins = [t for p in pkgs for t in p["targets"] if t["name"] == name and "bin" in t["kind"]]
    member = any(p["id"] in members for p in pkgs)
    print(name, "packages", len(pkgs), "bin", len(bins), "member", member)
    ok = ok and len(pkgs) == 1 and len(bins) == 1 and member
sys.exit(0 if ok else 1)
PY
w1=$?
report W1 "$w1" "$(tr '\n' ';' <"$OUT/W1.txt")"

(cd "$REPO" && cargo tree --locked --offline -p gov-mint -e normal --prefix none) >"$OUT/gov_mint_tree.txt" 2>&1; c1=$?
bad=$(grep -E '^(reqwest|tiny_http|hyper|tokio|ureq|curl|moirai-network|mio|socket2) ' "$OUT/gov_mint_tree.txt" | sort -u | tr '\n' ' ')
[ "$c1" = 0 ] && [ -s "$OUT/gov_mint_tree.txt" ] && [ -z "$bad" ] || c1=1
report C1 "$c1" "gov-mint's normal closure: $(sort -u "$OUT/gov_mint_tree.txt" | wc -l) crates${bad:+, networking: $bad}"

git -C "$REPO" show "$BASE:Cargo.lock" >"$OUT/base.lock" 2>/dev/null
git -C "$REPO" show "$R:Cargo.lock" >"$OUT/ref.lock" 2>/dev/null
python3 -I - "$OUT/base.lock" "$OUT/ref.lock" "$REPO/Cargo.lock" >"$OUT/L1.txt" 2>&1 <<'PY'
import sys, tomllib
def entries(path):
    return {(p["name"], p["version"], p.get("source", ""), p.get("checksum", "")) for p in tomllib.load(open(path, "rb"))["package"]}
base, ref, cand = (entries(p) for p in sys.argv[1:4])
lost, gained = sorted(base - cand), sorted(cand - base)
foreign = [e for e in gained if e not in ref]
print("lost", len(lost), [e[:2] for e in lost])
print("gained", len(gained), [e[:2] for e in gained])
print("gained not in 388715b's lock", len(foreign), [e[:2] for e in foreign])
sys.exit(0 if not lost and not foreign else 1)
PY
l1=$?
report L1 "$l1" "$(tr '\n' ';' <"$OUT/L1.txt")"

if [ "$MODE" = all ]; then
    DT164A2_SCRATCH="$SCRATCH/a2" bash "$REPO/tests/dt164/a2/check.sh" >"$OUT/R1.log" 2>&1
    r1=0
    for s in S1 S2 S3 S4 S5 G1 G2 E1; do grep -qx "$s exit 0" "$OUT/R1.log" || r1=1; done
    grep -qE '^names: [0-9]+ equal to names.txt$' "$OUT/R1.log" || r1=1
    grep -q 'moirai-protocol/src 8 (8 expected), moirai-governance/src 0;' "$OUT/R1.log" || r1=1
    report R1 "$r1" "$(grep -E '^(S[1-5]|G[123]|E1) exit|^names:' "$OUT/R1.log" | tr '\n' ';')"
fi

[ "$status" = 0 ] && echo "DT.164a3 PASS" || echo "DT.164a3 FAIL"
exit $status
