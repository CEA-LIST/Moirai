#!/usr/bin/env bash
# XM.02's gate (spec: cea-cdrt-knowledge/spec/items/XM.02.md), every step once:
#   G1 the fixtures under moirai-interp/tests/fixtures/xm02 match their SHA256SUMS;
#   G2 the oracle, cargo test -p moirai-interp --test xm02_read_xmi: 6 passed, 0 failed;
#   G3 Cargo.lock against <spec commit>: no package removed or changed but moirai-interp,
#      and the only package added, if any, is quick-xml 0.42.0;
#   G4 rustfmt --check (edition 2024) on every changed .rs file;
#   G5 cargo clippy -p moirai-interp --lib: no warning located in a changed file;
#   G6 the change set since <spec commit> (commits and worktree) lies in moirai-interp/src/xmi.rs,
#      moirai-interp/src/lib.rs, moirai-interp/Cargo.toml and Cargo.lock;
#   G7 tests/xm02/regression.sh at HEAD against the baseline run (about an hour).
# One line per step, then "XM02 GATE: PASS" (exit 0) or "XM02 GATE: FAIL" (exit 1); 75 for disk.
#
#   tests/xm02/gate.sh <out> <spec commit> [<baseline out>]
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
LANE=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${1:?the output folder}
SPEC=${2:?the spec commit}
SCR=$HOME/.cache/cea-crdt-scratch
BASE=${3:-$SCR/XM.02/base}
# The regression's own target, so that G2 and G5 reuse its builds (the disk is short).
export CARGO_TARGET_DIR=$SCR/XM.02/reg/target
cargo_() { (cd "$LANE" && flock "$SCR/cargo.lock" nice -n 10 cargo "$@"); }
fail=0
step() { echo "$1 $2"; [ "$2" = ok ] || fail=1; }
mkdir -p "$OUT"
[ "$(df --output=avail -BG /volatile | tail -1 | tr -dc 0-9)" -gt 31 ] || { echo "DISK: 31 GB or less free"; exit 75; }

(cd "$LANE/moirai-interp/tests/fixtures/xm02" && sha256sum -c --quiet SHA256SUMS) >"$OUT/G1.log" 2>&1
[ $? = 0 ] && step G1 ok || step G1 FAIL

cargo_ test -j 2 --offline -p moirai-interp --test xm02_read_xmi >"$OUT/G2.log" 2>&1
grep -q '^test result: ok. 6 passed; 0 failed' "$OUT/G2.log" && step G2 ok || step G2 FAIL

changed=$( (git -C "$LANE" diff --name-only "$SPEC"..HEAD; git -C "$LANE" status --porcelain | cut -c4-) | sort -u)
printf '%s\n' "$changed" >"$OUT/changed.txt"

git -C "$LANE" show "$SPEC:Cargo.lock" >"$OUT/Cargo.lock.spec"
python3 -I - "$OUT/Cargo.lock.spec" "$LANE/Cargo.lock" >"$OUT/G3.log" 2>&1 <<'EOF'
import sys
def packages(path):
    out = {}
    for block in open(path).read().split("[[package]]")[1:]:
        fields = dict(l.split(" = ", 1) for l in block.strip().splitlines() if " = " in l)
        out[(fields["name"].strip('"'), fields["version"].strip('"'))] = block
    return out
before, after = packages(sys.argv[1]), packages(sys.argv[2])
added = sorted(set(after) - set(before))
removed = sorted(set(before) - set(after))
changed = sorted(k for k in set(before) & set(after) if before[k] != after[k] and k[0] != "moirai-interp")
print("added", added, "removed", removed, "changed", changed)
sys.exit(0 if set(added) <= {("quick-xml", "0.42.0")} and not removed and not changed else 1)
EOF
[ $? = 0 ] && step G3 ok || step G3 FAIL

rs=$(printf '%s\n' "$changed" | grep '\.rs$')
if [ -n "$rs" ]; then (cd "$LANE" && rustfmt --edition 2024 --check $rs) >"$OUT/G4.log" 2>&1; else true; fi
[ $? = 0 ] && step G4 ok || step G4 FAIL

cargo_ clippy -j 2 --offline -p moirai-interp --lib >"$OUT/G5.log" 2>&1
clippy_rc=$?
hits=0
for f in $rs; do grep -q -- "--> $f:" "$OUT/G5.log" && hits=1; done
[ $clippy_rc = 0 ] && [ $hits = 0 ] && step G5 ok || step G5 FAIL

printf '%s\n' "$changed" | grep . | grep -vxE 'moirai-interp/src/xmi\.rs|moirai-interp/src/lib\.rs|moirai-interp/Cargo\.toml|Cargo\.lock' >"$OUT/G6.log"
[ -s "$OUT/G6.log" ] && step G6 FAIL || step G6 ok

"$LANE/tests/xm02/regression.sh" "$OUT/G7" HEAD "$BASE" >"$OUT/G7.log" 2>&1
rc=$?
[ $rc = 75 ] && { cat "$OUT/G7.log"; echo "DISK: stopped in G7"; exit 75; }
[ $rc = 0 ] && step G7 ok || step G7 FAIL

[ $fail = 0 ] && { echo "XM02 GATE: PASS"; exit 0; }
echo "XM02 GATE: FAIL"
exit 1
