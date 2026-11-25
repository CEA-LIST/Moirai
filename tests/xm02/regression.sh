#!/usr/bin/env bash
# XM.02's regression (spec: cea-cdrt-knowledge/spec/items/XM.02.md): EC.11's
# moirai-interp/tests/ec11/regression.sh (R1 EC.M2's in-process check, every
# moirai-interp test at default features; R2 EC.03c2c's node clusters; R3 the
# network targets by name), run unchanged but for two substitutions: its scratch
# folder .../EC.11 becomes .../XM.02/reg (nothing of EC.11's is touched), and
# the one target prefix a new line may carry, ec11_, becomes xm02_. About an hour.
#
#   tests/xm02/regression.sh <out> [<commit>] [<baseline out>]
#
# Without a baseline it writes <out>/names.txt only (the baseline run). With one
# it exits 1 when a baseline line is missing or changed or a new line names a
# target not starting with xm02_, 75 when /volatile is at 31 GB free.
set -uo pipefail
LANE=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${1:?the output folder}
COMMIT=${2:-HEAD}
BASE=${3:-}
REG=$HOME/.cache/cea-crdt-scratch/XM.02/reg
mkdir -p "$REG"
sed -e 's|cea-crdt-scratch/EC\.11|cea-crdt-scratch/XM.02/reg|g' -e 's|ec11_\[a-z0-9_\]\*|xm02_[a-z0-9_]*|' \
    "$LANE/moirai-interp/tests/ec11/regression.sh" >"$REG/regression.sh"
[ "$(grep -c 'XM.02/reg' "$REG/regression.sh")" -ge 1 ] && grep -q "xm02_\[a-z0-9_\]\*" "$REG/regression.sh" \
    || { echo "XM02 instrument: the substitutions did not apply"; exit 2; }
EC11_REPO=$LANE EC11_COMMIT=$COMMIT exec bash "$REG/regression.sh" "$OUT" ${BASE:+"$BASE"}
