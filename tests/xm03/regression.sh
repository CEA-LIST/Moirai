#!/usr/bin/env bash
# XM.03's regression (spec: cea-cdrt-knowledge/spec/items/XM.03.md): XM.02's
# tests/xm02/regression.sh ported, that is EC.11's moirai-interp/tests/ec11/regression.sh
# (R1 every moirai-interp test at default features plus builds, fmt and clippy lines;
# R2 EC.03c2c's node clusters; R3 the network targets by name), run unchanged but for
# two substitutions: its scratch folder .../EC.11 becomes .../XM.03/reg (nothing of
# EC.11's or XM.02's is touched), and the one target prefix a new line may carry,
# ec11_, becomes xm03_. About an hour.
#
#   tests/xm03/regression.sh <out> [<commit>] [<baseline out>]
#
# Without a baseline it writes <out>/names.txt only. With one it exits 1 when a
# baseline line is missing or changed or a new line names a target not starting
# with xm03_, 75 when /volatile is at 31 GB free.
set -uo pipefail
LANE=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${1:?the output folder}
COMMIT=${2:-HEAD}
BASE=${3:-}
REG=$HOME/.cache/cea-crdt-scratch/XM.03/reg
mkdir -p "$REG"
sed -e 's|cea-crdt-scratch/EC\.11|cea-crdt-scratch/XM.03/reg|g' -e 's|ec11_\[a-z0-9_\]\*|xm03_[a-z0-9_]*|' \
    "$LANE/moirai-interp/tests/ec11/regression.sh" >"$REG/regression.sh"
[ "$(grep -c 'XM.03/reg' "$REG/regression.sh")" -ge 1 ] && grep -q "xm03_\[a-z0-9_\]\*" "$REG/regression.sh" \
    || { echo "XM03 instrument: the substitutions did not apply"; exit 2; }
EC11_REPO=$LANE EC11_COMMIT=$COMMIT exec bash "$REG/regression.sh" "$OUT" ${BASE:+"$BASE"}
