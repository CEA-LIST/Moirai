#!/usr/bin/env bash
# Reads a cargo test log on stdin; prints one line per test that passed:
# "<test binary> <source> <test name>", or "doc <crate> <test name>" for a doc test.
export LC_ALL=C
awk '
/^ *Running / { src = ($2 == "unittests") ? $3 : $2; bin = $NF; gsub(/[()]/, "", bin); n = split(bin, p, "/"); bin = p[n]; sub(/-[0-9a-f]+$/, "", bin); f = bin " " src }
/^ *Doc-tests / { f = "doc " $2 }
/^test .* \.\.\. ok$/ { sub(/^test /, ""); sub(/ \.\.\. ok$/, ""); print f, $0 }
' | sort -u
