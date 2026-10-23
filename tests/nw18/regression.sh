#!/usr/bin/env bash
# NW.18, P1: Detune's regression on the TCP default, through an explicit target manifest
# (vault spec/items/NW.18.md, section P1). The nested Detune oracles are run in their `cases`
# modes and their regressions are run here instead, so that no wildcard reaches the Zenoh test
# files the merge imports: tests/dt14/oracle.sh's regression enumerates every
# moirai-interp/tests/*.rs (tests/dt14/oracle.sh:121-135@08b6791), and tests/dt16/oracle.sh's
# TypeScript e2e falls back to an old pinned model_node (tests/dt16/oracle.sh:148@08b6791).
#
#   tests/nw18/regression.sh run <out-dir>                 the regression, once; writes <out-dir>/summary.txt
#   tests/nw18/regression.sh compare <base-summary> <summary>   exit 0 iff the second newly fails nothing
#
# What `run` runs, in order, each once, MOIRAI_TRANSPORT unset:
#   B   model_node, gov-mint, gov-submit, verify-version; model_node pinned to $NW18_SCRATCH/bin
#   TS0 a frozen copy of json-editor-detune at NW18_TS_REV (git archive + its node_modules)
#   D16 tests/dt16/oracle.sh cases     (DT.16's builds, corpus, targets P, V, L and the TS verifier file)
#   D03 tests/dt03/oracle.sh cases     (DT.03's case)
#   D14 tests/dt14/oracle.sh cases     (DT.14's builds, S1 and cases)
#   D21 tests/dt21/oracle.sh           (in full: DT.21, then DT.20 -> DT.13 -> DT.18 -> DT.12b -> DT.12a -> DT.11, unit suites)
#   INT moirai-interp --features network: --lib and every target of p1-interp-targets.txt (the
#       targets of 08b6791 but DT.14's own, as DT.14's regression ran them), NW.02's n3 squeeze
#       skipped and run alone (reported, not judged, as DT.14 registers it), then --doc
#   CRDT cargo test -p moirai-crdt;  GOV cargo test -p moirai-governance
#   D53 tests/dt53/oracle.sh
#   TS  in the frozen copy: tsc -b, oxlint, npm test, npm run e2e with MOIRAI_E2E_NODE_BIN set to
#       the pinned model_node built here
#
# ED10_DESCRIPTOR and ED16A_DESCRIPTOR point at arachne-detune's examples (DT.15's A2), so the
# two ED tests read a pinned checkout, not ../arachne-model-plane, which moves with other lanes.
#
# Knobs: NW18_ROOT (tree, default the workspace holding this script), NW18_TS_SRC (default
# ../json-editor-detune), NW18_TS_REV (default dfaff95), NW18_ARACHNE (default ../arachne-detune),
# NW18_SCRATCH (default /volatile/home/vp242103/.cache/cea-crdt-scratch/NW.18).
# The whole run holds the shared cargo lock (it re-executes itself under flock).
set -uo pipefail
export LC_ALL=C

LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MODE="${1:-}"

summary_of() { # file -> normalized lines
    grep -E '^(TEST|VERDICT|TS|TSFAIL) ' "$1" | sort -u
}

if [ "$MODE" = compare ]; then
    base="${2:?base summary}" run="${3:?run summary}"
    [ -f "$base" ] && [ -f "$run" ] || { echo "P1 COMPARE: missing file"; exit 2; }
    new=0
    # A test ok in the base that is FAILED or absent in the run.
    while read -r _ key st; do
        [ "$st" = ok ] || continue
        got="$(grep -F "TEST $key " "$run" | awk '{print $3}' | head -1)"
        if [ "$got" != ok ] && [ "$got" != ignored ]; then
            echo "NEW FAILURE test $key: base ok, run ${got:-absent}"; new=$((new + 1))
        fi
    done < <(grep '^TEST ' "$base")
    # A nested oracle or step whose verdict was PASS in the base and is not PASS in the run.
    while read -r _ name st _rest; do
        [ "$st" = PASS ] || continue
        got="$(grep -E "^VERDICT $name " "$run" | awk '{print $3}' | head -1)"
        if [ "$got" != PASS ]; then
            echo "NEW FAILURE verdict $name: base PASS, run ${got:-absent}: $(grep -E "^VERDICT $name " "$run" | cut -c1-300)"
            new=$((new + 1))
        fi
    done < <(grep '^VERDICT ' "$base")
    # A TypeScript test failing in the run that did not fail in the base.
    while read -r line; do
        grep -qxF "$line" "$base" || { echo "NEW FAILURE ${line}"; new=$((new + 1)); }
    done < <(grep '^TSFAIL ' "$run")
    echo "P1 COMPARE: $new newly failing (base $(grep -c '^TEST ' "$base") tests, run $(grep -c '^TEST ' "$run") tests)"
    [ "$new" -eq 0 ]
    exit $?
fi

[ "$MODE" = run ] || { echo "usage: $0 run <out-dir> | compare <base> <run>"; exit 2; }
OUT="${2:?out-dir}"
if [ "${NW18_LOCKED:-}" != 1 ]; then
    NW18_LOCKED=1 exec flock "$LOCK" "$0" "$@"
fi
for v in MOIRAI_TRANSPORT ZENOH_ROUTER ZENOH_MODE ZENOH_CONFIG ZENOH_SCOUTING ZENOH_REGION MOIRAI_E2E_NODE_BIN MOIRAI_E2E_INTERP_NODE_BIN; do
    if [ -n "${!v+x}" ]; then echo "P1 REFUSED: $v is set in the caller's environment"; exit 2; fi
done

ROOT="${NW18_ROOT:-$(cd "$HERE/../.." && pwd)}"
REPOS="$(cd "$ROOT/.." && pwd)"
TS_SRC="${NW18_TS_SRC:-$REPOS/json-editor-detune}"
TS_REV="${NW18_TS_REV:-dfaff95}"
ARACHNE="${NW18_ARACHNE:-$REPOS/arachne-detune}"
S="${NW18_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/NW.18}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
MANIFEST="$HERE/p1-interp-targets.txt"
QUARANTINED=nw02_n3_clusters_come_up_on_their_own_ports_while_a_neighbour_holds_the_rest
export CARGO_BUILD_JOBS=2 TMPDIR="$S/tmp" DT53_HOLDS_CARGO_LOCK=1
export ED10_DESCRIPTOR="$ARACHNE/examples/umlclass.metamodel.json"
export ED16A_DESCRIPTOR="$ARACHNE/examples/notation.metamodel.json"
CARGO=(nice -n 10 cargo)
mkdir -p "$OUT" "$S/tmp" "$S/bin"
SUM="$OUT/summary.txt"
: > "$SUM"
# NW18_P1_STEPS selects steps (a rerun of some of them); P1 itself runs every step.
STEPS=" ${NW18_P1_STEPS:-B TS0 D16 D03 D14 D21 INT CRDT GOV D53 TS} "
want() { case "$STEPS" in *" $1 "*) return 0 ;; *) return 1 ;; esac; }
log() { printf '%s %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$OUT/driver.txt"; }
verdict() { printf 'VERDICT %s %s %s\n' "$1" "$2" "$3" >> "$SUM"; log "VERDICT $1 $2 $3"; }

parse_tests() { # log-label < log
    awk -v label="$1" '
      /^ *Running / { src = $2; if (src == "unittests") src = $3; next }
      /^ *Doc-tests / { src = "doc:" $2; next }
      /^test .* \.\.\. (ok|FAILED|ignored)/ {
        name = $0; sub(/^test /, "", name); sub(/ \.\.\. .*/, "", name); gsub(/ /, "_", name)
        st = $0; sub(/.* \.\.\. /, "", st); sub(/[, ].*/, "", st)
        print "TEST " label "|" src "::" name " " st
      }'
}

HEAD="$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || echo none)"
SHORT="${HEAD:0:7}"
log "NW.18 P1 driver: tree $ROOT at $HEAD ($(git -C "$ROOT" status --porcelain | wc -l) changed paths), TS $TS_SRC at $TS_REV, arachne $(git -C "$ARACHNE" rev-parse HEAD 2>/dev/null)"
printf 'HEAD %s\nTS_REV %s\nARACHNE %s\n' "$HEAD" "$(git -C "$TS_SRC" rev-parse "$TS_REV" 2>/dev/null)" "$(git -C "$ARACHNE" rev-parse HEAD 2>/dev/null)" > "$OUT/heads.txt"

# ---------------------------------------------------------------- B
b_ok=PASS
(cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked -p moirai-interp --features network --example model_node) > "$OUT/b-model_node.log" 2>&1 || b_ok=FAIL
(cd "$ROOT" && "${CARGO[@]}" build -j 2 --locked --bin gov-mint --bin gov-submit --bin verify-version) > "$OUT/b-tools.log" 2>&1 || b_ok=FAIL
PIN="$S/bin/model_node-p1-$SHORT"
if [ "$b_ok" = PASS ] && cp "$TARGET/debug/examples/model_node" "$PIN"; then
    verdict B PASS "model_node pinned at $PIN sha256 $(sha256sum "$PIN" | cut -c1-64)"
else
    verdict B FAIL "$(grep -m3 '^error' "$OUT"/b-*.log | tr '\n' ' ' | head -c 400)"
fi

# ---------------------------------------------------------------- TS0: the frozen copy
# A clone, not an archive: DT.02's tests and tools read the checkout's own HEAD. Cloned from the
# sibling (read only), checked out detached at the registered revision, its node_modules copied.
# At repos/json-editor-detune under the scratch directory, beside a link to the vault, so that the
# paths the suite derives from its own checkout (../../cea-cdrt-knowledge) resolve as they do for
# the sibling checkout.
TSCOPY="$S/repos/json-editor-detune"
VAULT_LINK="$S/cea-cdrt-knowledge"
[ -L "$VAULT_LINK" ] || ln -sfn "$(cd "$REPOS/../cea-cdrt-knowledge" && pwd)" "$VAULT_LINK"
if [ "$(git -C "$TSCOPY" rev-parse HEAD 2>/dev/null)" != "$(git -C "$TS_SRC" rev-parse "$TS_REV")" ] || [ ! -d "$TSCOPY/node_modules" ]; then
    rm -rf "$TSCOPY" \
        && git clone --quiet --no-hardlinks --no-checkout "$TS_SRC" "$TSCOPY" \
        && git -C "$TSCOPY" checkout --quiet --detach "$TS_REV" \
        && cp -a "$TS_SRC/node_modules" "$TSCOPY/node_modules"
fi
if [ -f "$TSCOPY/package.json" ] && [ -d "$TSCOPY/node_modules" ] && [ "$(git -C "$TSCOPY" rev-parse HEAD)" = "$(git -C "$TS_SRC" rev-parse "$TS_REV")" ] \
   && [ -z "$(git -C "$TSCOPY" status --porcelain --untracked-files=no)" ]; then
    verdict TS0 PASS "frozen clone $TSCOPY at $TS_REV, clean"
else verdict TS0 FAIL "no clean frozen clone at $TSCOPY"; fi

nested() { # name script mode env...
    local name=$1 script=$2 mode=$3 out line rc
    shift 3
    out="$OUT/$name.out"
    (cd "$ROOT" && env "$@" "$ROOT/$script" $mode) > "$out" 2>&1
    rc=$?
    line="$(tail -1 "$out")"
    case "$line" in *"ORACLE: PASS"*) verdict "$name" PASS "$line" ;; *) verdict "$name" FAIL "exit $rc: $line" ;; esac
    grep -E '^FAIL ' "$out" | sed "s/^/  [$name] /" | head -20 | tee -a "$OUT/driver.txt" >/dev/null
}

# ---------------------------------------------------------------- the nested Detune oracles
want D16 && nested D16 tests/dt16/oracle.sh cases DT16_ROOT="$ROOT" DT16_TS_REPO="$TSCOPY" DT16_LOGDIR="$OUT/dt16" DT16_SCRATCH="$S/tmp/p1-dt16"
want D03 && nested D03 tests/dt03/oracle.sh cases DT03_ROOT="$ROOT" DT03_LOGDIR="$OUT/dt03" DT03_SCRATCH="$S/tmp/p1-dt03"
want D14 && nested D14 tests/dt14/oracle.sh cases DT14_ROOT="$ROOT" DT14_LOGDIR="$OUT/dt14" DT14_SCRATCH="$S/tmp/p1-dt14"
want D21 && nested D21 tests/dt21/oracle.sh "" DT21_ROOT="$ROOT" DT21_LOGDIR="$OUT/dt21" DT21_SCRATCH="$S/tmp/p1-dt21"

# ---------------------------------------------------------------- INT: the manifest, not a wildcard
if want INT; then
targets=()
while read -r t; do [ -n "$t" ] && targets+=(--test "$t"); done < "$MANIFEST"
missing="$(while read -r t; do [ -f "$ROOT/moirai-interp/tests/$t.rs" ] || echo "$t"; done < "$MANIFEST")"
log="$OUT/interp_network.log"
(cd "$ROOT" && export MOIRAI_E2E_INTERP_NODE_BIN="$PIN"
 "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network --no-fail-fast --lib "${targets[@]}" -- --skip "$QUARANTINED"
 "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network --doc) > "$log" 2>&1
p="$(grep -E '^test result' "$log" | awk '{s += $4} END {print s + 0}')"
f="$(grep -E '^test result' "$log" | awk '{s += $6} END {print s + 0}')"
if [ -z "$missing" ] && grep -q '^test result' "$log" && [ "$f" = 0 ] && ! grep -q 'error: could not compile' "$log" && ! grep -q 'E2E-SKIP' "$log"; then
    verdict INT PASS "moirai-interp --features network, the lib and $(( ${#targets[@]} / 2 )) manifest targets, $p passed, 0 failed, no E2E-SKIP"
else verdict INT FAIL "$p passed, $f failed; missing targets [$missing]; $(grep -m3 -E '^error|FAILED|E2E-SKIP' "$log" | tr '\n' ' ' | head -c 300)"; fi
(cd "$ROOT" && MOIRAI_E2E_INTERP_NODE_BIN="$PIN" "${CARGO[@]}" test -j 2 --locked -p moirai-interp --features network \
    --test nw02_loopback_ports -- --exact "$QUARANTINED") > "$OUT/quarantined.log" 2>&1
log "REPORT quarantined $QUARANTINED: $(grep -E '^test result|set-up' "$OUT/quarantined.log" | head -2 | tr '\n' ' ' | head -c 300)"
fi

unit() { # name, cargo args...
    local name=$1 lg p f
    shift
    lg="$OUT/$name.log"
    (cd "$ROOT" && "${CARGO[@]}" "$@") > "$lg" 2>&1
    p="$(grep -E '^test result' "$lg" | awk '{s += $4} END {print s + 0}')"
    f="$(grep -E '^test result' "$lg" | awk '{s += $6} END {print s + 0}')"
    if grep -q '^test result' "$lg" && [ "$f" = 0 ] && ! grep -q 'error: could not compile' "$lg"; then verdict "$name" PASS "$p passed, 0 failed"
    else verdict "$name" FAIL "$p passed, $f failed; $(grep -m3 -E '^error|FAILED' "$lg" | tr '\n' ' ' | head -c 300)"; fi
}
want CRDT && unit CRDT test -j 2 --locked -p moirai-crdt --no-fail-fast
want GOV && unit GOV test -j 2 --locked -p moirai-governance --no-fail-fast
want D53 && nested D53 tests/dt53/oracle.sh "" DT53_ROOT="$ROOT" DT53_LOGDIR="$OUT/dt53" MOIRAI_E2E_INTERP_NODE_BIN="$PIN"

# ---------------------------------------------------------------- TS, in the frozen copy
ts_step() { # name, command...
    local name=$1 lg p f
    shift
    lg="$OUT/ts-$name.log"
    (cd "$TSCOPY" && "$@") > "$lg" 2>&1
    local rc=$?
    p="$(grep -E '^\s+Tests\s' "$lg" | grep -oE '[0-9]+ passed' | grep -oE '[0-9]+' | head -1)"
    f="$(grep -E '^\s+Tests\s' "$lg" | grep -oE '[0-9]+ failed' | grep -oE '[0-9]+' | head -1)"
    printf 'TS %s exit=%s passed=%s failed=%s\n' "$name" "$rc" "${p:-0}" "${f:-0}" >> "$SUM"
    # Every failing test vitest names (verbose: a line with ×; default: FAIL file > name).
    grep -E '^\s+(×|✗) |^ FAIL ' "$lg" | sed -E 's/^\s+//; s/ [0-9]+ms$//; s/ +/ /g' | sort -u \
        | while read -r t; do printf 'TSFAIL %s %s\n' "$name" "$t"; done >> "$SUM"
    if [ "$rc" -eq 0 ]; then verdict "TS-$name" PASS "exit 0 ${p:+($p passed)}"; else verdict "TS-$name" FAIL "exit $rc, ${p:-0} passed, ${f:-?} failed"; fi
}
# The two live replicas the editor's e2e files read (MOIRAI_LIVE_NODES): two processes of the
# pinned model_node on loopback, ungoverned, serving arachne-detune's descriptors as the stack's
# replicas serve /metamodels, peers of each other, MOIRAI_TRANSPORT unset. Started here, not the
# docker stack, and stopped after the suite.
live_pair() { # -> sets LIVE_NODES and LIVE_PIDS
    local d="$OUT/live" n
    rm -rf "$d"; mkdir -p "$d"
    LIVE_PIDS=()
    for n in alice bob; do
        env -u MOIRAI_TRANSPORT REPLICA_ID="$n" LISTEN_PORT=0 HTTP_PORT=0 HTTP_BIND_ADDR=127.0.0.1 \
            PORTS_FILE="$d/$n.ports.json" PEERS_FILE="$d/$n.peers" LOG_ID=1a7e9be511a7e9be511a7e9be511a7e9 \
            METAMODEL_DIR="$ARACHNE/examples" "$PIN" > "$d/$n.log" 2>&1 &
        LIVE_PIDS+=($!)
    done
    local i port
    declare -A L H
    for i in $(seq 1 300); do
        [ -f "$d/alice.ports.json" ] && [ -f "$d/bob.ports.json" ] && break
        sleep 0.1
    done
    for n in alice bob; do
        L[$n]="$(jq -r .listen_port "$d/$n.ports.json" 2>/dev/null)"; H[$n]="$(jq -r .http_port "$d/$n.ports.json" 2>/dev/null)"
    done
    printf 'bob:127.0.0.1:%s' "${L[bob]}" > "$d/alice.peers"
    printf 'alice:127.0.0.1:%s' "${L[alice]}" > "$d/bob.peers"
    LIVE_NODES="http://127.0.0.1:${H[alice]},http://127.0.0.1:${H[bob]}"
    for i in $(seq 1 300); do
        curl -fsS --max-time 2 "http://127.0.0.1:${H[alice]}/api/health" >/dev/null 2>&1 \
            && curl -fsS --max-time 2 "http://127.0.0.1:${H[bob]}/api/health" >/dev/null 2>&1 && break
        sleep 0.1
    done
    log "live pair: $LIVE_NODES (pids ${LIVE_PIDS[*]})"
}
if want TS; then
ts_step tsc npx tsc -b
ts_step oxlint npx oxlint
ts_step unit npm test
live_pair
ts_step e2e env MOIRAI_E2E_NODE_BIN="$PIN" MOIRAI_LIVE_NODES="$LIVE_NODES" npm run e2e
kill "${LIVE_PIDS[@]}" 2>/dev/null; wait "${LIVE_PIDS[@]}" 2>/dev/null
fi

# ---------------------------------------------------------------- the per-test list
while IFS= read -r -d '' lg; do
    rel="${lg#$OUT/}"
    parse_tests "$rel" < "$lg" >> "$SUM"
done < <(find "$OUT" -name '*.log' -type f -not -name 'ts-*' -print0 | sort -z)
sort -u -o "$SUM" "$SUM"
git -C "$ROOT" status --porcelain > "$OUT/status-after.txt"
log "summary: $(grep -c '^TEST ' "$SUM") tests ($(grep -c '^TEST .* ok$' "$SUM") ok, $(grep -c '^TEST .* FAILED$' "$SUM") FAILED, $(grep -c '^TEST .* ignored$' "$SUM") ignored); verdicts: $(grep '^VERDICT ' "$SUM" | awk '{printf "%s=%s ", $2, $3}')"
fails="$(grep -c '^VERDICT [^ ]* FAIL' "$SUM")"
echo "NW.18 P1 RUN: $fails failing steps; summary $SUM"
[ "$fails" -eq 0 ]
