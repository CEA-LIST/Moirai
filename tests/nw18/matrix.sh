#!/usr/bin/env bash
# NW.18, P3 and P3b: the registered Detune network scenarios on TCP and on Zenoh, and the
# governance checks on both (vault spec/items/NW.18.md, sections P3 and P3b, the matrix of
# section 5.5).
#
#   tests/nw18/matrix.sh <out-dir> [rows...]      rows: bridge tcp zenoh p3b (default: all, in that order)
#
# bridge  nw18_bridge_controls_l3: the frame bridge's own controls, on ungoverned nodes. If it
#         fails, every row through the bridge is inconclusive, never a product result.
# tcp     the TCP rows, MOIRAI_TRANSPORT unset: the registered tests unchanged (dt03_frontier_l3,
#         dt16_capture_l3, dt14_governed_nodes_l3's three cases, dt53_seed_l2,
#         dt13_model_node_discovery_l2), then NW.18's copies on TCP (nw18_tcp_dt03_l3,
#         nw18_tcp_dt16_l3, nw18_tcp_transfer_l3, nw18_tcp_dt53_l2): instrument controls, each
#         passing where its original passes.
# zenoh   the Zenoh rows: nw18_zenoh_dt03_l3 and nw18_zenoh_dt16_l3 through the bridge;
#         dt14_governed_nodes_l3's GOV and UNGOV cases unchanged under MOIRAI_TRANSPORT=zenoh, every
#         process they start (the stranger included) witnessed by nw18_witness_watch;
#         nw18_zenoh_transfer_l3 with the raw Zenoh donor; nw18_zenoh_dt53_l2. dt13 is N/A
#         (it needs the bootnode, which a node on Zenoh refuses) and is counted.
# p3b     nw18_tcp_gov_l3 (the controls) and nw18_zenoh_gov_l3.
#
# Each target runs once, one test thread, --nocapture. A row with a HARNESS ERROR, an INSTRUMENT
# line that failed or an E2E-SKIP is inconclusive, never a pass. Builds first, under the shared cargo lock;
# no router process starts before nw16b_router_config_l1 passes. Writes <out-dir>/matrix.txt
# (one line per row) and <out-dir>/summary.txt; exit 0 only when every row is as registered.
set -uo pipefail
export LC_ALL=C

LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${NW18_ROOT:-$(cd "$HERE/../.." && pwd)}"
REPOS=/volatile/home/vp242103/Documents/Projects/cea-crdt/repos
OUT="${1:?out dir}"; shift
ROWS=("$@"); [ "${#ROWS[@]}" -gt 0 ] || ROWS=(bridge tcp zenoh p3b)
S="${NW18_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/NW.18}"
TS="${NW18_TS_COPY:-$S/repos/json-editor-detune}"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
export CARGO_BUILD_JOBS=2 TMPDIR="${TMPDIR:-$S/tmp}"
for v in MOIRAI_TRANSPORT ZENOH_ROUTER ZENOH_MODE ZENOH_CONFIG ZENOH_SCOUTING ZENOH_REGION MOIRAI_E2E_INTERP_NODE_BIN MOIRAI_E2E_ROUTER_BIN; do
    if [ -n "${!v+x}" ]; then echo "MATRIX REFUSED: $v is set in the caller's environment"; exit 2; fi
done
mkdir -p "$OUT" "$TMPDIR"
SUM="$OUT/summary.txt"; MAT="$OUT/matrix.txt"
: > "$SUM"; : > "$MAT"
C=(flock "$LOCK" nice -n 10 cargo)
log() { printf '%s %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$OUT/driver.txt"; }

# DT.16's capture runs the TypeScript verifier from a frozen clone of json-editor-detune (the
# P1 driver's, created here the same way when absent).
TS_SRC="$REPOS/json-editor-detune"; TS_REV=dfaff95bbe5863615632ed975dcf392ef5ff65bd
if [ "$(git -C "$TS" rev-parse HEAD 2>/dev/null)" != "$TS_REV" ] || [ ! -d "$TS/node_modules" ]; then
    rm -rf "$TS" && mkdir -p "$(dirname "$TS")" \
        && git clone --quiet --no-hardlinks --no-checkout "$TS_SRC" "$TS" \
        && git -C "$TS" checkout --quiet --detach "$TS_REV" \
        && cp -a "$TS_SRC/node_modules" "$TS/node_modules"
    [ -L "$S/cea-cdrt-knowledge" ] || ln -sfn "$(cd "$REPOS/../cea-cdrt-knowledge" && pwd)" "$S/cea-cdrt-knowledge"
fi

# ------------------------------------------------------------------ builds
b() { local n=$1; shift; (cd "$ROOT" && "${C[@]}" "$@") > "$OUT/build-$n.log" 2>&1 || { log "BUILD $n FAILED: $(grep -m3 '^error' "$OUT/build-$n.log" | tr '\n' ' ' | head -c 300)"; return 1; }; }
b model_node build -j 2 --locked -p moirai-interp --features network --example model_node
b tools build -j 2 --locked --bin gov-mint --bin gov-submit --bin verify-version
HAVE_ROUTER=0
if b router build -j 2 --locked -p moirai-router; then
    if (cd "$ROOT" && "${C[@]}" test -j 2 --locked -p moirai-router --test nw16b_router_config_l1) > "$OUT/router-config.log" 2>&1; then
        HAVE_ROUTER=1; log "nw16b_router_config_l1 passed: routers may start"
    else log "nw16b_router_config_l1 FAILED: no router starts"; fi
fi
PIN="$S/bin/model_node-matrix-$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo tree)"
cp "$TARGET/debug/examples/model_node" "$PIN" 2>/dev/null
log "model_node pinned at $PIN sha256 $(sha256sum "$PIN" 2>/dev/null | cut -c1-64)"
ENV_COMMON=(MOIRAI_E2E_INTERP_NODE_BIN="$PIN" DT14_GOV_MINT="$TARGET/debug/gov-mint" DT14_GOV_SUBMIT="$TARGET/debug/gov-submit"
    DT16_VERIFY_BIN="$TARGET/debug/verify-version" DT16_TS_REPO="$TS" MOIRAI_E2E_ROUTER_BIN="$TARGET/debug/moirai-router")

# run <row-label> <target> [test filter args...] -- [env...]
run() {
    local label=$1 target=$2; shift 2
    local args=() envs=() sep=0
    for a in "$@"; do if [ "$a" = -- ]; then sep=1; continue; fi; if [ $sep = 0 ]; then args+=("$a"); else envs+=("$a"); fi; done
    local lg="$OUT/$label.log" scratch="$OUT/scratch/$label"
    mkdir -p "$scratch" "$OUT/evidence/$label"
    (cd "$ROOT" && env "${ENV_COMMON[@]}" DT14_SCRATCH="$scratch" DT16_EVIDENCE="$OUT/evidence/$label" "${envs[@]}" \
        "${C[@]}" test -j 2 --locked -p moirai-interp --features network --test "$target" --no-fail-fast \
        -- --test-threads=1 --nocapture "${args[@]}") > "$lg" 2>&1
    local rc=$?
    awk -v label="$label" '/^test .* \.\.\. (ok|FAILED|ignored)/ { n=$0; sub(/^test /,"",n); sub(/ \.\.\. .*/,"",n); st=$0; sub(/.* \.\.\. /,"",st); sub(/[, ].*/,"",st); print "TEST " label "|" n " " st }' "$lg" >> "$SUM"
    local checks pass_ fail_ harness instr
    # The status is the second or third word after CHECK (`CHECK <id> PASS`, `CHECK <case> <id> PASS`).
    read -r checks pass_ fail_ < <(awk '{
        for (i = 1; i <= NF; i++) if ($i == "CHECK") {
          st = ($(i+2) == "PASS" || $(i+2) == "FAIL") ? $(i+2) : $(i+3)
          if (st == "PASS") { p++; n++ } else if (st == "FAIL") { f++; n++ }
          break
        }
      } END { print n + 0, p + 0, f + 0 }' "$lg")
    harness="$(grep -cE 'HARNESS ERROR' "$lg")"; instr="$(grep -cE ' INSTRUMENT [^ ]+ FAIL|E2E-SKIP' "$lg")"
    local result="exit=$rc checks=$checks pass=$pass_ fail=$fail_ harness=$harness instrument_fail=$instr $(grep -E '^test result' "$lg" | tail -1 | cut -c1-80)"
    printf 'ROW %s %s\n' "$label" "$result" >> "$SUM"
    log "ROW $label $result"
    return $rc
}

classify() { # label -> pass|fail|inconclusive
    local line field
    line="$(grep -E "^ROW $1 " "$SUM" | tail -1)"
    [ -n "$line" ] || { echo "not-run"; return; }
    field() { printf '%s' "$line" | grep -oE "(^| )$1=[0-9]+" | head -1 | cut -d= -f2; }
    if [ "$(field harness)" != 0 ] || [ "$(field instrument_fail)" != 0 ]; then echo inconclusive
    elif [ "$(field exit)" = 0 ] && [ "$(field checks)" -gt 0 ] && [ "$(field fail)" = 0 ]; then echo pass
    else echo fail; fi
}

BRIDGE_OK=0
for row in "${ROWS[@]}"; do case "$row" in
bridge)
    if [ "$HAVE_ROUTER" = 1 ]; then
        run BRIDGE nw18_bridge_controls_l3 && BRIDGE_OK=1
    else log "ROW BRIDGE not run: no router"; fi
    printf 'MATRIX bridge-controls %s\n' "$([ $BRIDGE_OK = 1 ] && echo pass || echo fail)" >> "$MAT"
    ;;
tcp)
    run TCP-DT03 dt03_frontier_l3
    run TCP-DT16 dt16_capture_l3
    run TCP-DT14 dt14_governed_nodes_l3
    run TCP-DT53 dt53_seed_l2
    run TCP-DT13 dt13_model_node_discovery_l2
    run TWIN-DT03 nw18_tcp_dt03_l3
    run TWIN-DT16 nw18_tcp_dt16_l3
    run TWIN-TRANSFER nw18_tcp_transfer_l3
    run TWIN-DT53 nw18_tcp_dt53_l2
    for r in TCP-DT03 TCP-DT16 TCP-DT14 TCP-DT53 TCP-DT13 TWIN-DT03 TWIN-DT16 TWIN-TRANSFER TWIN-DT53; do
        printf 'MATRIX %s %s\n' "$r" "$(classify "$r")" >> "$MAT"
    done
    ;;
zenoh)
    if [ "$HAVE_ROUTER" = 1 ]; then
        run ZENOH-DT03 nw18_zenoh_dt03_l3
        run ZENOH-DT16 nw18_zenoh_dt16_l3
    fi
    # DT.14's GOV and UNGOV, unchanged, under MOIRAI_TRANSPORT=zenoh; the watcher witnesses every
    # process they start from the ports files under their scratch directory.
    wscr="$OUT/scratch/ZENOH-DT14"; mkdir -p "$wscr"
    wbin="$( (cd "$ROOT" && "${C[@]}" test -j 2 --locked -p moirai-interp --features network --test nw18_witness_watch --no-run --message-format=json 2>/dev/null) \
        | python3 -I -c 'import json,sys
last=""
for l in sys.stdin:
    try: m=json.loads(l)
    except Exception: continue
    if m.get("reason")=="compiler-artifact" and m.get("executable") and m["target"]["name"]=="nw18_witness_watch": last=m["executable"]
print(last)')"
    rm -f "$OUT/watch.stop" "$OUT/watch.txt"
    if [ -n "$wbin" ]; then
        NW18_WATCH_DIR="$wscr" NW18_WATCH_OUT="$OUT/watch.txt" NW18_WATCH_STOP="$OUT/watch.stop" \
            "$wbin" --ignored --exact watch --nocapture > "$OUT/watch.log" 2>&1 &
        wpid=$!
    else wpid=""; log "no witness watcher built"; fi
    (cd "$ROOT" && env "${ENV_COMMON[@]}" MOIRAI_TRANSPORT=zenoh DT14_SCRATCH="$wscr" \
        "${C[@]}" test -j 2 --locked -p moirai-interp --features network --test dt14_governed_nodes_l3 --no-fail-fast \
        -- --test-threads=1 --nocapture dt14_governed_five_nodes dt14_ungoverned_five_nodes) > "$OUT/ZENOH-DT14.log" 2>&1
    rc=$?
    sleep 2; touch "$OUT/watch.stop"; [ -n "$wpid" ] && wait "$wpid"
    awk '/^test .* \.\.\. (ok|FAILED|ignored)/ { n=$0; sub(/^test /,"",n); sub(/ \.\.\. .*/,"",n); st=$0; sub(/.* \.\.\. /,"",st); sub(/[, ].*/,"",st); print "TEST ZENOH-DT14|" n " " st }' "$OUT/ZENOH-DT14.log" >> "$SUM"
    started="$(find "$wscr" -name '*.ports.json' | wc -l)"
    witnessed="$(grep -c ' transport=zenoh .* same=true WITNESS ' "$OUT/watch.txt" 2>/dev/null)"; witnessed="${witnessed:-0}"
    checks="$(grep -cE '^DT\.14 CHECK (GOV|UNGOV) ' "$OUT/ZENOH-DT14.log")"; passing="$(grep -cE '^DT\.14 CHECK (GOV|UNGOV) [^ ]+ PASS' "$OUT/ZENOH-DT14.log")"
    printf 'ROW ZENOH-DT14 exit=%s checks=%s pass=%s started=%s witnessed=%s\n' "$rc" "$checks" "$passing" "$started" "$witnessed" >> "$SUM"
    log "ROW ZENOH-DT14 exit=$rc checks=$checks pass=$passing started=$started witnessed=$witnessed"
    if [ "$rc" = 0 ] && [ "$checks" = 40 ] && [ "$passing" = 40 ] && [ "$started" -ge 10 ] && [ "$witnessed" = "$started" ]; then z14=pass
    elif [ "$witnessed" != "$started" ]; then z14="fail(witnessed $witnessed of $started)"; else z14=fail; fi
    printf 'MATRIX ZENOH-DT14 %s\n' "$z14" >> "$MAT"
    run ZENOH-TRANSFER nw18_zenoh_transfer_l3
    run ZENOH-DT53 nw18_zenoh_dt53_l2
    printf 'MATRIX ZENOH-DT13 n/a (dt13_model_node_discovery_l2 needs the bootnode; a node on Zenoh refuses BOOTNODE_URL)\n' >> "$MAT"
    for r in ZENOH-DT03 ZENOH-DT16; do
        if [ "$BRIDGE_OK" = 1 ]; then printf 'MATRIX %s %s\n' "$r" "$(classify "$r")" >> "$MAT"
        else printf 'MATRIX %s inconclusive (the bridge controls did not pass)\n' "$r" >> "$MAT"; fi
    done
    for r in ZENOH-TRANSFER ZENOH-DT53; do printf 'MATRIX %s %s\n' "$r" "$(classify "$r")" >> "$MAT"; done
    ;;
p3b)
    run P3B-TCP nw18_tcp_gov_l3
    [ "$HAVE_ROUTER" = 1 ] && run P3B-ZENOH nw18_zenoh_gov_l3
    printf 'MATRIX P3B-TCP %s\n' "$(classify P3B-TCP)" >> "$MAT"
    if [ "$BRIDGE_OK" = 1 ] || ! printf '%s ' "${ROWS[@]}" | grep -q bridge; then printf 'MATRIX P3B-ZENOH %s\n' "$(classify P3B-ZENOH)" >> "$MAT"
    else printf 'MATRIX P3B-ZENOH %s (checks 3 to 6 inconclusive: the bridge controls did not pass)\n' "$(classify P3B-ZENOH)" >> "$MAT"; fi
    ;;
*) log "unknown row $row" ;;
esac; done

sort -o "$SUM" "$SUM"
cat "$MAT"
bad="$(grep -vE '^MATRIX [^ ]+ (pass|n/a)' "$MAT" | grep -c . || true)"
echo "NW.18 MATRIX: $bad rows not as registered; $MAT"
[ "$bad" -eq 0 ]
