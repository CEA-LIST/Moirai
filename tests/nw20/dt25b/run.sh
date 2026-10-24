#!/usr/bin/env bash
# NW.20, P7 (vault spec/items/NW.20.md, section 7): DT.25b's oracle (ledgera-detune
# code/crates/app_detune_test/e2e/dt25b/run_dt25b.sh at c044cbe, our integration harness)
# run with the branch's own model_node beside Ledgera's own Zenoh 1.9.0 nodes, plus NW.20's
# isolation instruments. A copy of run_dt25b.sh at c044cbe with these changes and no other:
#   - it runs from a frozen clone of ledgera-detune at c044cbe under NW.20's scratch, never the
#     worktree; repos/arachne-model-plane is read through `git show d81cae8:...` as DT.25b does;
#   - B1: model_node is not built from a git archive of 0a2e778 (DT.25b's MOIRAI_COMMIT) but from
#     repos/moirai-detune at its HEAD, the tree under test (clean, on akira/detune-component),
#     with moirai-router, nw20_iplus and nw16a_witness_probe beside it;
#   - every cargo call holds the shared cargo lock;
#   - stage H runs the unchanged dt25b_harness.py through tests/nw20/dt25b/entry.py, once per arm
#     of NW20_DT25B_ARMS (default "L R IPLUS"): L, DT.25b's layout, --part all; R, the router
#     layout, --part int; IPLUS, the positive control, --part yrs (entry.py says what each does);
#     every arm's container is DT.25b's (--network none, the pinned image, the same mounts);
#   - DT25B_SCRATCH defaults to NW.20's scratch, and the run's verdict lines name the arm.
# Usage: tests/nw20/dt25b/run.sh   (a load step: run it alone)
#   NW20_DT25B_ARMS (default "L R IPLUS"); NW20_DT25B_WITNESS=record for the baseline at the
#   TCP-default parent only (no Zenoh probe at a TCP listener), probe (the default) at ASSESS.
set -uo pipefail

NW20=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
MOIRAI=$(cd "$NW20/../../.." && pwd)
REPOS=$(cd "$MOIRAI/.." && pwd)
S=${DT25B_SCRATCH:-/volatile/home/vp242103/.cache/cea-crdt-scratch/NW.20/dt25b}
LOCK=/volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock
LEDGERA_REV=c044cbe6f81928687ea028a1d7f07e55155f006a
R=$S/repos
CLONE=$R/ledgera-detune
mkdir -p "$R"
if [ "$(git -C "$CLONE" rev-parse HEAD 2>/dev/null)" != "$LEDGERA_REV" ] || [ -n "$(git -C "$CLONE" status --porcelain 2>/dev/null)" ]; then
    rm -rf "$CLONE"
    git clone --quiet --no-hardlinks --no-checkout "$REPOS/ledgera-detune" "$CLONE" \
        && git -C "$CLONE" checkout --quiet --detach "$LEDGERA_REV" || { echo "no frozen clone of ledgera-detune at $LEDGERA_REV"; exit 2; }
fi
[ -e "$R/arachne-model-plane" ] || ln -s "$REPOS/arachne-model-plane" "$R/arachne-model-plane"
ORACLE=$CLONE/code/crates/app_detune_test/e2e/dt25b
DT25A=$CLONE/code/crates/app_detune_test/e2e/dt25a
DT25W=$CLONE/code/crates/app_detune_test/e2e/dt25w
CODE=$CLONE/code
TARGET=${CARGO_TARGET_DIR:-$CODE/target}
IMG=${DT25B_IMAGE:-sha256:dfbbb0ad8cab91d41e99123664e37a9b25d0413426d4fb3154e4d668e5d35246}
PART=${DT25B_PART:-all}
SKIP_STATIC=${DT25B_SKIP_STATIC:-0}
RUN=$(date -u +%Y%m%dT%H%M%SZ)
W=$S/run-$RUN
NAME=dt25b-$RUN
ARACHNE_COMMIT=d81cae8
BASE_COMMIT=4eebc45
GATEWAY_TAG=329ef68a           # the tag object app-detune-webgui-v2.0.0 (commit 09cc588)
GATEWAY_TAR_SHA256=b4e5e4d1b406a4f166ef3918f16077cc1519dcd14955b5a61d6b235cb8e257bd   # git archive --format=tar 329ef68a code/apps
DESCRIPTOR_SHA256=efdbde163d711b39e102ae7dc98585c3cb981ad9be82914ba4f4270e10113ec1
PKGS="ledgera-app-detune ledgera-app-detune-webgui ledgera-app-detune-tui ledgera-app-detune-test"
MOIRAI_PKGS="ledgera-app-detune ledgera-app-detune-webgui ledgera-app-detune-test"   # the crates that declare `moirai`
CARGO="flock $LOCK nice -n 10 cargo"
ARMS=${NW20_DT25B_ARMS:-L R IPLUS}
export RUSTUP_TOOLCHAIN=stable

declare -A STAGE
FAILED=0
stage() { # id, pass(0|1), detail
    STAGE[$1]="$2"
    if [ "$2" = 0 ]; then echo "PASS $1: $3"; else echo "FAIL $1: $3"; FAILED=1; fi
}
warnings() { grep -c '^warning' "$1"; }

teardown() {
    if docker ps -a --format '{{.Names}}' | grep -q "^$NAME"; then
        docker ps -a --format '{{.Names}}' | grep "^$NAME" | xargs -r docker rm -f >/dev/null 2>&1
        echo "cleanup: container $NAME had to be removed" >> "$W/logs/cleanup.txt"
    fi
}
trap teardown EXIT

# the test executable of a `cargo test --no-run --message-format=json-render-diagnostics` build
executable_of() { # json file, target name
    python3 -I -c '
import json, sys
for line in open(sys.argv[1]):
    try:
        d = json.loads(line)
    except ValueError:
        continue
    if d.get("reason") == "compiler-artifact" and d["target"]["name"] == sys.argv[2] and d.get("executable"):
        print(d["executable"])' "$1" "$2" | tail -1
}

# ---------------------------------------------------------------- preflight
test ! -e "$W" || { echo "$W exists"; exit 2; }
mkdir -p "$W/bin/int" "$W/bin/yrs" "$W/rules" "$W/state" "$W/logs" "$W/oracle" "$W/expand" "$W/tree"
echo "run $RUN in $W; clone $CLONE at $(git -C "$CLONE" rev-parse HEAD) on $(git -C "$CLONE" branch --show-current)"
if docker ps -a --format '{{.Names}}' | grep -q '^dt25b-'; then
    echo "a dt25b container already exists: $(docker ps -a --format '{{.Names}}' | grep '^dt25b-')"; exit 2
fi
docker image inspect "$IMG" >/dev/null 2>&1 || { echo "image $IMG is not present locally"; exit 2; }
if pgrep -af 'docker build|buildkitd|docker-buildx' | grep -v pgrep >/dev/null; then
    echo "a Docker image build is running; no cargo build may run beside it"; exit 2
fi
{ rustc --version; cargo --version; rustfmt --version; docker --version; python3 --version; uv --version; ss -V; } \
    > "$W/logs/tools.txt" 2>&1

# ---------------------------------------------------------------- B1: model_node and NW.20's programs from moirai-detune at HEAD
mkdir -p "$W/bin-nw20"
HEAD_M=$(git -C "$MOIRAI" rev-parse HEAD)
b1_clean=0
[ "$(git -C "$MOIRAI" branch --show-current)" = akira/detune-component ] && [ -z "$(git -C "$MOIRAI" status --porcelain)" ] && b1_clean=1
( cd "$MOIRAI" && $CARGO build -j 2 --locked -p moirai-interp --features network --example model_node \
    && $CARGO build -j 2 --locked -p moirai-router \
    && $CARGO test -j 2 --locked -p moirai-interp --features network --test nw20_iplus --test nw16a_witness_probe \
        --no-run --message-format=json-render-diagnostics > "$W/logs/b1-tests.json" ) > "$W/logs/build-model_node.log" 2>&1
rc=$?
MT=${NW20_MOIRAI_TARGET:-$MOIRAI/target}
cp "$MT/debug/examples/model_node" "$W/bin/model_node" 2>/dev/null
cp "$MT/debug/moirai-router" "$W/bin-nw20/moirai-router" 2>/dev/null
for t in nw20_iplus nw16a_witness_probe; do
    exe=$(executable_of "$W/logs/b1-tests.json" "$t"); [ -n "$exe" ] && cp "$exe" "$W/bin-nw20/$t"
done
if [ $rc = 0 ] && [ $b1_clean = 1 ] && [ -x "$W/bin/model_node" ] && [ -x "$W/bin-nw20/moirai-router" ] && [ -x "$W/bin-nw20/nw20_iplus" ] && [ -x "$W/bin-nw20/nw16a_witness_probe" ]; then
    echo "$HEAD_M $(sha256sum "$W/bin/model_node" | cut -d' ' -f1)" > "$W/bin/model_node.provenance"
    stage B1 0 "model_node from repos/moirai-detune at HEAD $HEAD_M (clean): $(sha256sum "$W/bin/model_node" | cut -c1-64); moirai-router $(sha256sum "$W/bin-nw20/moirai-router" | cut -c1-16); nw20_iplus; nw16a_witness_probe"
else
    stage B1 1 "builds at $HEAD_M (clean $b1_clean) exit $rc, see $W/logs/build-model_node.log"
fi

# ---------------------------------------------------------------- BI: the default build (the integrated build)
bi_detail=""; bi_fail=0
for p in $PKGS; do
    (cd "$CODE" && $CARGO build -p "$p" --locked -j 2) > "$W/logs/bi-$p.log" 2>&1
    rc=$?; nw=$(warnings "$W/logs/bi-$p.log")
    bi_detail="$bi_detail $p:exit=$rc,warnings=$nw"
    { [ $rc = 0 ] && [ "$nw" = 0 ]; } || bi_fail=1
done
stage BI1 $bi_fail "default features, one package at a time:$bi_detail"
(cd "$CODE" && $CARGO build -p ledgera-app-detune-test --bins --locked -j 2) > "$W/logs/bi-bins.log" 2>&1
rc=$?; nw=$(warnings "$W/logs/bi-bins.log")
for b in detune_webgui_node_runner detune_node_runner detune_testnet_maker; do cp "$TARGET/debug/$b" "$W/bin/int/" 2>/dev/null; done
if [ $rc = 0 ] && [ "$nw" = 0 ] && [ -x "$W/bin/int/detune_webgui_node_runner" ] && [ -x "$W/bin/int/detune_node_runner" ]; then
    stage BI2 0 "ledgera-app-detune-test --bins (default features): exit 0, 0 warnings; detune_webgui_node_runner $(sha256sum "$W/bin/int/detune_webgui_node_runner" | cut -d' ' -f1)"
else
    stage BI2 1 "ledgera-app-detune-test --bins (default features): exit $rc, $nw warnings: $(grep -m3 -E '^(error|warning)' "$W/logs/bi-bins.log" | tr '\n' ' ')"
fi
(cd "$CODE" && $CARGO test -p ledgera-app-detune-test --test dt25b_tool --no-run --locked -j 2 \
    --message-format=json-render-diagnostics) > "$W/logs/bi-tool.json" 2> "$W/logs/bi-tool.log"
rc=$?; nw=$(warnings "$W/logs/bi-tool.log"); exe=$(executable_of "$W/logs/bi-tool.json" dt25b_tool)
if [ $rc = 0 ] && [ "$nw" = 0 ] && [ -n "$exe" ] && [ -x "$exe" ]; then
    cp "$exe" "$W/bin/int/dt25b_tool"
    stage BI3 0 "the oracle tool, default features: exit 0, 0 warnings, $(sha256sum "$W/bin/int/dt25b_tool" | cut -d' ' -f1)"
else
    stage BI3 1 "the oracle tool, default features: exit $rc, $nw warnings: $(grep -m3 -E '^(error|warning)' "$W/logs/bi-tool.log" | tr '\n' ' ')"
fi

# ---------------------------------------------------------------- BY: the yrs build (--no-default-features)
s1_detail=""; s1_fail=0
for p in $PKGS; do
    (cd "$CODE" && $CARGO build -p "$p" --no-default-features --locked -j 2) > "$W/logs/s1-$p.log" 2>&1
    rc=$?; nw=$(warnings "$W/logs/s1-$p.log")
    s1_detail="$s1_detail $p:exit=$rc,warnings=$nw"
    { [ $rc = 0 ] && [ "$nw" = 0 ]; } || s1_fail=1
done
stage S1 $s1_fail "--no-default-features (the yrs build), one package at a time:$s1_detail"
(cd "$CODE" && $CARGO build -p ledgera-app-detune-test --no-default-features --bins --locked -j 2) > "$W/logs/by-bins.log" 2>&1
rc=$?; nw=$(warnings "$W/logs/by-bins.log")
for b in detune_webgui_node_runner detune_node_runner detune_testnet_maker; do cp "$TARGET/debug/$b" "$W/bin/yrs/" 2>/dev/null; done
if [ $rc = 0 ] && [ "$nw" = 0 ] && [ -x "$W/bin/yrs/detune_webgui_node_runner" ]; then
    stage BY2 0 "ledgera-app-detune-test --no-default-features --bins: exit 0, 0 warnings; detune_webgui_node_runner $(sha256sum "$W/bin/yrs/detune_webgui_node_runner" | cut -d' ' -f1)"
else
    stage BY2 1 "ledgera-app-detune-test --no-default-features --bins: exit $rc, $nw warnings: $(grep -m3 -E '^(error|warning)' "$W/logs/by-bins.log" | tr '\n' ' ')"
fi
(cd "$CODE" && $CARGO test -p ledgera-app-detune-test --no-default-features --test dt25b_tool --no-run --locked -j 2 \
    --message-format=json-render-diagnostics) > "$W/logs/by-tool.json" 2> "$W/logs/by-tool.log"
rc=$?; nw=$(warnings "$W/logs/by-tool.log"); exe=$(executable_of "$W/logs/by-tool.json" dt25b_tool)
if [ $rc = 0 ] && [ "$nw" = 0 ] && [ -n "$exe" ] && [ -x "$exe" ]; then
    cp "$exe" "$W/bin/yrs/dt25b_tool"
    stage BY3 0 "the oracle tool, --no-default-features: exit 0, 0 warnings, $(sha256sum "$W/bin/yrs/dt25b_tool" | cut -d' ' -f1)"
else
    stage BY3 1 "the oracle tool, --no-default-features: exit $rc, $nw warnings: $(grep -m3 -E '^(error|warning)' "$W/logs/by-tool.log" | tr '\n' ' ')"
fi
if cmp -s "$W/bin/int/detune_webgui_node_runner" "$W/bin/yrs/detune_webgui_node_runner"; then
    echo "note: the default and the yrs detune_webgui_node_runner are byte-identical (no flip in this tree)"
fi

BASE_SRC=$S/src/ledgera-$BASE_COMMIT
if [ ! -f "$BASE_SRC/code/Cargo.lock" ]; then
    rm -rf "$BASE_SRC"; mkdir -p "$BASE_SRC"
    git -C "$CLONE" archive "$BASE_COMMIT" code | tar -x -C "$BASE_SRC"
fi
tree_of() { # code dir, output, cargo tree args...
    local dir=$1 out=$2; shift 2
    (cd "$dir" && cargo tree "$@" --locked --offline --charset ascii) 2>"$out.err" | sed "s#$dir#<ROOT>#g" > "$out"
    return "${PIPESTATUS[0]}"
}

if [ "$SKIP_STATIC" = 1 ]; then echo "SKIP F1 to F4, S2, S3: DT25B_SKIP_STATIC=1 (control arm run)"; else
# ---------------------------------------------------------------- F1: default = ["moirai"] where moirai is declared
python3 -I - "$CODE" > "$W/logs/f1.txt" <<'PY'
import sys, tomllib, os
code = sys.argv[1]
manifests = {"ledgera-app-detune": "crates/app_detune/Cargo.toml",
             "ledgera-app-detune-webgui": "crates/app_detune_webgui/Cargo.toml",
             "ledgera-app-detune-test": "crates/app_detune_test/Cargo.toml"}
bad = []
for pkg, rel in manifests.items():
    with open(os.path.join(code, rel), "rb") as fh:
        feats = tomllib.load(fh).get("features", {})
    print(f"{pkg}: default={feats.get('default')} moirai={feats.get('moirai')}")
    if feats.get("default") != ["moirai"] or "moirai" not in feats:
        bad.append(pkg)
print("BAD " + " ".join(bad) if bad else "OK")
PY
if tail -1 "$W/logs/f1.txt" | grep -qx OK; then
    stage F1 0 "default = [\"moirai\"] in the three crates that declare moirai: $(head -3 "$W/logs/f1.txt" | tr '\n' ';')"
else
    stage F1 1 "default is not [\"moirai\"]: $(tr '\n' ';' < "$W/logs/f1.txt")"
fi

# ---------------------------------------------------------------- F2: the default build has the edge to our client
f2_detail=""; f2_fail=0
for p in $MOIRAI_PKGS; do
    tree_of "$CODE" "$W/tree/f2-$p.txt" -p "$p" -e normal --prefix none; rc=$?
    if [ $rc = 0 ] && grep -q '^detune-json-crdt-client ' "$W/tree/f2-$p.txt"; then f2_detail="$f2_detail $p:edge"
    else f2_detail="$f2_detail $p:no-edge(exit $rc)"; f2_fail=1; fi
done
stage F2 $f2_fail "cargo tree -p <pkg> -e normal (default features) lists detune-json-crdt-client:$f2_detail"

# ---------------------------------------------------------------- F3: the yrs build has none
f3_detail=""; f3_fail=0
for p in $PKGS; do
    tree_of "$CODE" "$W/tree/f3-$p.txt" -p "$p" --no-default-features -e normal --prefix none; rc=$?
    if [ $rc = 0 ] && ! grep -q '^detune-json-crdt-client ' "$W/tree/f3-$p.txt"; then f3_detail="$f3_detail $p:no-edge"
    else f3_detail="$f3_detail $p:EDGE(exit $rc)"; f3_fail=1; fi
done
stage F3 $f3_fail "cargo tree -p <pkg> --no-default-features -e normal lists no detune-json-crdt-client:$f3_detail"

# ---------------------------------------------------------------- F4: the TUI is not ported, its own build stays on yrs
tree_of "$CODE" "$W/tree/f4-clone.txt" -p ledgera-app-detune-tui -e normal --prefix indent; rc_c=$?
tree_of "$BASE_SRC/code" "$W/tree/f4-base.txt" -p ledgera-app-detune-tui -e normal --prefix indent; rc_b=$?
if [ $rc_c = 0 ] && [ $rc_b = 0 ] && [ -s "$W/tree/f4-base.txt" ] && cmp -s "$W/tree/f4-base.txt" "$W/tree/f4-clone.txt" \
   && ! grep -q 'detune-json-crdt-client' "$W/tree/f4-clone.txt"; then
    stage F4 0 "cargo tree -p ledgera-app-detune-tui -e normal (its default build) equals $BASE_COMMIT's ($(wc -l < "$W/tree/f4-clone.txt") lines), no detune-json-crdt-client"
else
    stage F4 1 "the TUI's default build differs from $BASE_COMMIT or reaches our client (exit $rc_b/$rc_c): $(diff "$W/tree/f4-base.txt" "$W/tree/f4-clone.txt" | head -5 | tr '\n' ' ')"
fi

# ---------------------------------------------------------------- S2: the yrs build's dependency trees equal 4eebc45's
s2_detail=""; s2_fail=0
for p in $PKGS; do
    tree_of "$BASE_SRC/code" "$W/tree/s2-base-$p.txt" -p "$p" --no-default-features -e normal --prefix indent; rc_b=$?
    tree_of "$CODE" "$W/tree/s2-clone-$p.txt" -p "$p" --no-default-features -e normal --prefix indent; rc_c=$?
    if [ $rc_b = 0 ] && [ $rc_c = 0 ] && [ -s "$W/tree/s2-base-$p.txt" ] && cmp -s "$W/tree/s2-base-$p.txt" "$W/tree/s2-clone-$p.txt"; then
        s2_detail="$s2_detail $p:equal($(wc -l < "$W/tree/s2-clone-$p.txt"))"
    else
        s2_detail="$s2_detail $p:DIFFERS(exit $rc_b/$rc_c)"; s2_fail=1
        diff "$W/tree/s2-base-$p.txt" "$W/tree/s2-clone-$p.txt" > "$W/tree/s2-$p.diff"
    fi
done
stage S2 $s2_fail "cargo tree -p <pkg> --no-default-features -e normal equals $BASE_COMMIT's:$s2_detail"

# ---------------------------------------------------------------- S3: the yrs build's source, expanded, equals 4eebc45's
expand_yrs() { # code dir, output dir
    local dir=$1 out=$2 spec pkg tgt name rc fail=0
    mkdir -p "$out"
    for spec in "ledgera-app-detune --lib" "ledgera-app-detune-webgui --lib" "ledgera-app-detune-tui --lib" \
                "ledgera-app-detune-test --lib" "ledgera-app-detune-test --bin detune_webgui_node_runner" \
                "ledgera-app-detune-test --bin detune_node_runner"; do
        pkg=${spec%% *}; tgt=${spec#* }; name="$pkg$(echo " $tgt" | tr ' ' '_')"
        rm -rf "$S"/target-expand/debug/.fingerprint/$pkg-*
        (cd "$dir" && RUSTC_BOOTSTRAP=1 CARGO_TARGET_DIR=$S/target-expand $CARGO rustc -p "$pkg" --no-default-features \
            $tgt --profile check --locked -j 2 -- -Zunpretty=expanded) > "$out/$name.raw" 2> "$out/$name.err"
        rc=$?; [ $rc = 0 ] || fail=1
        (cd "$out" && rustfmt --edition 2021 < "$name.raw" > "$name.rs" 2>> "$name.err") || fail=1
    done
    return $fail
}
expand_yrs "$BASE_SRC/code" "$W/expand/base"; rc_b=$?
expand_yrs "$CODE" "$W/expand/clone"; rc_c=$?
s3_detail=""; s3_fail=0
[ $rc_b = 0 ] && [ $rc_c = 0 ] || s3_fail=1
for f in "$W"/expand/base/*.rs; do
    n=$(basename "$f")
    if [ -s "$f" ] && cmp -s "$f" "$W/expand/clone/$n"; then s3_detail="$s3_detail ${n%.rs}:equal($(wc -l < "$f"))"
    else s3_detail="$s3_detail ${n%.rs}:DIFFERS"; s3_fail=1; diff "$f" "$W/expand/clone/$n" > "$W/expand/${n%.rs}.diff"; fi
done
stage S3 $s3_fail "the yrs build (--no-default-features) macro-expanded and rustfmt-normalised equals $BASE_COMMIT's (exit $rc_b/$rc_c):$s3_detail"
fi  # SKIP_STATIC

# ---------------------------------------------------------------- inputs for the container
cp "$ORACLE"/dt25b_harness.py "$DT25A"/dt25a_lib.py "$DT25W"/dt25w_probe.py "$NW20"/entry.py "$W/oracle/"
git -C "$R/arachne-model-plane" show "$ARACHNE_COMMIT:examples/json.metamodel.json" > "$W/rules/json-rules.json"
echo "$DESCRIPTOR_SHA256  $W/rules/json-rules.json" | sha256sum -c - >/dev/null 2>&1 \
    && stage B3 0 "JSON rules descriptor from arachne $ARACHNE_COMMIT, sha256 $DESCRIPTOR_SHA256" \
    || stage B3 1 "descriptor sha256 differs"

# ---------------------------------------------------------------- G: the gateway at the tag object, its virtualenv
mkdir -p "$W/gateway"
tar_sha=$(git -C "$CLONE" archive --format=tar "$GATEWAY_TAG" code/apps | sha256sum | cut -d' ' -f1)
git -C "$CLONE" archive "$GATEWAY_TAG" code/apps | tar -x -C "$W/gateway"
tag_type=$(git -C "$CLONE" cat-file -t "$GATEWAY_TAG")
tag_commit=$(git -C "$CLONE" rev-parse "$GATEWAY_TAG^{commit}")
uv venv --python /usr/bin/python3 "$W/venv" > "$W/logs/venv.log" 2>&1
uv pip sync --offline --require-hashes --python "$W/venv/bin/python" "$ORACLE/fixtures/gateway-requirements.lock" >> "$W/logs/venv.log" 2>&1
rc=$?
uv pip freeze --python "$W/venv/bin/python" 2>/dev/null | sort > "$W/state/venv-freeze.txt"
grep -E '^[a-z0-9_.-]+==' "$ORACLE/fixtures/gateway-requirements.lock" | sed 's/ .*//' | sort > "$W/state/lock-pins.txt"
if [ "$tag_type" = tag ] && [ "$tag_commit" = 09cc588b935ac91fc23c3bc62e89806c3babdfad ] && [ "$tar_sha" = "$GATEWAY_TAR_SHA256" ] \
   && [ $rc = 0 ] && cmp -s "$W/state/venv-freeze.txt" "$W/state/lock-pins.txt"; then
    stage G 0 "gateway: git archive of the tag object $GATEWAY_TAG (commit $tag_commit, tar sha256 $tar_sha); virtualenv of $(wc -l < "$W/state/lock-pins.txt") locked packages, installed offline with hashes"
else
    stage G 1 "gateway or virtualenv: tag type $tag_type, commit $tag_commit, tar $tar_sha, uv sync exit $rc, freeze equals lock: $(cmp -s "$W/state/venv-freeze.txt" "$W/state/lock-pins.txt" && echo yes || echo no)"
fi
(cd "$W" && sha256sum bin/*/* bin/model_node bin-nw20/* oracle/* rules/* 2>/dev/null) > "$W/state/inputs.sha256"
docker image inspect "$IMG" --format '{{.Id}}' > "$W/state/image.txt"

# ---------------------------------------------------------------- H: the harness in the container, once per arm
if [ "${STAGE[BI2]}" = 0 ] && [ "${STAGE[BI3]}" = 0 ] && [ "${STAGE[BY2]}" = 0 ] && [ "${STAGE[BY3]}" = 0 ] \
   && [ "${STAGE[G]}" = 0 ] && [ -x "$W/bin/model_node" ]; then
    for arm in $ARMS; do
        case "$arm" in L) part=all ;; R) part=int ;; IPLUS) part=yrs ;; *) stage "H-$arm" 1 "unknown arm"; continue ;; esac
        mkdir -p "$W/nw20-$arm"; chown "$(id -u):$(id -g)" "$W/nw20-$arm"
        timeout --kill-after=30 1800 docker run --rm --init --name "$NAME-$arm" --network none \
            --cap-add NET_ADMIN --cap-add SYS_PTRACE \
            -v /usr/bin:/usr/bin:ro -v /usr/lib:/usr/lib:ro -v /usr/lib64:/usr/lib64:ro \
            -v /etc/ld.so.cache:/etc/ld.so.cache:ro -v "$W:$W" -v "$W/gateway:$W/gateway:ro" -v "$W/venv:$W/venv:ro" \
            -v "$W/bin:$W/bin:ro" -v "$W/bin-nw20:$W/bin-nw20:ro" -e HOME=/tmp --tmpfs /tmp \
            --entrypoint /usr/bin/python3 "$IMG" -I -B "$W/oracle/entry.py" --arm "$arm" --nw20-bin "$W/bin-nw20" \
            --nw20-out "$W/nw20-$arm" --witness "${NW20_DT25B_WITNESS:-probe}" -- --work "$W/h-$arm" \
            --int-bin "$W/bin/int" --yrs-bin "$W/bin/yrs" --model-node "$W/bin/model_node" --rules "$W/rules" \
            --gateway "$W/gateway/code/apps" --venv "$W/venv" --uid "$(id -u)" --gid "$(id -g)" --part "$part" \
            2>&1 | tee "$W/logs/harness-$arm.log"
        rc=${PIPESTATUS[0]}
        docker rm -f "$NAME-$arm" >/dev/null 2>&1
        stage "H-$arm" "$([ "$rc" = 0 ] && echo 0 || echo 1)" "arm $arm (--part $part) harness exit $rc: $(grep '^SUMMARY' "$W/logs/harness-$arm.log") $(grep '^NW20 P7' "$W/logs/harness-$arm.log" | cut -c1-600)"
    done
else
    stage H 1 "not run: a build failed (BI2, BI3, BY2, BY3), the gateway stage failed (G) or no model_node (B1)"
fi

# ---------------------------------------------------------------- T: nothing left behind
left_c=$(docker ps -a --format '{{.Names}}' | grep "^$NAME")
left_p=$(pgrep -af "$W/" | grep -v pgrep)
[ -z "$left_c$left_p" ] && stage T 0 "no container and no process of this run left" \
    || stage T 1 "left behind: $left_c $left_p"

echo "run directory: $W"
echo "NW.20 P7 arms: $ARMS"
if [ $FAILED = 1 ]; then echo "DT25B ORACLE: FAIL"; exit 1; fi
if [ "$PART" != all ] || [ "$SKIP_STATIC" = 1 ]; then echo "DT25B ORACLE: INCOMPLETE (part $PART, static skipped $SKIP_STATIC)"; exit 3; fi
echo "DT25B ORACLE: PASS"; exit 0
