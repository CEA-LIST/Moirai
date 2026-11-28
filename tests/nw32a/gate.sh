#!/usr/bin/env bash
# NW.32a gate (vault spec/items/NW.32a.md): bootnode discovery (moirai-netstack-transport,
# feature bootnode) and the dashboard sink (moirai-netstack-start, feature dashboard) for
# every node started by moirai_netstack_start::run, the Arachne-generated path included;
# moirai-bootnode copied in from 853b46f unchanged; round 2 adds record_shape and the
# e2e phase dashboard_failure. Checks, each printed PASS or FAIL
# (NOT RUN when an override skips it). Exit 0 only when every check passes with no
# override; 2 on a set-up error. It takes cargo.lock (and nodes.lock inside it) itself:
# never wrap it in either.
#
# Overrides, for the red proof and the control arms only (any one keeps the exit non-zero):
#   NW32A_QUICK=1                skip tests_by_name (the workspace run)
#   NW32A_NODE_FEATURES=<list>   build the generated node with these start features
#   NW32A_BOOTNODE_BIN=<path>    a moirai-bootnode binary instead of the lane's
#   NW32A_ONLY=<phases>          passed to the e2e (a subset of its phases)
set -uo pipefail
export LC_ALL=C
export CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 RUSTUP_TOOLCHAIN=stable
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
HERE="$ROOT/tests/nw32a"
BASE=a0165bd
REF=853b46f
BOOTNODE_TREE=e70ab3983db7efae36e73eab3878060a88d58330   # 853b46f:moirai-bootnode
REF_BIN=${NW32A_REF_BIN:-$HOME/.cache/cea-crdt-scratch/bin/model_node-853b46f}
REF_SHA=5f1e630402a7527f3fc5c7ef1a21d38fea0639f2c0cc0841693255df895264f6
MODEL_REPO=${NW32A_MODEL_REPO:-$HOME/Documents/Projects/cea-crdt/repos/moirai-model-plane}
ARACHNE_COMMIT=693dcb2
ARACHNE_REPO=${NW32A_ARACHNE_REPO:-$HOME/Documents/Projects/cea-crdt/repos/arachne}
LOCKS=${NW32A_LOCKS:-$HOME/.cache/cea-crdt-scratch}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$HOME/.cache/cea-crdt-scratch/NW.32a/target}
ARACHNE_TARGET=${NW32A_ARACHNE_TARGET:-$HOME/.cache/cea-crdt-scratch/NW.32a/target-arachne}
SCRATCH=${NW32A_SCRATCH:-$HOME/.cache/cea-crdt-scratch/NW.32a/gate}
FEATURES=${NW32A_NODE_FEATURES-bootnode,dashboard}
RERULED="nw31i_start tests/nw31i_start.rs nw31i_unsupported_variables_are_start_errors"
NEW_NAME="nw31i_start tests/nw31i_start.rs nw32a_default_features_refuse_bootnode_url_and_dashboard_url_and_ignore_the_other_two"
P13=(-p moirai-protocol -p moirai-crdt -p moirai-fuzz -p moirai-macros -p moirai-netstack -p moirai-netstack-testkit -p moirai-netstack-transport -p moirai-netstack-crdt -p moirai-netstack-node -p moirai-netstack-http -p moirai-netstack-router -p moirai-netstack-start -p moirai-bootnode)
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
cargo_nodes() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
fail=0; override=0
report() { if [ "$2" = 0 ]; then echo "PASS $1"; else echo "FAIL $1${3:+: $3}"; fail=1; fi; }
notrun() { echo "NOT RUN $1: $2"; override=1; }
cd "$ROOT" || exit 2
for c in "$BASE" "$REF"; do git cat-file -e "$c^{commit}" || { echo "SETUP: $c is not in this repository"; exit 2; }; done
git -C "$ARACHNE_REPO" cat-file -e "$ARACHNE_COMMIT^{commit}" || { echo "SETUP: $ARACHNE_COMMIT is not in $ARACHNE_REPO"; exit 2; }
[ "$(sha256sum < "$REF_BIN" 2>/dev/null | cut -d' ' -f1)" = "$REF_SHA" ] || { echo "SETUP: $REF_BIN is not model_node-853b46f ($REF_SHA)"; exit 2; }
free=$(df --output=avail -BG "$HOME/.cache" | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: disk: ${free} GB free"; exit 2; }
mkdir -p "$SCRATCH" "$CARGO_TARGET_DIR" "$ARACHNE_TARGET" || exit 2
changes() { { git diff --name-only "$BASE" -- "$@"; git status --porcelain --untracked-files=all -- "$@" | cut -c4-; } | sort -u; }

# 1. The change set since a0165bd: netstack crates' src and manifests, moirai-bootnode,
# the workspace manifest and lock, README.md, and this item's oracle files.
stray=$(changes . | grep -Ev '^(moirai-netstack[a-z-]*/(src/|Cargo\.toml$)|moirai-bootnode/|Cargo\.toml$|Cargo\.lock$|README\.md$|tests/nw32a/|moirai-netstack-start/tests/nw31i_start\.rs$)')
report change_set "$([ -z "$stray" ]; echo $?)" "$(echo $stray)"

# 2. No test changes after the last oracle commit: no file under a tests/ folder, and no
# line of a #[test] or #[cfg(test)] item added or removed in any other .rs file but
# moirai-bootnode's (round 3: check 3 pins that tree byte for byte, its own tests included).
# The last oracle commit: the newest whose subject starts "NW.32a oracle".
first=$(git log -1 --format=%H --grep='^NW\.32a oracle' -- tests/nw32a)
if [ -z "$first" ]; then
  report oracle_unchanged 1 "no NW.32a oracle commit"
else
  t=$({ git diff --name-only "$first" -- tests '*/tests/*'; git status --porcelain --untracked-files=all -- tests '*/tests/*' | cut -c4-; } | sort -u)
  inline=$(git diff "$first" -- '*.rs' ':(exclude)tests' ':(exclude)*/tests/*' ':(exclude)moirai-bootnode' | grep -E '^[+-][^+-].*#\[(cfg\(test\)|test)\]' | head -n 3)
  report oracle_unchanged "$([ -z "$t" ] && [ -z "$inline" ]; echo $?)" "$(echo $t) $inline"
fi

# 3. moirai-bootnode is 853b46f's tree byte for byte and a workspace member.
tree=$(git rev-parse -q --verify "HEAD:moirai-bootnode" 2>/dev/null)
dirty=$(git status --porcelain --untracked-files=all -- moirai-bootnode)
member=$(python3 -I -c 'import tomllib; print("moirai-bootnode" in tomllib.load(open("Cargo.toml","rb"))["workspace"]["members"])')
report bootnode_identical "$([ "$tree" = "$BOOTNODE_TREE" ] && [ -z "$dirty" ] && [ "$member" = True ]; echo $?)" "tree ${tree:-none}, dirty: $dirty, member: $member"

# 4. The lock: every a0165bd entry kept at its version; every added entry is in
# 853b46f's lock at the same version (no registry package new to model-store);
# reqwest 0.12.28 and moirai-bootnode 0.1.0 among them.
python3 -I - "$BASE" "$REF" <<'PY' || fail=1
import subprocess, sys, tomllib
def lock(rev): return {(p["name"], p["version"]) for p in tomllib.loads(subprocess.run(["git", "show", f"{rev}:Cargo.lock"], check=True, capture_output=True, text=True).stdout)["package"]}
base, ref = lock(sys.argv[1]), lock(sys.argv[2])
with open("Cargo.lock", "rb") as f: now = {(p["name"], p["version"]) for p in tomllib.load(f)["package"]}
why = []
if base - now: why.append(f"a0165bd entries gone or moved: {sorted(base - now)}")
added = now - base
if added - ref: why.append(f"added entries not in 853b46f's lock: {sorted(added - ref)}")
for need in [("reqwest", "0.12.28"), ("moirai-bootnode", "0.1.0")]:
    if need not in added: why.append(f"{need[0]} {need[1]} is not added")
print(f"FAIL lock: {'; '.join(why)}" if why else f"PASS lock ({len(added)} entries added)")
sys.exit(bool(why))
PY

# 5. Features: the default feature set builds no reqwest anywhere in the workspace;
# moirai-netstack-transport's bootnode and moirai-netstack-start's bootnode and
# dashboard features each bring reqwest 0.12.28.
def=$(cargo_ tree --locked -e normal,build --workspace 2>&1); dc=$?
t1=$(cargo_ tree --locked -e normal -p moirai-netstack-transport --features bootnode -i reqwest 2>&1)
t2=$(cargo_ tree --locked -e normal -p moirai-netstack-start --features bootnode -i reqwest 2>&1)
t3=$(cargo_ tree --locked -e normal -p moirai-netstack-start --features dashboard -i reqwest 2>&1)
ok5=1
if [ $dc = 0 ] && ! grep -q reqwest <<<"$def"; then
  ok5=0; for t in "$t1" "$t2" "$t3"; do head -n 1 <<<"$t" | grep -q '^reqwest v0\.12\.28' || ok5=1; done
fi
report features "$ok5" "default tree exit $dc, reqwest lines $(grep -c reqwest <<<"$def"); transport/bootnode: $(head -n 1 <<<"$t1" | cut -c1-90); start/bootnode: $(head -n 1 <<<"$t2" | cut -c1-90); start/dashboard: $(head -n 1 <<<"$t3" | cut -c1-90)"

# 6. The ported names, and NW.31z's state_digest body verbatim from 853b46f's workload.rs.
python3 -I - "$MODEL_REPO" "$REF" <<'PY'
import pathlib, re, subprocess, sys
def body(text):
    m = re.search(r"pub fn state_digest\(state: &Value\) -> String \{\n(.*?)\n\}\n", text, re.S)
    return None if not m else [l.strip() for l in m.group(1).splitlines() if l.strip()]
ref = body(subprocess.run(["git", "-C", sys.argv[1], "show", f"{sys.argv[2]}:moirai-network/src/workload.rs"], check=True, capture_output=True, text=True).stdout)
def text(crate): return "\n".join(p.read_text() for p in sorted(pathlib.Path(crate, "src").rglob("*.rs")))
transport, start = text("moirai-netstack-transport"), text("moirai-netstack-start")
want = [(transport, r"pub struct Discovery\b"), (transport, r"pub struct DiscoveryConfig\b"), (transport, r"pub struct Roster\b"), (transport, r"pub struct DiscoveredPeer\b"),
        (start, r"pub struct DashboardConfig\b"), (start, r"pub struct DashboardSink\b"), (start, r"pub struct EventRecord\b"), (start, r"pub struct SnapshotRecord\b"),
        (start, r"pub fn now_ms\b"), (start, r"pub fn state_digest\b")]
why = [p for t, p in want if not re.search(p, t)]
if ref is None: print("SETUP: no state_digest in 853b46f's workload.rs"); sys.exit(2)
if body(start) != ref: why.append("state_digest's body is not 853b46f's")
print(f"FAIL ported_names_and_digest: missing {why}" if why else "PASS ported_names_and_digest")
sys.exit(bool(why))
PY
case $? in 0) ;; 2) exit 2 ;; *) fail=1 ;; esac

# 7. Every test ok at a0165bd stays ok by name (thirteen packages, router built, one test
# thread, under nodes.lock), but the re-ruled one, which its replacement stands for; and
# moirai-bootnode's 14 tests of 853b46f.
if [ "${NW32A_QUICK:-0}" = 1 ]; then
  notrun tests_by_name "NW32A_QUICK=1"
else
  router="$CARGO_TARGET_DIR/debug/moirai-netstack-router"; rm -f "$router"
  cargo_ build -j 2 --locked -p moirai-netstack-router --bin moirai-netstack-router > "$SCRATCH/router.log" 2>&1
  cargo_ test -j 2 --locked --no-run "${P13[@]}" > "$SCRATCH/tests-build.log" 2>&1
  NW31I_ROUTER_BIN="$router" NW31I_DIR="$SCRATCH/start-run" cargo_nodes test -j 2 --locked --no-fail-fast "${P13[@]}" -- --test-threads=1 > "$SCRATCH/tests.log" 2>&1; code=$?
  oks=$(bash "$HERE/names.sh" < "$SCRATCH/tests.log")
  want=$( { grep -vxF "$RERULED" "$HERE/names-a0165bd.txt"; echo "$NEW_NAME"; cat "$HERE/names-bootnode-853b46f.txt"; } | sort -u)
  lost=$(comm -23 <(echo "$want") <(echo "$oks"))
  report tests_by_name "$([ -z "$lost" ]; echo $?)" "exit $code; $(printf '%s' "$lost" | grep -c .) of $(echo "$want" | grep -c .) not ok: $(echo $lost | head -c 600) $(grep -E '^error' "$SCRATCH/tests-build.log" | head -n 2)"
fi

# 8. The generated node: arachne-cli from a git archive of Arachne 693dcb2 generates
# nw31j-json from examples/json.ecore; tests/nw31j/node.rs is the whole application, built
# against this lane with moirai-netstack-start's bootnode and dashboard features.
[ "$FEATURES" = "bootnode,dashboard" ] || notrun registered_features "the node is built with features [$FEATURES]"
arch="$SCRATCH/arachne-$ARACHNE_COMMIT"; gen="$SCRATCH/gen"; ws="$SCRATCH/node"
rm -rf "$arch" "$gen" "$SCRATCH/gen-again" "$ws"; mkdir -p "$arch" "$ws/src" || exit 2
git -C "$ARACHNE_REPO" archive "$ARACHNE_COMMIT" | tar -x -C "$arch" || { echo "SETUP: git archive $ARACHNE_COMMIT"; exit 2; }
out=$(cd "$arch" && CARGO_TARGET_DIR="$ARACHNE_TARGET" cargo_ build -j 2 --locked -p arachne-cli 2>&1); code=$?
arachne="$ARACHNE_TARGET/debug/arachne"
[ $code = 0 ] && [ -x "$arachne" ] || { echo "SETUP: arachne-cli does not build (exit $code): $(grep -E '^error' <<<"$out" | head -n 2)"; exit 2; }
generate() { "$arachne" generate "$arch/examples/json.ecore" -o "$1" -p nw31j-json --moirai-path "$ROOT"; }
out=$(generate "$gen" 2>&1) && [ -f "$gen/Cargo.toml" ] || { echo "SETUP: arachne generate: $(tail -n 3 <<<"$out")"; exit 2; }
cp tests/nw31j/node.rs "$ws/src/node.rs" && cp tests/nw32a/e2e.rs "$ws/src/e2e.rs" && cp tests/nw32a/shape.rs "$ws/src/shape.rs" && cp Cargo.lock "$ws/Cargo.lock" || exit 2
feats=$(python3 -I -c 'import json,sys; print(json.dumps([f for f in sys.argv[1].split(",") if f]))' "$FEATURES")
cat > "$ws/Cargo.toml" <<EOF
[package]
name = "nw32a-node"
version = "0.0.0"
edition = "2024"
publish = false

[[bin]]
name = "nw32a-node"
path = "src/node.rs"

[[bin]]
name = "nw32a-e2e"
path = "src/e2e.rs"

[[bin]]
name = "nw32a-shape"
path = "src/shape.rs"

[dependencies]
nw31j-json = { path = "$gen", default-features = false, features = ["serde"] }
moirai-netstack-start = { path = "$ROOT/moirai-netstack-start", features = $feats }
moirai-netstack-crdt = { path = "$ROOT/adapters/crdt" }
serde_json = "1.0"
serde = { version = "1.0", features = ["derive"] }

[workspace]

[patch.crates-io]
zenoh = { path = "$ROOT/vendor/zenoh-1.10.1" }
EOF
node="$CARGO_TARGET_DIR/debug/nw32a-node"; e2e="$CARGO_TARGET_DIR/debug/nw32a-e2e"; rm -f "$node" "$e2e"
out=$(cd "$ws" && cargo_ build -j 2 --bin nw32a-node --bin nw32a-e2e 2>&1); code=$?
built=$([ $code = 0 ] && [ -x "$node" ] && [ -x "$e2e" ]; echo $?)
report node_builds "$built" "exit $code: $(grep -E '^error' -A 3 <<<"$out" | head -n 8)"

# 8b. Round 2, D1 ruled P: the sink is generic over the record it posts and the narrow
# EventRecord has exactly its seven fields (tests/nw32a/shape.rs, built against the
# dashboard feature, posting to its own capture on 127.0.0.1:0 with a cleared environment).
shape="$CARGO_TARGET_DIR/debug/nw32a-shape"; rm -f "$shape"
out=$(cd "$ws" && cargo_ build -j 2 --bin nw32a-shape 2>&1); code=$?
[ $code = 0 ] && [ -x "$shape" ] && { out=$(env -i PATH="$PATH" timeout 60 "$shape" 2>&1); code=$?; }
report record_shape "$([ $code = 0 ] && grep -qx 'NW32A record_shape PASS' <<<"$out"; echo $?)" "exit $code: $(grep -E '^error|^NW32A' -A 3 <<<"$out" | head -n 8 | cut -c1-600)"

# 9. The bootnode binary: the lane's moirai-bootnode, or NW32A_BOOTNODE_BIN.
if [ -n "${NW32A_BOOTNODE_BIN:-}" ]; then
  notrun lane_bootnode "NW32A_BOOTNODE_BIN=$NW32A_BOOTNODE_BIN"; bootnode=$NW32A_BOOTNODE_BIN
else
  bootnode="$CARGO_TARGET_DIR/debug/moirai-bootnode"; rm -f "$bootnode"
  out=$(cargo_ build -j 2 --locked -p moirai-bootnode --bin moirai-bootnode 2>&1); code=$?
  report bootnode_builds "$([ $code = 0 ] && [ -x "$bootnode" ]; echo $?)" "exit $code: $(grep -E '^error' <<<"$out" | head -n 2)"
fi

# 10. End to end, in a network namespace with only loopback (moirai-bootnode binds
# 0.0.0.0), under nodes.lock, 420 s at most.
if [ "$built" != 0 ] || [ ! -x "$bootnode" ]; then
  report e2e 1 "not run: no node or no bootnode binary"
else
  [ -n "${NW32A_ONLY:-}" ] && notrun all_phases "NW32A_ONLY=$NW32A_ONLY"
  out=$(env NW32A_NODE_BIN="$node" NW32A_REF_BIN="$REF_BIN" NW32A_BOOTNODE_BIN="$bootnode" NW32A_DIR="$SCRATCH/run" \
    flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" timeout 420 unshare -rn sh -c 'ip link set lo up && exec "$0"' "$e2e" 2>&1); code=$?
  echo "$out" | grep -E '^NW32A ' | grep -v 'E2E OK' | cut -c1-900 | sed 's/^/  /'
  [ $code = 2 ] && { echo "SETUP: the e2e reported a set-up failure"; exit 2; }
  report e2e "$([ $code = 0 ] && [ "$(grep -E '^NW32A' <<<"$out" | tail -n 1)" = "NW32A E2E OK" ]; echo $?)" "exit $code"
fi

# 11. The crate the node was built from is arachne-cli 693dcb2's output, generated again.
out=$(generate "$SCRATCH/gen-again" 2>&1 && diff -r "$gen" "$SCRATCH/gen-again" 2>&1); code=$?
report generated_crate_is_arachne_output "$code" "$(head -n 3 <<<"$out")"

# 12. README.md changes only inside its "Network stack (moirai-netstack)" section.
python3 -I - "$BASE" <<'PY' || fail=1
import subprocess, sys
old = subprocess.run(["git", "show", f"{sys.argv[1]}:README.md"], check=True, capture_output=True, text=True).stdout
with open("README.md", encoding="utf-8") as f: new = f.read()
def sections(text):
    out, cur = {}, "(preamble)"
    for line in text.splitlines():
        if line.startswith("## "): cur = line
        out.setdefault(cur, []).append(line)
    return out
NET = "## Network stack (moirai-netstack)"
o, n = sections(old), sections(new)
why = [] if list(o) == list(n) else [f"headings {list(n)}"]
why += [f"{h} changed" for h in o if h != NET and o[h] != n.get(h)]
print(f"FAIL readme: {'; '.join(why)}" if why else "PASS readme")
sys.exit(bool(why))
PY

# 13. rustfmt on every .rs file changed since a0165bd in the netstack crates' src.
files=$(changes . | grep -E '^moirai-netstack[a-z-]*/src/.*\.rs$' | while read -r f; do [ -f "$f" ] && echo "$f"; done)
out=$( [ -z "$files" ] || rustfmt --check --edition 2024 $files 2>&1); code=$?
report fmt "$code" "$(head -n 3 <<<"$out")"

echo "NW32A_GATE fail=$fail override=$override"
[ $fail = 0 ] && [ $override = 0 ]
