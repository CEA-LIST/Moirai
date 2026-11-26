#!/usr/bin/env bash
# NW.31n gate (vault spec/items/NW.31n.md): a Zenoh node that dials its peers
# after build hands each frame on once (DT.164a7's tag filter, ported to
# moirai-netstack-transport). Checks, each printed PASS or FAIL. Exit 0 only
# when all pass, 2 on a set-up error.
set -uo pipefail
export LC_ALL=C
export CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
# No debug info: the Zenoh build is large and the disk is short; nothing reads it.
export CARGO_PROFILE_DEV_DEBUG=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
BASE=7661da2
LOCKS=${NW31N_LOCKS:-$HOME/.cache/cea-crdt-scratch}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$HOME/.cache/cea-crdt-scratch/NW.31n/target}
SCRATCH=${NW31N_SCRATCH:-$HOME/.cache/cea-crdt-scratch/NW.31n/gate}
ORACLE=(tests/nw31n moirai-netstack-transport/tests/nw31n_dedup.rs)
NEW_TESTS=(
  "tests/nw31n_dedup.rs nw31n_dialled_nodes_hand_on_each_frame_once"
  "tests/nw31n_dedup.rs nw31n_every_put_carries_a_tag_and_the_payload_is_wire_v1"
  "tests/nw31n_dedup.rs nw31n_a_repeated_tag_is_dropped_and_the_memory_is_bounded"
  "tests/nw31n_dedup.rs nw31n_equal_tags_of_two_senders_are_both_handed_on"
  "tests/nw31n_dedup.rs nw31n_untagged_frames_are_always_handed_on"
)
# NW.31m's gate, every check but its change set (this item's paths are not its).
NW31M_KEEP=(oracle_unchanged wire_v1_unchanged_port_additive lock_packages_unchanged ask_back_oracle_tests existing_tests_green_by_name nw31k_gate_kept_checks e2e_one_sided_pause_generated_nodes readme_names_the_ask_back fmt)
cargo_() { flock "$LOCKS/cargo.lock" nice -n 10 cargo "$@"; }
cargo_nodes() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
fail=0
report() { if [ "$2" = 0 ]; then echo "PASS $1"; else echo "FAIL $1${3:+: $3}"; fail=1; fi; }
cd "$ROOT" || exit 2
git cat-file -e "$BASE^{commit}" || { echo "SETUP: $BASE is not in this repository"; exit 2; }
mkdir -p "$SCRATCH" "$CARGO_TARGET_DIR" || exit 2
changes() { { git diff --name-only "$BASE" -- "$@"; git status --porcelain --untracked-files=all -- "$@" | cut -c4-; } | sort -u; }

# 1. The change set since 7661da2 stays in moirai-netstack-transport/src and
# README.md, beside the oracle's files: wire v1 (moirai-netstack), every other
# crate, every manifest and Cargo.lock are untouched.
stray=$(changes . | grep -Ev '^(moirai-netstack-transport/src/|tests/nw31n/|moirai-netstack-transport/tests/nw31n_dedup\.rs$|README\.md$)')
report change_set_in_scope "$([ -z "$stray" ]; echo $?)" "$(echo $stray)"

# 2. The oracle files: unchanged since the latest oracle commit of this gate
# (subject "NW.31n oracle"; the spec names it).
first=$(git log -n 1 --format=%H -E --grep='^NW\.31n oracle' -- tests/nw31n/gate.sh)
if [ -z "$first" ]; then
  report oracle_unchanged 1 "no NW.31n oracle commit of tests/nw31n/gate.sh"
else
  changed=$(git diff --name-only "$first" -- "${ORACLE[@]}"; git status --porcelain --untracked-files=all -- "${ORACLE[@]}")
  report oracle_unchanged "$([ -z "$changed" ]; echo $?)" "$(echo $changed)"
fi

# 3. The transport crate's tests in one run: the oracle's 5 by name, every
# test of tests/nw31n/baseline-transport-tests.txt (each test ok at 7661da2,
# by file and name) still ok, nothing failing.
out=$(cargo_ test -j 2 --locked -p moirai-netstack-transport --no-run 2>&1); code=$?
[ $code = 0 ] || { echo "$out" > "$SCRATCH/build.log"; report dedup_oracle_tests 1 "the transport crate's tests do not build (exit $code): $(echo "$out" | grep -E '^error' | head -n 2)"; }
if [ $code = 0 ]; then
  out=$(cargo_nodes test -j 2 --locked --no-fail-fast -p moirai-netstack-transport -- --test-threads=1 2>&1); code=$?
  echo "$out" > "$SCRATCH/transport-tests.log"
  oks=$(echo "$out" | awk '/^ *Running / {f=$2} /^ *Doc-tests / {f="doc:"$2} /^test .* \.\.\. ok$/ {print f, $2}' | sort -u)
  missing=""; for t in "${NEW_TESTS[@]}"; do echo "$oks" | grep -qxF "$t" || missing+=" ${t#* }"; done
  report dedup_oracle_tests "$([ -z "$missing" ]; echo $?)" "not ok:$missing $(echo "$out" | grep -E 'panicked|NW31N' | head -n 6)"
  lost=$(comm -23 tests/nw31n/baseline-transport-tests.txt <(echo "$oks"))
  report transport_tests_green_by_name "$([ $code = 0 ] && [ -z "$lost" ]; echo $?)" "exit $code; not ok: $(echo $lost | head -c 400)"
else
  report transport_tests_green_by_name 1 "not run: no build"
fi

# 4. NW.31m's gate, its checks but the change set: each named one PASS, and no
# FAIL line but its change set. Inside it: the 148 netstack tests by name,
# NW.31k's gate (NW.31j's with it) and the generated-node e2e over the router.
out=$(NW31M_SCRATCH="$SCRATCH/nw31m" NW31M_LOCKS="$LOCKS" bash tests/nw31m/gate.sh 2>&1); code=$?
echo "$out" > "$SCRATCH/nw31m-gate.log"
echo "$out" | grep -E '^(PASS|FAIL|SETUP)' | sed 's/^/  nw31m: /'
if [ $code = 2 ]; then
  report nw31m_gate_kept_checks 1 "set-up failed: $(echo "$out" | grep -E '^SETUP' | head -n 2)"
else
  bad=""; for check in "${NW31M_KEEP[@]}"; do echo "$out" | grep -qx "PASS $check" || bad+=" $check"; done
  other=$(echo "$out" | grep -E '^FAIL ' | grep -v '^FAIL change_set_in_scope' | cut -c1-160)
  report nw31m_gate_kept_checks "$([ -z "$bad" ] && [ -z "$other" ]; echo $?)" "not PASS:$bad; other FAIL: $(echo $other)"
fi

# 5. README changes only in its Network stack section, and the lines added
# there name the attachment and say the payload is unchanged.
python3 -I - "$BASE" <<'PY' || fail=1
import re, subprocess, sys
base = sys.argv[1]
old = subprocess.run(["git", "show", f"{base}:README.md"], check=True, capture_output=True, text=True).stdout
with open("README.md", encoding="utf-8") as f: new = f.read()
def sections(text):
    out, cur = {}, "(preamble)"
    for line in text.splitlines():
        if line.startswith("## "): cur = line
        out.setdefault(cur, []).append(line)
    return out
NET = "## Network stack (moirai-netstack)"
os_, ns = sections(old), sections(new)
why = []
if list(os_) != list(ns): why.append(f"headings {list(ns)}")
why += [f"{h} changed" for h in os_ if h != NET and os_[h] != ns.get(h)]
added = "\n".join(l for l in ns.get(NET, []) if l not in os_.get(NET, []))
for word, pattern in [("the attachment", r"attachment"), ("the unchanged payload", r"payload|wire v1")]:
    if not re.search(pattern, added, re.I): why.append(f"the lines added to the Network stack section do not name {word}")
print(f"FAIL readme_names_the_tag: {'; '.join(why)}" if why else "PASS readme_names_the_tag")
sys.exit(bool(why))
PY

# 6. Formatting: every Rust file changed since 7661da2 is rustfmt-clean at the defaults.
unclean=""
for f in $(changes moirai-netstack-transport | grep '\.rs$'); do
  [ -f "$f" ] || continue
  rustfmt --check --edition 2024 "$f" >/dev/null 2>&1 || unclean+=" $f"
done
report fmt "$([ -z "$unclean" ]; echo $?)" "$unclean"

echo "NW31N_GATE fail=$fail"
exit $fail
