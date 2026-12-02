#!/usr/bin/env bash
# NW.31p gate (vault spec/items/NW.31p.md). Five checks, each PASS or FAIL:
#  1 change_set: since 66a19fb only the new crate adapters/interp, the source
#    of moirai-netstack (its wire v1 files excepted), moirai-netstack-node and
#    adapters/crdt, their two manifests, the root Cargo.toml (one added member
#    line), Cargo.lock and README.md change; the oracle is as at its commit.
#  2 lock_keeps_every_66a19fb_entry: no package of 66a19fb's lock is lost or
#    moved to another version.
#  3 oracle_tests: every test of the NW.31p oracle passes, by name (32 since
#    round 2).
#  4 regression_by_name: every netstack test that passed at 66a19fb
#    (base-66a19fb-names.txt) passes.
#  5 fmt: cargo fmt --check on the new crate, rustfmt --check on every changed
#    .rs file.
# Exit 0 only when all pass, 1 when one fails, 2 on a set-up error. Takes
# cargo.lock and then nodes.lock itself: never wrap it in either.
set -uo pipefail
export LC_ALL=C CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT" || exit 2
LOCKS=$HOME/.cache/cea-crdt-scratch
OUT=${NW31P_OUT:-$LOCKS/NW.31p/gate}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$LOCKS/NW.31p/target}
BASE=66a19fb
SPEC=${NW31P_SPEC:-$(git log -1 --format=%H -- tests/nw31p/gate.sh)}
mkdir -p "$OUT" || exit 2
free=$(df --output=avail -BG /volatile | tail -n 1 | tr -dc 0-9)
[ "$free" -ge 31 ] || { echo "SETUP: DISK $free GB free on /volatile"; exit 2; }
fail=0
bad() { echo "FAIL $1: $2"; fail=1; }
cargo_nodes() { flock "$LOCKS/cargo.lock" flock "$LOCKS/nodes.lock" nice -n 10 cargo "$@"; }
names() { bash tests/nw31o/names.sh; }

# 1
changed=$( { git diff --name-only "$BASE"; git ls-files --others --exclude-standard; } | sort -u)
allowed='^(adapters/interp/|adapters/crdt/src/|moirai-netstack/src/|moirai-netstack/Cargo.toml$|moirai-netstack-node/src/|moirai-netstack-node/Cargo.toml$|Cargo.toml$|Cargo.lock$|README.md$|tests/nw31p/)'
wire='^moirai-netstack/src/(frame|log_payload|json|log_id)\.rs$'
outside=$(grep -vE "$allowed" <<<"$changed"; grep -E "$wire" <<<"$changed")
root=$(git diff -U0 "$BASE" -- Cargo.toml | grep -E '^[+-]' | grep -vE '^(\+\+\+|---) ')
oracle=$( { git diff --name-only "$SPEC" -- adapters/interp/tests tests/nw31p; git ls-files --others --exclude-standard -- adapters/interp/tests tests/nw31p; } | sort -u)
if [ -n "$(echo -n "$outside" | tr -d '[:space:]')" ]; then bad change_set "outside the scope: $(echo $outside | head -c 600)"
elif [ "$root" != '+    "adapters/interp",' ]; then bad change_set "root Cargo.toml: $(echo $root | head -c 400)"
elif [ -n "$oracle" ]; then bad change_set "oracle changed since $SPEC: $(echo $oracle | head -c 400)"
else echo "PASS change_set"; fi

# 2
entries() { awk '/^name = /{n=$3} /^version = /{print n, $3}' | sort -u; }
lost=$(comm -23 <(git show "$BASE:Cargo.lock" | entries) <(entries < Cargo.lock))
if [ -z "$lost" ]; then echo "PASS lock_keeps_every_66a19fb_entry"; else bad lock_keeps_every_66a19fb_entry "$(echo $lost | head -c 400)"; fi

# 3
cargo_nodes test -j 2 --locked --no-fail-fast -p moirai-netstack-interp --tests -- --test-threads=1 > "$OUT/oracle.log" 2>&1
echo "oracle cargo exit $?"
got=$(names < "$OUT/oracle.log" | awk '{print $1, $NF}' | sort -u)
want=$(sort -u <<'EOF'
nw31p_contract nw31p_contract_exchange_converges
nw31p_contract nw31p_contract_refusal_with_cause
nw31p_contract nw31p_contract_has_history
nw31p_contract nw31p_contract_batch_stops_at_first_refusal
nw31p_contract nw31p_contract_progress_counts
nw31p_contract nw31p_contract_three_nodes_converge
nw31p_contract nw31p_contract_catch_up_after_pause
nw31p_contract nw31p_contract_late_joiner_with_transfer_offered
nw31p_contract nw31p_contract_foreign_log_filtered
nw31p_contract nw31p_contract_returning_member_refused_with_transfer_offered
nw31p_contract nw31p_contract_batch_stale_refusal
nw31p_frames nw31p_frames_and_reads_equal_model_node
nw31p_frames nw31p_frames_joiner_outside_members_equal_model_node
nw31p_intake nw31p_intake_event_invalid_id_refused
nw31p_intake nw31p_intake_batch_invalid_id_refused
nw31p_intake nw31p_intake_sync_request_invalid_id_refused
nw31p_intake nw31p_intake_snapshot_invalid_id_refused
nw31p_intake nw31p_intake_transferred_log_invalid_id_refused
nw31p_deep nw31p_deep_body_at_the_bound_is_taken
nw31p_refusals nw31p_refusal_m1_row_outsider
nw31p_refusals nw31p_refusal_m2_outbox_id_outsider
nw31p_refusals nw31p_refusal_m3_outbox_version_outsider
nw31p_refusals nw31p_refusal_m4_stable_outsider
nw31p_refusals nw31p_refusal_m5_log_event_id_outsider
nw31p_refusals nw31p_refusal_p1_row_appended_outsider_origin
nw31p_refusals nw31p_refusal_p2_row_member_inserted
nw31p_refusals nw31p_refusal_p3_outbox_version_member_inserted
nw31p_refusals nw31p_refusal_s1_rows_short
nw31p_refusals nw31p_refusal_s2_rows_long
nw31p_refusals nw31p_refusal_s3_rows_swapped
nw31p_refusals nw31p_refusal_s4_outbox_version_origin
nw31p_refusals nw31p_refusal_g1_log_event_id_index
EOF
)
missing=$(comm -23 <(echo "$want") <(echo "$got"))
if [ -z "$missing" ]; then echo "PASS oracle_tests ($(echo "$want" | wc -l) of $(echo "$want" | wc -l))"
else bad oracle_tests "$(echo "$missing" | grep -c .) of $(echo "$want" | wc -l) not ok: $(echo $missing | head -c 1500)"; fi

# 4
cargo_nodes test -j 2 --locked --no-fail-fast -p moirai-netstack -p moirai-netstack-transport -p moirai-netstack-node -p moirai-netstack-testkit -p moirai-netstack-http -p moirai-netstack-start -p moirai-netstack-crdt -- --test-threads=1 > "$OUT/regression.log" 2>&1
echo "regression cargo exit $?"
names < "$OUT/regression.log" > "$OUT/regression-names.txt"
lost=$(comm -23 tests/nw31p/base-66a19fb-names.txt "$OUT/regression-names.txt")
if [ -z "$lost" ]; then echo "PASS regression_by_name ($(wc -l < tests/nw31p/base-66a19fb-names.txt) names)"
else bad regression_by_name "$(echo "$lost" | grep -c .) lost: $(echo $lost | head -c 800)"; fi

# 5
rs=$(grep -E '^(moirai-netstack|moirai-netstack-node|adapters/crdt)/src/.*\.rs$' <<<"$changed")
fmt=$(cargo fmt --check -p moirai-netstack-interp 2>&1; [ -z "$rs" ] || rustfmt --edition 2024 --check $rs 2>&1)
if [ -z "$fmt" ]; then echo "PASS fmt"; else bad fmt "$(echo $fmt | head -c 400)"; fi

[ "$fail" = 0 ] && { echo "GATE PASS"; exit 0; }
echo "GATE FAIL"; exit 1
