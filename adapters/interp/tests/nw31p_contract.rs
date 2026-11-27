//! NW.31p oracle, part C (vault spec/items/NW.31p.md): the netstack contract
//! (moirai-netstack-testkit, the port-level and node-level cases) on
//! interpreted-model replicas through moirai-netstack-interp, state transfer
//! included. A ModelLog takes no instance operation before its table is in
//! force, so the contract's fresh replicas come from `installed`: every
//! replica opened with the table of one `Install` and nothing delivered.
//! `port_defaults` is left out: these replicas offer a snapshot and serve an
//! identified read, as NW.31k re-ruled it for moirai-netstack-crdt.
//!
//! Sockets on 127.0.0.1:0; run under nodes.lock (tests/nw31p/gate.sh).

#[path = "nw31p/common.rs"]
mod common;

use common::{json, open_op, put};
use moirai_netstack_interp::installed;
use moirai_netstack_testkit::contract::{self, Inputs};
use moirai_netstack_testkit::contract_node::{self, Transfer};
use serde_json::json;

fn inputs() -> Inputs {
    Inputs {
        ops: [
            ("k1", 'a'),
            ("k2", 'b'),
            ("k3", 'c'),
            ("k4", 'd'),
            ("k5", 'e'),
            ("k6", 'f'),
        ]
        .map(|(k, c)| json(&put(k, c)))
        .to_vec(),
        // The table is in force already, so a second `Install` is refused.
        refused_op: json(&open_op()),
        malformed_remote: json!({ "nw31p": "not a payload" }),
    }
}

macro_rules! port {
    ($($name:ident: $case:ident;)*) => {$(
        #[test]
        fn $name() {
            contract::$case(&mut installed(open_op()), &inputs());
        }
    )*};
}

port! {
    nw31p_contract_exchange_converges: exchange_converges;
    nw31p_contract_refusal_with_cause: refusal_with_cause;
    nw31p_contract_has_history: has_history;
    nw31p_contract_batch_stops_at_first_refusal: batch_stops_at_first_refusal;
    nw31p_contract_progress_counts: progress_counts;
}

fn make() -> impl moirai_netstack::ReplicaFactory {
    installed(open_op())
}

#[test]
fn nw31p_contract_three_nodes_converge() {
    contract_node::three_nodes_converge(make, &inputs());
}
#[test]
fn nw31p_contract_catch_up_after_pause() {
    contract_node::catch_up_after_pause(make, &inputs());
}
#[test]
fn nw31p_contract_late_joiner_with_transfer_offered() {
    assert_eq!(
        contract_node::late_joiner(make, &inputs()),
        Transfer::Offered
    );
}
#[test]
fn nw31p_contract_foreign_log_filtered() {
    contract_node::foreign_log_filtered(make, &inputs());
}
#[test]
fn nw31p_contract_returning_member_refused_with_transfer_offered() {
    assert_eq!(
        contract_node::returning_member_refused(make, &inputs()),
        Transfer::Offered
    );
}
#[test]
fn nw31p_contract_batch_stale_refusal() {
    contract_node::batch_stale_refusal(make, &inputs());
}
