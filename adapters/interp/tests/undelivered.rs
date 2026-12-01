//! NW.46 oracle (vault spec/items/NW.46.md), port level: moirai-netstack-interp
//! answers `ReplicaPort::undelivered` with the meaning moirai-netstack/src/port.rs
//! gives it: the entries of a peer's frontier naming events this replica has not
//! delivered, the highest sequence per replica id, and nothing for a frontier it
//! covers. The frontier is handed over as model_node hands it, through the
//! peer's `sync_body` and this replica's `frontier_in`. Expected leads are
//! written by hand from the ops each replica took. Plus NW.31m's in-process
//! one-sided pause and resume on three interpreted-model nodes over
//! DirectTransport (sockets on 127.0.0.1:0; run under nodes.lock, tests/nw46/gate.sh).

#[path = "../../../tests/nw31m/cases.rs"]
mod cases;
#[path = "nw31p/common.rs"]
mod common;

use common::{LOG, MEMBERS, json, open_op, put};
use moirai_netstack::{LogId, ReplicaFactory, ReplicaPort};
use moirai_netstack_interp::{InterpReplica, installed};
use serde_json::Value;

fn ops() -> Vec<Value> {
    [
        ("k1", 'a'),
        ("k2", 'b'),
        ("k3", 'c'),
        ("k4", 'd'),
        ("k5", 'e'),
        ("k6", 'f'),
    ]
    .map(|(k, c)| json(&put(k, c)))
    .to_vec()
}

fn open(id: &str) -> InterpReplica {
    let members: Vec<String> = MEMBERS.map(String::from).to_vec();
    installed(open_op()).open(LOG, id, &members)
}

/// What `me` answers for `peer`'s frontier, as model_node asks it, sorted by id.
fn undelivered(me: &InterpReplica, peer: &InterpReplica) -> Result<Vec<(String, u64)>, String> {
    let log = LogId::parse(LOG).expect("a log id");
    let mut leads = me.undelivered(&me.frontier_in(&peer.sync_body(&log)))?;
    leads.sort();
    Ok(leads)
}

fn submit(replica: &mut InterpReplica, op: &Value) -> Value {
    replica.submit(op.clone()).expect("a valid op is accepted")
}

fn take(replica: &mut InterpReplica, from: &str, event: Value) {
    replica
        .apply_remote(from, event)
        .expect("a valid event is taken");
}

/// ann holds her op 1. bob holds ann's op, his own two and cy's one: the leads
/// are bob at 2 and cy at 1, never ann. dee, outside the member list (so her
/// table orders the replicas differently), holds ann's op and two of her own:
/// the lead is dee at 2.
#[test]
fn undelivered_names_the_missing_leads_of_a_frontier_ahead() {
    let ops = ops();
    let mut ann = open("ann");
    let from_ann = submit(&mut ann, &ops[0]);

    let mut bob = open("bob");
    take(&mut bob, "ann", from_ann.clone());
    submit(&mut bob, &ops[1]);
    submit(&mut bob, &ops[2]);
    let mut cy = open("cy");
    let from_cy = submit(&mut cy, &ops[3]);
    take(&mut bob, "cy", from_cy);
    assert_eq!(
        undelivered(&ann, &bob),
        Ok(vec![("bob".to_string(), 2), ("cy".to_string(), 1)]),
        "bob's frontier holds bob's ops 1-2 and cy's op 1, which ann has not delivered"
    );

    let mut dee = open("dee");
    take(&mut dee, "ann", from_ann);
    submit(&mut dee, &ops[4]);
    submit(&mut dee, &ops[5]);
    assert_eq!(
        undelivered(&ann, &dee),
        Ok(vec![("dee".to_string(), 2)]),
        "dee's frontier, under a member table in another order, holds dee's ops 1-2 that ann lacks"
    );
}

/// ann holds her ops 1-2 and bob's op 1. Her own frontier, an empty replica's,
/// bob's after his op 1 alone (a lagging peer), and dee's holding ann's op 1
/// under a member table in another order are all covered: no lead.
#[test]
fn undelivered_is_empty_for_a_frontier_it_covers() {
    let ops = ops();
    let mut ann = open("ann");
    let first = submit(&mut ann, &ops[0]);
    submit(&mut ann, &ops[1]);
    let mut bob = open("bob");
    let from_bob = submit(&mut bob, &ops[2]);
    take(&mut ann, "bob", from_bob);
    let mut dee = open("dee");
    take(&mut dee, "ann", first);

    for (what, peer) in [
        ("ann's own", &ann),
        ("an empty", &open("cy")),
        ("a lagging", &bob),
        ("a reordered table's", &dee),
    ] {
        assert_eq!(
            undelivered(&ann, peer),
            Ok(vec![]),
            "{what} frontier holds nothing ann lacks"
        );
    }
}

/// NW.31m's schedule: ann pauses bob (bob does not pause ann), all three write,
/// ann resumes bob; every write ends on every node and the exchange ends.
#[test]
fn interp_one_sided_pause_then_resume() {
    cases::one_sided_pause_then_resume(|| installed(open_op()), &ops());
}
