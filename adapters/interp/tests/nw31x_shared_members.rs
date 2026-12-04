//! NW.31x oracle, the member table (vault spec/items/NW.31x.md): a node that
//! hosts two logs keeps one member table for both, as model_node's node code
//! does (moirai-network's GenericNode at b35602e, one interner per node), so a
//! member admitted on one log is named in the other log's frames too.
//!
//! The candidate is moirai-netstack-node's `Node` over
//! `moirai_netstack_interp::factory()`; the reference is
//! `GenericNode<ModelLog>`, both in process on nw31p's recording transports.
//! Every frame and every read of both logs must be byte-equal.

#[path = "nw31p/common.rs"]
mod common;
#[path = "nw31p/net.rs"]
mod net;
#[path = "nw31p/world.rs"]
mod world;

use common::{LOG, OTHER, json, open_op, put};
use moirai_interp::{ModelLog, ModelOp};
use moirai_netstack::{ReplicaFactory, ReplicaPort};
use moirai_network::query::QueryableLog;
use serde_json::Value;
use world::{
    Candidate, Line, Reference, Spec, World, assert_same, deliver, hello, read, state_request, take,
};

static PAIR: [&str; 2] = ["ann", "bob"];
static NODES: [(&str, &[&str]); 3] = [("ann", &PAIR), ("bob", &PAIR), ("dee", &["dee"])];

/// A world whose nodes also host a second log.
trait TwoLogs: World {
    fn host_other(&mut self);
    fn apply_other(&mut self, i: usize, op: &ModelOp);
    fn reads_other(&self, i: usize) -> Value;
}

impl TwoLogs for Reference {
    fn host_other(&mut self) {
        let other = moirai_network::log_id::LogId::parse(OTHER).expect("a log id");
        for node in &mut self.nodes {
            node.host_log(other.clone())
                .expect("the second log is hosted");
        }
    }
    fn apply_other(&mut self, i: usize, op: &ModelOp) {
        let other = moirai_network::log_id::LogId::parse(OTHER).expect("a log id");
        let r = self.nodes[i].apply_op_to(&other, op.clone());
        assert!(r.success, "reference: {}", r.message);
    }
    fn reads_other(&self, i: usize) -> Value {
        let other = moirai_network::log_id::LogId::parse(OTHER).expect("a log id");
        let replica = self.nodes[i].hosted(&other).expect("hosted");
        serde_json::json!([
            ModelLog::query_state_json(replica),
            ModelLog::query_identified_state_json(replica),
        ])
    }
}

impl<F: ReplicaFactory> TwoLogs for Candidate<F> {
    fn host_other(&mut self) {
        let other = moirai_netstack::LogId::parse(OTHER).expect("a log id");
        for node in &mut self.nodes {
            node.host_log(other.clone())
                .expect("the second log is hosted");
        }
    }
    fn apply_other(&mut self, i: usize, op: &ModelOp) {
        let other = moirai_netstack::LogId::parse(OTHER).expect("a log id");
        let r = self.nodes[i].apply_op_to(&other, json(op));
        assert!(r.success, "candidate: {}", r.message);
    }
    fn reads_other(&self, i: usize) -> Value {
        let other = moirai_netstack::LogId::parse(OTHER).expect("a log id");
        let replica = self.nodes[i].hosted(&other).expect("hosted");
        serde_json::json!([replica.read_state(), replica.read_identified()])
    }
}

/// dee joins the default log by state transfer from ann and writes there;
/// ann and bob then write on the second log, which dee never joined.
fn transcript(w: &mut dyn TwoLogs) -> Vec<Line> {
    let mut t: Vec<Line> = Vec::new();
    w.host_other();
    // ann opens both models; bob takes both Installs.
    w.apply(0, &open_op());
    w.apply_other(0, &open_op());
    let installs = take(w, &mut t, "installs", 0);
    deliver(w, 0, 1, &installs);
    take(w, &mut t, "installs taken", 1);
    // dee, in no table, asks ann for the default log and adopts it.
    w.ask(2, "ann");
    w.handle(0, "dee", &state_request("dee", LOG));
    let transfer = take(w, &mut t, "state response", 0);
    deliver(w, 0, 2, &transfer);
    let after = take(w, &mut t, "state adopted", 2);
    deliver(w, 2, 0, &after);
    let answer = take(w, &mut t, "joiner sync answer", 0);
    deliver(w, 0, 2, &answer);
    take(w, &mut t, "joiner sync answer taken", 2);
    // ann admitted dee on the default log; her next write on the second log.
    w.apply_other(0, &put("o1", 'a'));
    let o1 = take(w, &mut t, "ann writes the second log", 0);
    deliver(w, 0, 1, &o1);
    take(w, &mut t, "second log op taken", 1);
    // dee writes the default log; bob learns dee from that Event alone.
    w.apply(2, &put("k1", 'd'));
    let k1 = take(w, &mut t, "joiner op", 2);
    deliver(w, 2, 0, &k1);
    deliver(w, 2, 1, &k1);
    take(w, &mut t, "joiner op taken", 0);
    take(w, &mut t, "joiner op taken", 1);
    w.apply_other(1, &put("o2", 'b'));
    let o2 = take(w, &mut t, "bob writes the second log", 1);
    deliver(w, 1, 0, &o2);
    take(w, &mut t, "second log op taken", 0);
    // bob hears ann's Hello and asks her for both logs; she answers.
    w.handle(1, "ann", &hello("ann"));
    let sync = take(w, &mut t, "sync request", 1);
    deliver(w, 1, 0, &sync);
    let answer = take(w, &mut t, "sync answer", 0);
    deliver(w, 0, 1, &answer);
    take(w, &mut t, "sync answer taken", 1);
    for i in 0..3 {
        read(w, &mut t, "read", i);
        let reads = w.reads_other(i);
        t.push(("read second log".to_string(), w.id(i), reads));
    }
    t
}

fn frames_of(t: &[Line], step: &str) -> String {
    t.iter()
        .filter(|(s, _, _)| s == step)
        .map(|(_, _, v)| v.to_string())
        .collect()
}

#[test]
fn nw31x_sibling_logs_share_one_member_table_as_model_node() {
    let spec: &Spec = &NODES;
    let reference = transcript(&mut Reference::with(spec));
    // Set-up: in the reference, both second-log writes name dee, a member
    // only the default log admitted.
    for step in ["ann writes the second log", "bob writes the second log"] {
        let frames = frames_of(&reference, step);
        assert!(
            frames.contains("dee"),
            "set-up: the reference's {step} frame does not name dee: {frames}"
        );
    }
    let candidate = transcript(&mut Candidate::with(moirai_netstack_interp::factory, spec));
    assert_same(&candidate, &reference);
}
