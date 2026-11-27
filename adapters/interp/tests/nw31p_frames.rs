//! NW.31p oracle, part F (vault spec/items/NW.31p.md): the frames an
//! interpreted-model node on the netstack library sends equal, byte for byte,
//! the frames model_node's own node code sends for the same script, and every
//! read equals the reference's at each checkpoint.
//!
//! The reference is moirai-network's `GenericNode<ModelLog>` at 66a19fb with
//! state transfer and the state query enabled, as model_node enables them;
//! the candidate is moirai-netstack-node's `Node` over
//! `moirai_netstack_interp::factory()`, which opens empty logs as model_node
//! hosts one before its `Install` arrives. Both run in process over a
//! recording transport: each frame is `serde_json::to_string` of the frame,
//! the bytes `write_frame` puts on a direct or relay link and a Zenoh put's
//! payload (a Zenoh attachment is not frame data and is not compared). Frames
//! are delivered by hand, in the order sent, so the script is deterministic.
//! No answerer is given a frontier showing a lead it lacks, so the ask-back
//! (NW.31m) never fires on either side.

#[path = "nw31p/common.rs"]
mod common;
#[path = "nw31p/net.rs"]
mod net;

use std::rc::Rc;

use common::{LOG, MEMBERS, OTHER, json, open_op, put};
use moirai_interp::{ModelLog, ModelOp};
use moirai_netstack::{ReplicaFactory, ReplicaPort};
use moirai_netstack_node::Node;
use moirai_network::generic::GenericNode;
use moirai_network::query::QueryableLog;
use net::{Out, RecNet};
use serde_json::Value;

struct RecRef {
    me: String,
    out: Out,
}

impl moirai_network::transport::CrdtTransport for RecRef {
    type Op = ModelOp;
    fn local_id(&self) -> &String {
        &self.me
    }
    fn send(
        &mut self,
        peer: &String,
        msg: moirai_network::transport::TransportMessage<ModelOp>,
    ) -> moirai_network::transport::TransportResult<()> {
        let text = serde_json::to_string(&msg).expect("a frame serializes");
        self.out.borrow_mut().push((peer.clone(), text));
        Ok(())
    }
    fn broadcast(
        &mut self,
        msg: moirai_network::transport::TransportMessage<ModelOp>,
    ) -> moirai_network::transport::TransportResult<()> {
        let text = serde_json::to_string(&msg).expect("a frame serializes");
        self.out.borrow_mut().push(("*".to_string(), text));
        Ok(())
    }
    #[allow(clippy::type_complexity)]
    fn try_recv(
        &mut self,
    ) -> moirai_network::transport::TransportResult<
        Option<(String, moirai_network::transport::TransportMessage<ModelOp>)>,
    > {
        Ok(None)
    }
    fn peers(&self) -> Vec<moirai_network::transport::PeerInfo> {
        Vec::new()
    }
    fn is_connected(&self, _: &String) -> bool {
        true
    }
    fn pause_peer(&mut self, _: &String) -> moirai_network::transport::TransportResult<()> {
        Ok(())
    }
    fn resume_peer(&mut self, _: &String) -> moirai_network::transport::TransportResult<()> {
        Ok(())
    }
    fn pause_all(&mut self) -> moirai_network::transport::TransportResult<()> {
        Ok(())
    }
    fn resume_all(&mut self) -> moirai_network::transport::TransportResult<()> {
        Ok(())
    }
    fn buffered_count(&self, _: &String) -> usize {
        0
    }
    fn accept_connections(&mut self) -> moirai_network::transport::TransportResult<Vec<String>> {
        Ok(Vec::new())
    }
}

/// What the script does to node `i` of a world.
trait World {
    fn apply(&mut self, i: usize, op: &ModelOp);
    fn batch(&mut self, i: usize, ops: &[ModelOp]);
    /// Hand node `i` one frame's JSON, as if `from` sent it.
    fn handle(&mut self, i: usize, from: &str, frame: &str);
    /// The frames node `i` sent since the last call.
    fn out(&mut self, i: usize) -> Vec<(String, String)>;
    /// The default and the identified read of node `i`.
    fn reads(&self, i: usize) -> Value;
}

struct Reference {
    nodes: Vec<GenericNode<ModelLog, RecRef>>,
    outs: Vec<Out>,
    log: moirai_network::log_id::LogId,
}

impl Reference {
    fn new() -> Self {
        let log = moirai_network::log_id::LogId::parse(LOG).expect("a log id");
        let mut nodes = Vec::new();
        let mut outs = Vec::new();
        for id in MEMBERS {
            let out: Out = Rc::default();
            let rec = RecRef {
                me: id.to_string(),
                out: out.clone(),
            };
            let mut node =
                GenericNode::with_transport_and_log_id(id.to_string(), &MEMBERS, rec, log.clone());
            node.enable_state_query();
            node.enable_state_transfer();
            nodes.push(node);
            outs.push(out);
        }
        Self { nodes, outs, log }
    }
}

impl World for Reference {
    fn apply(&mut self, i: usize, op: &ModelOp) {
        let r = self.nodes[i].apply_op(op.clone());
        assert!(r.success, "reference: {}", r.message);
    }
    fn batch(&mut self, i: usize, ops: &[ModelOp]) {
        let r = self.nodes[i].submit_batch(None, ops.to_vec(), None);
        assert_eq!(r.applied, ops.len(), "reference: {}", r.message);
    }
    fn handle(&mut self, i: usize, from: &str, frame: &str) {
        let msg = serde_json::from_str(frame).expect("the reference decodes the frame");
        self.nodes[i].handle_transport_message(from.to_string(), msg);
    }
    fn out(&mut self, i: usize) -> Vec<(String, String)> {
        std::mem::take(&mut *self.outs[i].borrow_mut())
    }
    fn reads(&self, i: usize) -> Value {
        let replica = self.nodes[i].hosted(&self.log).expect("the log is hosted");
        serde_json::json!([
            ModelLog::query_state_json(replica),
            ModelLog::query_identified_state_json(replica),
        ])
    }
}

struct Candidate<F: ReplicaFactory> {
    nodes: Vec<Node<F, RecNet>>,
    outs: Vec<Out>,
    log: moirai_netstack::LogId,
}

impl<F: ReplicaFactory> Candidate<F> {
    fn new(mut make: impl FnMut() -> F) -> Self {
        let log = moirai_netstack::LogId::parse(LOG).expect("a log id");
        let mut nodes = Vec::new();
        let mut outs = Vec::new();
        for id in MEMBERS {
            let out: Out = Rc::default();
            let rec = RecNet {
                me: id.to_string(),
                out: out.clone(),
            };
            nodes.push(Node::new(
                make(),
                id.to_string(),
                &MEMBERS,
                rec,
                log.clone(),
            ));
            outs.push(out);
        }
        Self { nodes, outs, log }
    }
}

impl<F: ReplicaFactory> World for Candidate<F> {
    fn apply(&mut self, i: usize, op: &ModelOp) {
        let r = self.nodes[i].apply_op(json(op));
        assert!(r.success, "candidate: {}", r.message);
    }
    fn batch(&mut self, i: usize, ops: &[ModelOp]) {
        let r = self.nodes[i].submit_batch(None, ops.iter().map(json).collect(), None);
        assert_eq!(r.applied, ops.len(), "candidate: {}", r.message);
    }
    fn handle(&mut self, i: usize, from: &str, frame: &str) {
        let msg = moirai_netstack::decode_frame(frame.as_bytes())
            .expect("the candidate decodes the frame");
        self.nodes[i].handle_transport_message(from.to_string(), msg);
    }
    fn out(&mut self, i: usize) -> Vec<(String, String)> {
        std::mem::take(&mut *self.outs[i].borrow_mut())
    }
    fn reads(&self, i: usize) -> Value {
        let replica = self.nodes[i].hosted(&self.log).expect("the log is hosted");
        serde_json::json!([replica.read_state(), replica.read_identified()])
    }
}

/// One line of a transcript: the step, the node, and what it sent or read.
type Line = (String, String, Value);

fn hello(id: &str) -> String {
    serde_json::json!({ "type": "Hello", "id": id, "metadata": null }).to_string()
}

fn state_request(id: &str, log: &str) -> String {
    serde_json::json!({ "type": "StateRequest", "id": id, "log_id": log }).to_string()
}

/// The script, run on one world; every frame sent and every read it takes.
fn transcript(w: &mut impl World) -> Vec<Line> {
    let mut t: Vec<Line> = Vec::new();
    let take = |w: &mut dyn World, t: &mut Vec<Line>, step: &str, i: usize| {
        let sent = w.out(i);
        t.push((
            step.to_string(),
            MEMBERS[i].to_string(),
            serde_json::to_value(&sent).expect("frames"),
        ));
        sent
    };
    let deliver = |w: &mut dyn World, from: usize, to: usize, sent: &[(String, String)]| {
        for (dest, frame) in sent {
            if dest == "*" || dest == MEMBERS[to] {
                w.handle(to, MEMBERS[from], frame);
            }
        }
    };
    let read = |w: &dyn World, t: &mut Vec<Line>, step: &str, i: usize| {
        t.push((step.to_string(), MEMBERS[i].to_string(), w.reads(i)));
    };

    // ann opens the model; bob takes the Install, cy stays fresh.
    w.apply(0, &open_op());
    let install = take(w, &mut t, "install", 0);
    deliver(w, 0, 1, &install);
    take(w, &mut t, "install taken", 1);
    // Concurrent writes, one Event each, then a two-op batch at bob.
    w.apply(0, &put("k1", 'a'));
    let e1 = take(w, &mut t, "op", 0);
    w.apply(1, &put("k2", 'b'));
    let e2 = take(w, &mut t, "op", 1);
    w.batch(1, &[put("k3", 'c'), put("k4", 'd')]);
    let b1 = take(w, &mut t, "batch", 1);
    deliver(w, 0, 1, &e1);
    deliver(w, 1, 0, &e2);
    deliver(w, 1, 0, &b1);
    take(w, &mut t, "ops taken", 0);
    take(w, &mut t, "ops taken", 1);
    // bob hears ann's Hello and asks her for a delta; she answers.
    w.handle(1, "ann", &hello("ann"));
    let sync = take(w, &mut t, "sync request", 1);
    deliver(w, 1, 0, &sync);
    let answer = take(w, &mut t, "sync answer", 0);
    deliver(w, 0, 1, &answer);
    take(w, &mut t, "sync answer taken", 1);
    read(w, &mut t, "read", 0);
    read(w, &mut t, "read", 1);
    // cy, fresh, asks ann for a state transfer and adopts it.
    w.handle(0, "cy", &state_request("cy", LOG));
    let transfer = take(w, &mut t, "state response", 0);
    deliver(w, 0, 2, &transfer);
    let after = take(w, &mut t, "state adopted", 2);
    read(w, &mut t, "read after transfer", 2);
    deliver(w, 2, 0, &after);
    let answer = take(w, &mut t, "joiner sync answer", 0);
    deliver(w, 0, 2, &answer);
    take(w, &mut t, "joiner sync answer taken", 2);
    // The joiner writes; its Event reaches ann and bob.
    w.apply(2, &put("k5", 'e'));
    let e5 = take(w, &mut t, "joiner op", 2);
    deliver(w, 2, 0, &e5);
    deliver(w, 2, 1, &e5);
    take(w, &mut t, "joiner op taken", 0);
    take(w, &mut t, "joiner op taken", 1);
    for i in 0..3 {
        read(w, &mut t, "read at the end", i);
    }
    // Refusals: a returning member, and a log ann does not host.
    w.handle(0, "bob", &state_request("bob", LOG));
    take(w, &mut t, "returning member", 0);
    w.handle(0, "bob", &state_request("dee", OTHER));
    take(w, &mut t, "foreign log", 0);
    t
}

fn kinds(t: &[Line]) -> Vec<String> {
    let mut kinds: Vec<String> = t
        .iter()
        .filter_map(|(_, _, v)| v.as_array())
        .flatten()
        .filter_map(|sent| sent.get(1)?.as_str())
        .filter_map(|frame| {
            let v: Value = serde_json::from_str(frame).ok()?;
            Some(v["type"].as_str()?.to_string())
        })
        .collect();
    kinds.sort();
    kinds.dedup();
    kinds
}

#[test]
fn nw31p_frames_and_reads_equal_model_node() {
    let reference = transcript(&mut Reference::new());
    // Set-up: the script reaches every frame type it means to compare.
    assert_eq!(
        kinds(&reference),
        [
            "Batch",
            "Event",
            "StateResponse",
            "StateUnavailable",
            "SyncRequest"
        ],
        "set-up: the reference transcript"
    );
    let candidate = transcript(&mut Candidate::new(moirai_netstack_interp::factory));
    for (n, (r, c)) in reference.iter().zip(&candidate).enumerate() {
        assert_eq!(
            c, r,
            "line {n}, step {:?} at {}: the candidate (left) differs from model_node's node code (right)",
            r.0, r.1
        );
    }
    assert_eq!(candidate.len(), reference.len(), "transcript lengths");
}
