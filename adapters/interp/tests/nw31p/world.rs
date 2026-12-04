//! NW.31p oracle: the two worlds a script runs on (vault spec/items/NW.31p.md).
//!
//! The reference is moirai-network's `GenericNode<ModelLog>` at 66a19fb with
//! state transfer and the state query enabled, as model_node enables them; the
//! candidate is moirai-netstack-node's `Node` over a factory of
//! moirai-netstack-interp. Both run in process over a recording transport:
//! each frame is `serde_json::to_string` of the frame, the bytes `write_frame`
//! puts on a direct or relay link and a Zenoh put's payload (a Zenoh
//! attachment is not frame data and is not compared). A transcript holds each
//! frame as a JSON value, since key order inside payload objects is not part
//! of wire v1 (NW.31y, option B), with a deflated state-transfer log inflated,
//! since its bytes move with that order. Frames are delivered by hand, so a
//! script is deterministic.
#![allow(dead_code)]

use std::rc::Rc;

use crate::common::{LOG, json};
use crate::net::{Out, RecNet};
use moirai_interp::{ModelLog, ModelOp};
use moirai_netstack::{LogPayload, ReplicaFactory, ReplicaPort};
use moirai_netstack_node::Node;
use moirai_network::generic::GenericNode;
use moirai_network::query::QueryableLog;
use moirai_network::transport::TransportMessage as RefFrame;
use serde::Deserialize;
use serde_json::Value;

/// Each node of a world: its id and the members it opens with.
pub type Spec = [(&'static str, &'static [&'static str])];

pub struct RecRef {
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
        msg: RefFrame<ModelOp>,
    ) -> moirai_network::transport::TransportResult<()> {
        let text = serde_json::to_string(&msg).expect("a frame serializes");
        self.out.borrow_mut().push((peer.clone(), text));
        Ok(())
    }
    fn broadcast(
        &mut self,
        msg: RefFrame<ModelOp>,
    ) -> moirai_network::transport::TransportResult<()> {
        let text = serde_json::to_string(&msg).expect("a frame serializes");
        self.out.borrow_mut().push(("*".to_string(), text));
        Ok(())
    }
    #[allow(clippy::type_complexity)]
    fn try_recv(
        &mut self,
    ) -> moirai_network::transport::TransportResult<Option<(String, RefFrame<ModelOp>)>> {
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

/// A frame as model_node's transports decode it before the node sees it
/// (moirai-network's json_decode::decode, crate-private there): replica ids
/// under the network grammar, no 128-deep limit, on a thread of its own with
/// the 32 MiB stack json_decode grows to.
pub fn reference_decode(frame: &str) -> Result<RefFrame<ModelOp>, String> {
    std::thread::scope(|s| {
        std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn_scoped(s, || {
                moirai_protocol::replica::with_network_id_validation(|| {
                    let mut de = serde_json::Deserializer::from_str(frame);
                    de.disable_recursion_limit();
                    let msg = RefFrame::<ModelOp>::deserialize(&mut de)?;
                    de.end()?;
                    Ok(msg)
                })
                .map_err(|e: serde_json::Error| e.to_string())
            })
            .expect("a decode thread")
            .join()
            .expect("the reference decode returns")
    })
}

/// What a script does to node `i` of a world.
pub trait World {
    fn id(&self, i: usize) -> String;
    fn apply(&mut self, i: usize, op: &ModelOp);
    fn batch(&mut self, i: usize, ops: &[ModelOp]);
    /// Hand node `i` one frame's JSON, as if `from` sent it.
    fn handle(&mut self, i: usize, from: &str, frame: &str);
    /// The frames node `i` sent since the last call.
    fn out(&mut self, i: usize) -> Vec<(String, String)>;
    /// The default and the identified read of node `i`.
    fn reads(&self, i: usize) -> Value;
    /// Node `i` asks `donor` for the log's state before the donor's answer is
    /// handed to it: a netstack node adopts only an answer it asked for (NW.42).
    /// The frames this sends are not compared, since the reference adopts an
    /// answer it never asked for and so has nothing to send here.
    fn ask(&mut self, i: usize, donor: &str);
}

pub struct Reference {
    pub nodes: Vec<GenericNode<ModelLog, RecRef>>,
    pub outs: Vec<Out>,
    pub ids: Vec<String>,
    pub log: moirai_network::log_id::LogId,
    /// Why a frame was dropped at decode, as a transport drops it.
    pub dropped: Vec<String>,
}

impl Reference {
    pub fn with(spec: &Spec) -> Self {
        let log = moirai_network::log_id::LogId::parse(LOG).expect("a log id");
        let (mut nodes, mut outs, mut ids) = (Vec::new(), Vec::new(), Vec::new());
        for (id, members) in spec {
            let out: Out = Rc::default();
            let rec = RecRef {
                me: id.to_string(),
                out: out.clone(),
            };
            let mut node =
                GenericNode::with_transport_and_log_id(id.to_string(), members, rec, log.clone());
            node.enable_state_query();
            node.enable_state_transfer();
            nodes.push(node);
            outs.push(out);
            ids.push(id.to_string());
        }
        Self {
            nodes,
            outs,
            ids,
            log,
            dropped: Vec::new(),
        }
    }
}

impl World for Reference {
    fn id(&self, i: usize) -> String {
        self.ids[i].clone()
    }
    fn apply(&mut self, i: usize, op: &ModelOp) {
        let r = self.nodes[i].apply_op(op.clone());
        assert!(r.success, "reference: {}", r.message);
    }
    fn batch(&mut self, i: usize, ops: &[ModelOp]) {
        let r = self.nodes[i].submit_batch(None, ops.to_vec(), None);
        assert_eq!(r.applied, ops.len(), "reference: {}", r.message);
    }
    fn handle(&mut self, i: usize, from: &str, frame: &str) {
        match reference_decode(frame) {
            Ok(msg) => self.nodes[i].handle_transport_message(from.to_string(), msg),
            Err(why) => self.dropped.push(why),
        }
    }
    fn out(&mut self, i: usize) -> Vec<(String, String)> {
        std::mem::take(&mut *self.outs[i].borrow_mut())
    }
    fn ask(&mut self, _i: usize, _donor: &str) {}
    fn reads(&self, i: usize) -> Value {
        let replica = self.nodes[i].hosted(&self.log).expect("the log is hosted");
        serde_json::json!([
            ModelLog::query_state_json(replica),
            ModelLog::query_identified_state_json(replica),
        ])
    }
}

pub struct Candidate<F: ReplicaFactory> {
    pub nodes: Vec<Node<F, RecNet>>,
    pub outs: Vec<Out>,
    pub ids: Vec<String>,
    pub log: moirai_netstack::LogId,
}

impl<F: ReplicaFactory> Candidate<F> {
    pub fn with(mut make: impl FnMut() -> F, spec: &Spec) -> Self {
        let log = moirai_netstack::LogId::parse(LOG).expect("a log id");
        let (mut nodes, mut outs, mut ids) = (Vec::new(), Vec::new(), Vec::new());
        for (id, members) in spec {
            let out: Out = Rc::default();
            let rec = RecNet {
                me: id.to_string(),
                out: out.clone(),
            };
            nodes.push(Node::new(make(), id.to_string(), members, rec, log.clone()));
            outs.push(out);
            ids.push(id.to_string());
        }
        Self {
            nodes,
            outs,
            ids,
            log,
        }
    }

    pub fn replica(&self, i: usize) -> &F::Replica {
        self.nodes[i].hosted(&self.log).expect("the log is hosted")
    }

    pub fn last_refusal(&self, i: usize) -> String {
        self.nodes[i].log_metrics(&self.log).expect("hosted")["last_refusal"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    }
}

impl<F: ReplicaFactory> World for Candidate<F> {
    fn id(&self, i: usize) -> String {
        self.ids[i].clone()
    }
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
    /// The node waits to join and meets `donor`, so it sends `donor` the
    /// StateRequest model_node's transfer step would.
    fn ask(&mut self, i: usize, donor: &str) {
        self.nodes[i].await_join();
        self.handle(i, donor, &hello(donor));
        let sent = self.out(i);
        assert!(
            sent.iter()
                .any(|(to, f)| to == donor && f.contains("\"StateRequest\"")),
            "set-up: {} did not ask {donor} for its state: {sent:?}",
            self.ids[i]
        );
    }
    fn reads(&self, i: usize) -> Value {
        let replica = self.replica(i);
        serde_json::json!([replica.read_state(), replica.read_identified()])
    }
}

/// One line of a transcript: the step, the node, and what it sent or read.
pub type Line = (String, String, Value);

/// A sent frame as a transcript compares it: its JSON value, with a deflated
/// state-transfer log replaced by the log it inflates to.
pub fn frame_value(frame: &str) -> Value {
    let mut v: Value = serde_json::from_str(frame).expect("a sent frame is JSON");
    if v["type"] == "StateResponse" && v["log"]["encoding"] == "Deflate" {
        let log: LogPayload = serde_json::from_value(v["log"].clone()).expect("a log payload");
        v["log"]["log"] = log.decode().expect("the deflated log inflates");
    }
    v
}

/// The frames node `i` sent since the last call, written to the transcript.
pub fn take(w: &mut dyn World, t: &mut Vec<Line>, step: &str, i: usize) -> Vec<(String, String)> {
    let sent = w.out(i);
    let frames: Vec<(&String, Value)> = sent.iter().map(|(to, f)| (to, frame_value(f))).collect();
    t.push((
        step.to_string(),
        w.id(i),
        serde_json::to_value(&frames).expect("frames"),
    ));
    sent
}

/// Hand node `to` every frame of `sent` addressed to it or broadcast.
pub fn deliver(w: &mut dyn World, from: usize, to: usize, sent: &[(String, String)]) {
    let (from, me) = (w.id(from), w.id(to));
    for (dest, frame) in sent {
        if dest == "*" || *dest == me {
            w.handle(to, &from, frame);
        }
    }
}

/// Node `i`'s reads, written to the transcript.
pub fn read(w: &dyn World, t: &mut Vec<Line>, step: &str, i: usize) {
    t.push((step.to_string(), w.id(i), w.reads(i)));
}

pub fn hello(id: &str) -> String {
    serde_json::json!({ "type": "Hello", "id": id, "metadata": null }).to_string()
}

pub fn state_request(id: &str, log: &str) -> String {
    serde_json::json!({ "type": "StateRequest", "id": id, "log_id": log }).to_string()
}

/// The frame types a transcript holds, sorted.
pub fn kinds(t: &[Line]) -> Vec<String> {
    let mut kinds: Vec<String> = t
        .iter()
        .filter_map(|(_, _, v)| v.as_array())
        .flatten()
        .filter_map(|sent| Some(sent.get(1)?.get("type")?.as_str()?.to_string()))
        .collect();
    kinds.sort();
    kinds.dedup();
    kinds
}

/// Compare two transcripts line by line.
pub fn assert_same(candidate: &[Line], reference: &[Line]) {
    for (n, (r, c)) in reference.iter().zip(candidate).enumerate() {
        assert!(
            c == r,
            "line {n}, step {:?} at {}: the candidate (left) differs from model_node's node code (right)\n{}\n{}",
            r.0,
            r.1,
            preview(&c.2),
            preview(&r.2)
        );
    }
    assert_eq!(candidate.len(), reference.len(), "transcript lengths");
}

/// The first 4000 characters of a value, so a deep one does not flood the log.
pub fn preview(v: &Value) -> String {
    let s = v.to_string();
    s.chars().take(4000).collect()
}
