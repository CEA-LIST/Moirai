//! NW.31p oracle, part R (vault spec/items/NW.31p.md): NW.31v's state-transfer
//! refusals hold on the interpreted-model path. A donor node's StateResponse
//! frame (moirai-netstack-node over moirai_netstack_interp::factory(); ann
//! opens the model, ann, bob and cy each write once, every frame reaches the
//! two others) is altered in one place by NW.31v's cases
//! (moirai-crdt/tests/nw31v/cases.rs: the frame's `snapshot` is their
//! snapshot, its decoded `log` their log, put back as a plain log) and handed
//! to a fresh node g. Every altered frame must be refused, never a panic: g's
//! log delivers nothing, reads as before, holds no outsider, and its last
//! refusal names the snapshot and the case's word. Then the sound frame is
//! adopted, g reads as ann, and g's write reaches bob. Of the G family only
//! g1 applies: a ModelLog's exported log holds event ids (its objects' births)
//! and no version vector, so g2 and g3 find nothing to alter.

#[macro_use]
#[path = "../../../moirai-crdt/tests/nw31v/cases.rs"]
mod cases;
#[path = "nw31p/common.rs"]
mod common;
#[path = "nw31p/net.rs"]
mod net;

use std::panic::{AssertUnwindSafe, catch_unwind};

use cases::{Case, OUTSIDER};
use common::{LOG, MEMBERS, json, open_op, put};
use moirai_netstack::{LogId, LogPayload, ReplicaFactory, ReplicaPort, decode_frame};
use moirai_netstack_node::Node;
use net::{Out, RecNet};
use serde_json::{Value, json};

struct Net<F: ReplicaFactory> {
    node: Node<F, RecNet>,
    out: Out,
}

fn log() -> LogId {
    LogId::parse(LOG).expect("a log id")
}

fn node(id: &str, members: &[&str]) -> Net<impl ReplicaFactory> {
    let out: Out = Default::default();
    let rec = RecNet {
        me: id.to_string(),
        out: out.clone(),
    };
    let node = Node::new(
        moirai_netstack_interp::factory(),
        id.to_string(),
        members,
        rec,
        log(),
    );
    Net { node, out }
}

impl<F: ReplicaFactory> Net<F> {
    fn sent(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.out.borrow_mut())
    }
    fn handle(&mut self, from: &str, frame: &str) {
        let msg = decode_frame(frame.as_bytes()).expect("a frame");
        self.node.handle_transport_message(from.to_string(), msg);
    }
    fn write(&mut self, op: Value) -> Vec<(String, String)> {
        let r = self.node.apply_op(op);
        assert!(r.success, "{}", r.message);
        self.sent()
    }
    fn replica(&self) -> &F::Replica {
        self.node.hosted(&log()).expect("the log is hosted")
    }
    /// g waits to join and meets `donor`, so it sends `donor` the StateRequest
    /// model_node's transfer step would: a node adopts only a state answer it
    /// asked for (NW.42).
    fn ask(&mut self, donor: &str) {
        self.node.await_join();
        self.handle(
            donor,
            &json!({ "type": "Hello", "id": donor, "metadata": null }).to_string(),
        );
        let sent = self.sent();
        assert!(
            sent.iter()
                .any(|(to, f)| to == donor && f.contains("\"StateRequest\"")),
            "set-up: g did not ask {donor} for its state: {sent:?}"
        );
    }
    fn last_refusal(&self) -> String {
        self.node.log_metrics(&log()).expect("hosted")["last_refusal"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    }
}

/// Hand every frame in `sent` from `from` to each node of `to`.
fn deliver<F: ReplicaFactory>(
    nodes: &mut [Net<F>],
    from: usize,
    to: &[usize],
    sent: &[(String, String)],
) {
    for &i in to {
        for (_, frame) in sent {
            nodes[i].handle(MEMBERS[from], frame);
        }
        nodes[i].sent();
    }
}

/// ann, bob and cy with history, and ann's sound StateResponse frame for g.
fn donors() -> (Vec<Net<impl ReplicaFactory>>, String) {
    let mut nodes: Vec<_> = MEMBERS.iter().map(|id| node(id, &MEMBERS)).collect();
    let install = nodes[0].write(json(&open_op()));
    deliver(&mut nodes, 0, &[1, 2], &install);
    let writes: Vec<_> = (0..3)
        .map(|i| nodes[i].write(json(&put(MEMBERS[i], 'x'))))
        .collect();
    for (i, sent) in writes.iter().enumerate() {
        let others: Vec<usize> = (0..3).filter(|&j| j != i).collect();
        deliver(&mut nodes, i, &others, sent);
    }
    let request = json!({ "type": "StateRequest", "id": "g", "log_id": LOG }).to_string();
    nodes[0].handle("g", &request);
    let answer = nodes[0].sent();
    let frames: Vec<&String> = answer
        .iter()
        .filter(|(to, f)| to == "g" && f.contains("\"StateResponse\""))
        .map(|(_, f)| f)
        .collect();
    assert_eq!(
        frames.len(),
        1,
        "set-up: ann answers g with one StateResponse: {answer:?}"
    );
    (nodes, frames[0].clone())
}

fn refused(case: &Case) {
    let (mut nodes, sound) = donors();
    let mut frame: Value = serde_json::from_str(&sound).expect("a frame");
    let payload: LogPayload =
        serde_json::from_value(frame["log"].take()).expect("set-up: the frame's log field");
    let mut l = payload.decode().expect("set-up: the frame's log decodes");
    let mut s = frame["snapshot"].take();
    (case.alter)(&mut s, &mut l);
    frame["snapshot"] = s;
    frame["log"] = json!({ "encoding": "Plain", "log": l });
    let bad = frame.to_string();
    assert_ne!(bad, sound, "set-up: {} changed nothing", case.name);

    let mut g = node("g", &["g"]);
    g.ask("ann");
    let before = g.replica().read_state();
    catch_unwind(AssertUnwindSafe(|| g.handle("ann", &bad)))
        .unwrap_or_else(|_| panic!("{}: the node panicked on the frame", case.name));
    let progress = g.replica().progress();
    assert_eq!(
        (progress.delivered, progress.pending),
        (0, 0),
        "{}: accepted",
        case.name
    );
    assert_eq!(
        g.replica().read_state(),
        before,
        "{}: a refused snapshot changed the state",
        case.name
    );
    assert!(
        !g.replica().members().iter().any(|m| m == OUTSIDER),
        "{}: the outsider is left in the members: {:?}",
        case.name,
        g.replica().members()
    );
    let why = g.last_refusal();
    assert!(
        why.contains("snapshot"),
        "{}: the refusal does not name the snapshot: {why:?}",
        case.name
    );
    if let Some(cause) = case.cause {
        assert!(
            why.contains(cause),
            "{}: the refusal does not name {cause:?}: {why}",
            case.name
        );
    }

    g.sent();
    g.ask("ann");
    g.handle("ann", &sound);
    assert_eq!(
        g.replica().read_state(),
        nodes[0].replica().read_state(),
        "{}: g reads as ann after the sound transfer",
        case.name
    );
    let event = g.write(json(&put("g", 'y')));
    for (_, frame) in &event {
        nodes[1].handle("g", frame);
    }
    assert_eq!(
        nodes[1].replica().read_state(),
        g.replica().read_state(),
        "{}: bob reads as g",
        case.name
    );
    assert_ne!(
        nodes[1].replica().read_state(),
        nodes[0].replica().read_state(),
        "{}: g's write counted at bob",
        case.name
    );
}

nw31v_cases!(refused:
    nw31p_refusal_m1_row_outsider = "m1_row_outsider",
    nw31p_refusal_m2_outbox_id_outsider = "m2_outbox_id_outsider",
    nw31p_refusal_m3_outbox_version_outsider = "m3_outbox_version_outsider",
    nw31p_refusal_m4_stable_outsider = "m4_stable_outsider",
    nw31p_refusal_m5_log_event_id_outsider = "m5_log_event_id_outsider",
    nw31p_refusal_p1_row_appended_outsider_origin = "p1_row_appended_outsider_origin",
    nw31p_refusal_p2_row_member_inserted = "p2_row_member_inserted",
    nw31p_refusal_p3_outbox_version_member_inserted = "p3_outbox_version_member_inserted",
    nw31p_refusal_s1_rows_short = "s1_rows_short",
    nw31p_refusal_s2_rows_long = "s2_rows_long",
    nw31p_refusal_s3_rows_swapped = "s3_rows_swapped",
    nw31p_refusal_s4_outbox_version_origin = "s4_outbox_version_origin",
    nw31p_refusal_g1_log_event_id_index = "g1_log_event_id_index",
);
