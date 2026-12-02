//! NW.31p oracle, part I (round 2, vault spec/items/NW.31p.md): a frame whose
//! body carries an invalid replica id is refused at intake on the
//! interpreted-model path as model_node refuses it (MD.03, Cam 2026-10-31).
//!
//! model_node's transports decode every frame under
//! `with_network_id_validation` (moirai-network's json_decode), so such a
//! frame never reaches its node; a StateResponse whose transferred log alone
//! carries the id decodes, and its log is refused when the node imports it.
//! Each case alters a sound frame of a world (ann, bob and cy share a table,
//! g is fresh) by replacing one member's id in the body with `bad#id` and
//! with MD.03's collision form, hands it to the same node of the reference
//! and of the candidate, and asks of the candidate: never a panic, the frames
//! the reference sends (see `frames_out`), nothing delivered or pending, no
//! member added, the reference's reads, and a refusal that carries the
//! protocol's own words for the id. Then the sound frame is taken as the
//! reference takes it.

#[path = "nw31p/common.rs"]
mod common;
#[path = "nw31p/net.rs"]
mod net;
#[path = "nw31p/world.rs"]
mod world;

use std::panic::{AssertUnwindSafe, catch_unwind};

use common::{LOG, MEMBERS, open_op, put};
use moirai_interp::{ModelLog, ModelOp};
use moirai_netstack::{LogPayload, ReplicaPort};
use moirai_protocol::broadcast::tcsb::StateSnapshot;
use moirai_protocol::replica::with_network_id_validation;
use serde_json::{Value, json};
use world::{Candidate, Reference, World, deliver, frame_value, hello, state_request};

/// MD.03's invalid ids: a character outside the grammar, and the old
/// exact-string collision form (md03_replica_ids.rs).
const BAD: [&str; 2] = ["bad#id", "0123456789abcdef0123456789abcdef#carol"];

static WORLD: [(&str, &[&str]); 4] = [
    ("ann", &MEMBERS),
    ("bob", &MEMBERS),
    ("cy", &MEMBERS),
    ("g", &["g"]),
];

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Event,
    Batch,
    SyncRequest,
    Snapshot,
    TransferredLog,
}

/// Runs the case's lead-in on `w`: (the node that takes the frame, its sender,
/// the sound frame).
fn lead_in(w: &mut dyn World, kind: Kind) -> (usize, &'static str, String) {
    w.apply(0, &open_op());
    let install = w.out(0);
    deliver(w, 0, 1, &install);
    deliver(w, 0, 2, &install);
    w.out(1);
    w.out(2);
    let (at, from, sender, frame_type) = match kind {
        Kind::Event => {
            w.apply(0, &put("k1", 'a'));
            (1, "ann", 0, "Event")
        }
        Kind::Batch => {
            w.batch(1, &[put("k3", 'c'), put("k4", 'd')]);
            (0, "bob", 1, "Batch")
        }
        Kind::SyncRequest => {
            w.handle(1, "ann", &hello("ann"));
            (0, "bob", 1, "SyncRequest")
        }
        Kind::Snapshot | Kind::TransferredLog => {
            // Each member writes once, so the log holds event ids (MD.03's G0).
            for i in 0..3 {
                w.apply(i, &put(&format!("k{i}"), 'x'));
                let sent = w.out(i);
                for j in (0..3).filter(|&j| j != i) {
                    deliver(w, i, j, &sent);
                    w.out(j);
                }
            }
            w.handle(0, "g", &state_request("g", LOG));
            (3, "ann", 0, "StateResponse")
        }
    };
    let sent = w.out(sender);
    let frames: Vec<&String> = sent
        .iter()
        .map(|(_, f)| f)
        .filter(|f| f.contains(&format!("\"type\":\"{frame_type}\"")))
        .collect();
    assert_eq!(frames.len(), 1, "set-up: one {frame_type} frame: {sent:?}");
    (at, from, frames[0].clone())
}

/// Replace every string equal to `from` in `v` with `to`; how many.
fn replace(v: &mut Value, from: &str, to: &str) -> usize {
    match v {
        Value::String(s) if s == from => {
            *s = to.into();
            1
        }
        Value::Array(a) => a.iter_mut().map(|v| replace(v, from, to)).sum(),
        Value::Object(m) => m.values_mut().map(|v| replace(v, from, to)).sum(),
        _ => 0,
    }
}

/// The sound frame with the sender's id replaced by `bad` in its body: the
/// event, the batch, the since, the snapshot and its log, or the log alone.
fn alter(sound: &str, kind: Kind, from: &str, bad: &str) -> String {
    let mut frame: Value = serde_json::from_str(sound).expect("a frame");
    let n = match kind {
        Kind::Event => replace(&mut frame["event"], from, bad),
        Kind::Batch => replace(&mut frame["batch"], from, bad),
        Kind::SyncRequest => replace(&mut frame["since"], from, bad),
        Kind::Snapshot | Kind::TransferredLog => {
            let payload: LogPayload =
                serde_json::from_value(frame["log"].take()).expect("set-up: the log field");
            let mut log = payload.decode().expect("set-up: the log decodes");
            let in_log = replace(&mut log, from, bad);
            assert!(in_log > 0, "set-up: the log names {from}");
            frame["log"] = json!({ "encoding": "Plain", "log": log });
            match kind {
                Kind::Snapshot => in_log + replace(&mut frame["snapshot"], from, bad),
                _ => in_log,
            }
        }
    };
    assert!(n > 0, "set-up: the body names {from}");
    frame.to_string()
}

/// Why model_node's node refuses the frame: its transport's decode error, or,
/// for a log alone, the error of the import it runs under the snapshot's
/// members (generic.rs adopt_state, state_transfer.rs import_log).
fn reference_refusal(r: &Reference, frame: &str, kind: Kind) -> String {
    if kind != Kind::TransferredLog {
        return r.dropped.last().cloned().unwrap_or_default();
    }
    let mut frame: Value = serde_json::from_str(frame).expect("a frame");
    let snapshot: StateSnapshot<ModelOp> =
        serde_json::from_value(frame["snapshot"].take()).expect("set-up: a sound snapshot");
    let log = frame["log"]["log"].take();
    match snapshot
        .resolver()
        .with_members(|| with_network_id_validation(|| serde_json::from_value::<ModelLog>(log)))
    {
        Ok(_) => String::new(),
        Err(e) => e.to_string(),
    }
}

/// The frames sent, each as a JSON value (world.rs frame_value): key order
/// inside payload objects is not part of wire v1 (NW.31y, Cam 2026-11-27).
fn values(sent: &[(String, String)]) -> Vec<(String, Value)> {
    sent.iter()
        .map(|(to, f)| (to.clone(), frame_value(f)))
        .collect()
}

/// The frames sent, with the type tag of each.
fn types(sent: &[(String, String)]) -> Vec<String> {
    sent.iter()
        .map(|(_, f)| {
            serde_json::from_str::<Value>(f).expect("a frame")["type"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

fn refused_at_intake(kind: Kind) {
    for bad in BAD {
        let mut r = Reference::with(&WORLD);
        let mut c = Candidate::with(moirai_netstack_interp::factory, &WORLD);
        let (at, from, sound) = lead_in(&mut r, kind);
        let (_, _, sound_c) = lead_in(&mut c, kind);
        assert_eq!(
            frame_value(&sound_c),
            frame_value(&sound),
            "set-up: the two worlds' sound frames"
        );
        let altered = alter(&sound, kind, from, bad);
        let words = format!("Invalid replica id {bad:?}");

        r.handle(at, from, &altered);
        let r_out = r.out(at);
        let why = reference_refusal(&r, &altered, kind);
        assert!(
            why.contains(&words),
            "set-up {bad}: model_node refuses the frame for the id: {why:?}"
        );

        let members = c.replica(at).members();
        let progress = c.replica(at).progress();
        catch_unwind(AssertUnwindSafe(|| c.handle(at, from, &altered)))
            .unwrap_or_else(|_| panic!("{bad}: the node panicked on the frame"));
        let c_out = c.out(at);
        // A refused StateResponse is followed by the library's delta request
        // (NW.31v), which model_node does not send when its transport has
        // dropped the frame: that request is all the candidate may add.
        if r_out.is_empty() && matches!(kind, Kind::Snapshot) {
            assert!(
                types(&c_out).iter().all(|t| t == "SyncRequest"),
                "{bad}: frames out beyond the delta request: {c_out:?}"
            );
        } else {
            assert_eq!(
                values(&c_out),
                values(&r_out),
                "{bad}: frames out (left) differ from model_node's (right)"
            );
        }
        let after = c.replica(at).progress();
        assert_eq!(
            (after.delivered, after.pending),
            (progress.delivered, progress.pending),
            "{bad}: delivered or pending changed"
        );
        assert_eq!(
            c.replica(at).members(),
            members,
            "{bad}: the members changed"
        );
        assert_eq!(
            c.reads(at),
            r.reads(at),
            "{bad}: the reads differ from model_node's"
        );
        let refusal = c.last_refusal(at);
        assert!(
            refusal.contains(&words),
            "{bad}: the refusal does not carry {words:?}: {refusal:?}"
        );

        r.handle(at, from, &sound);
        c.handle(at, from, &sound);
        assert_eq!(
            values(&c.out(at)),
            values(&r.out(at)),
            "{bad}: frames after the sound frame"
        );
        assert_eq!(
            c.reads(at),
            r.reads(at),
            "{bad}: reads after the sound frame"
        );
    }
}

#[test]
fn nw31p_intake_event_invalid_id_refused() {
    refused_at_intake(Kind::Event);
}

#[test]
fn nw31p_intake_batch_invalid_id_refused() {
    refused_at_intake(Kind::Batch);
}

#[test]
fn nw31p_intake_sync_request_invalid_id_refused() {
    refused_at_intake(Kind::SyncRequest);
}

#[test]
fn nw31p_intake_snapshot_invalid_id_refused() {
    refused_at_intake(Kind::Snapshot);
}

#[test]
fn nw31p_intake_transferred_log_invalid_id_refused() {
    refused_at_intake(Kind::TransferredLog);
}
