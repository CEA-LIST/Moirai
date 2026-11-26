//! DT.12b oracle, clause 3 at the node boundary (vault `spec/items/DT.12b.md`;
//! note 30 section 6): F-forged and F-signed repeated with every frame
//! serialized as a node sends it. In process (L2), crypto build.
//!
//! A frame between two nodes here is the line this crate's transports write
//! and read: a `TransportMessage` encoded by `serde_json::to_string` and a
//! newline (`transport::write_frame`), decoded by
//! `serde_json::from_str::<TransportMessage<_>>` (`direct_transport.rs`), and
//! handed to the log it names as `GenericNode::handle_transport_message`
//! hands it (`Event` to `receive`, `Batch` to `receive_batch`). A forged frame
//! is made the way a peer on the path makes one: by editing the text of a
//! genuine line (the event's predecessor list replaced, its signature field
//! removed or kept), never by building an `Event` in memory. The receiving
//! nodes are DT.12a's in-process nodes (one `PlaneHost`, one node-wide member
//! table, logs bootstrapped with the node's own id), shared through
//! `moirai-governance/tests/dt12b_common`: `GenericNode` itself hosts no
//! governed log until DT.13 ports "one plane gates every hosted log", so the
//! receive through its own handler is DT.13's.

#[path = "../../moirai-governance/tests/dt12b_common/mod.rs"]
mod dt12b_common;
// DT.164a5a: the port design's shim (section 2.4), S1 and S8.
#[path = "dt164/side.rs"]
mod side;

use dt12b_common::*;
use moirai_governance::verdict::Verdict;
use moirai_network::transport::TransportMessage;
use side::{batch_envelope, envelope, opened, opened_batch, opened_since, since_envelope, Net};
use moirai_protocol::{
    broadcast::message::EventMessage,
    governance::{hash::Hash, signature::Authorship},
    replica::IsReplica,
};
use serde_json::Value;

const A: &str = "F1";

// -----------------------------------------------------------------------------
// Frames as lines
// -----------------------------------------------------------------------------

/// The line a node's transport writes for `message`.
fn line_of(message: &TransportMessage<Reg>) -> String {
    let mut line = serde_json::to_string(message)
        .unwrap_or_else(|e| harness_error("wire", format!("a frame encodes: {e}")));
    line.push('\n');
    line
}

/// What a node's transport reads off one line.
fn read_line(line: &str) -> TransportMessage<Reg> {
    serde_json::from_str(line.trim_end())
        .unwrap_or_else(|e| harness_error("wire", format!("a frame decodes: {e}")))
}

/// Hand a decoded model frame to the log the node hosts under `label`, as the
/// node's handler does.
fn dispatch(node: &mut Node, label: &str, message: TransportMessage<Reg>) {
    let hosted = node.log_id(label).net();
    match message {
        TransportMessage::Event { event } => {
            if *event.log_id() != hosted {
                harness_error("wire", "an event line for another log");
            }
            node.r_mut(label).receive(opened(&event));
        }
        TransportMessage::Batch { batch } => {
            if *batch.log_id() != hosted {
                harness_error("wire", "a batch line for another log");
            }
            node.r_mut(label).receive_batch(opened_batch(&batch));
        }
        _ => harness_error("wire", "only model frames are dispatched here"),
    }
}

/// One event line from another node.
fn send_line(to: &mut Node, label: &str, message: &EventMessage<Reg>) {
    let line = line_of(&TransportMessage::Event {
        event: envelope(message, to.log_id(label)),
    });
    dispatch(to, label, read_line(&line));
}

/// Anti-entropy by lines: `to`'s sync request, `from`'s batch answer.
fn sync_lines(from: &mut Node, to: &mut Node, label: &str) {
    let request = line_of(&TransportMessage::SyncRequest {
        since: since_envelope(&to.r(label).since(), to.log_id(label)),
    });
    let TransportMessage::SyncRequest { since } = read_line(&request) else {
        harness_error("wire", "a sync request line decodes as one");
    };
    let batch = batch_envelope(&from.r_mut(label).pull(opened_since(&since)), from.log_id(label));
    let answer = line_of(&TransportMessage::Batch { batch });
    dispatch(to, label, read_line(&answer));
}

/// Whether a JSON object is an encoded event: it carries the four fields every
/// event has.
fn is_event(object: &serde_json::Map<String, Value>) -> bool {
    ["id", "lamport", "op", "version"]
        .iter()
        .all(|k| object.contains_key(*k))
}

/// Edit, in place, every encoded event inside `value` whose operation is
/// `op_value`: its predecessor list becomes `predecessors`, and without
/// `keep_signature` its signature field is removed. Returns how many events
/// were edited.
fn edit_events(
    value: &mut Value,
    op_value: i64,
    predecessors: &Value,
    keep_signature: bool,
) -> usize {
    match value {
        Value::Object(object) => {
            if is_event(object) && object.get("op") == Some(&Value::from(op_value)) {
                object.insert("predecessors".to_owned(), predecessors.clone());
                if !keep_signature {
                    object.remove("signature");
                }
                return 1;
            }
            object
                .values_mut()
                .map(|v| edit_events(v, op_value, predecessors, keep_signature))
                .sum()
        }
        Value::Array(items) => items
            .iter_mut()
            .map(|v| edit_events(v, op_value, predecessors, keep_signature))
            .sum(),
        _ => 0,
    }
}

/// A forged line: the genuine `line` with the event whose operation is
/// `op_value` edited as `edit_events` says.
fn forge_line(line: &str, op_value: i64, predecessors: &[Hash], keep_signature: bool) -> String {
    let mut value: Value = serde_json::from_str(line.trim_end())
        .unwrap_or_else(|e| harness_error("forge", format!("a genuine line is JSON: {e}")));
    let names = serde_json::to_value(predecessors)
        .unwrap_or_else(|e| harness_error("forge", format!("hashes encode: {e}")));
    let edited = edit_events(&mut value, op_value, &names, keep_signature);
    if edited != 1 {
        harness_error(
            "forge",
            format!("exactly one event must be edited, edited {edited}"),
        );
    }
    let mut forged = serde_json::to_string(&value)
        .unwrap_or_else(|e| harness_error("forge", format!("the forged line encodes: {e}")));
    forged.push('\n');
    forged
}

/// The event a decoded line carries whose operation is `op_value`.
fn event_in(message: &TransportMessage<Reg>, op_value: i64) -> EventMessage<Reg> {
    match message {
        TransportMessage::Event { event } if event.event().op().0 == op_value => opened(event),
        TransportMessage::Batch { batch } => batch
            .batch()
            .events()
            .iter()
            .find(|e| e.op().0 == op_value)
            .map(|e| EventMessage::new(e.clone(), batch.resolver().clone()))
            .unwrap_or_else(|| harness_error("forge", "the batch must carry the edited event")),
        _ => harness_error("forge", "the line must carry the edited event"),
    }
}

// -----------------------------------------------------------------------------
// The cast, frames by lines throughout
// -----------------------------------------------------------------------------

fn cast(gov: &Gov12b, approved: bool, ctx: &str, ledger: &mut Ledger) -> (Node, Node, Node) {
    let g = &gov.g;
    let mut alice = Node::member(ALICE, g);
    alice.host_log(A, &f1(), true);
    let mut bob = Node::member(BOB, g);
    bob.host_log(A, &f1(), true);
    let mut jo = Node::member(JO, g);
    jo.host_log(A, &f1(), true);
    let mut setup = vec![g.invite_jo.clone()];
    if approved {
        setup.push(g.approve_jo.clone());
    }
    for node in [&mut alice, &mut bob, &mut jo] {
        node.apply(&setup);
    }
    alice.must_write(A, 101, ledger);
    sync_lines(&mut alice, &mut jo, A);
    sync_lines(&mut alice, &mut bob, A);
    if jo.r(A).issue_refusal().is_some() {
        harness_error(
            ctx,
            "jo must be ready after dt-alice's marker, delivered by lines",
        );
    }
    (alice, bob, jo)
}

#[derive(Clone, Copy, Debug)]
enum Carrier {
    /// The forged frame travels as an event line.
    Event,
    /// The forged frame travels inside the batch line answering dt-bob's sync
    /// request, the genuine batch edited.
    Batch,
}

/// F-forged at the node boundary: (i) an effectively withdrawn invitee's
/// JO-EARLY and (iii) an approved writer's JO-W, each fenced at dt-bob, then a
/// line claiming dt-alice, unsigned, naming the fenced subject, carried as an
/// event line or inside a sync answer; and (ii) the refuted twin. No tie
/// enters dt-bob's ledger, nothing is released, and the forged frame itself is
/// not delivered.
#[test]
fn dt12b_c3_node_forged_tie_admits_nothing() {
    let mut cases = Vec::new();
    for (case, approved, keep_signature, carrier) in [
        ("i-unsigned-event", false, false, Carrier::Event),
        ("i-unsigned-batch", false, false, Carrier::Batch),
        ("ii-refuted-event", false, true, Carrier::Event),
        ("iii-approved-event", true, false, Carrier::Event),
        ("iii-approved-batch", true, false, Carrier::Batch),
    ] {
        let ctx = format!("c3-node-forged-{case}");
        let mut c = Checks::new(&ctx);
        let gov = gov12b(&[ALICE, BOB]);
        let mut ledger = Ledger::new();
        let (mut alice, mut bob, mut jo) = cast(&gov, approved, &ctx, &mut ledger);
        let (subject_value, withdrawal) = if approved {
            (JO_W, gov.revoke_jo_after_approve.clone())
        } else {
            (JO_EARLY, gov.revoke_jo_admin.clone())
        };
        let subject = jo.must_write(A, subject_value, &mut ledger);
        let subject_name = name_at(&ctx, &f1(), &subject);
        bob.apply(&[withdrawal]);
        send_line(&mut bob, A, &subject);
        if ask(&bob, A, &subject) != Verdict::Fenced {
            harness_error(
                &ctx,
                format!(
                    "dt-bob must fence the subject: {:?}",
                    ask(&bob, A, &subject)
                ),
            );
        }
        let ax = alice.must_write(A, 150, &mut ledger);
        if ax.event().predecessors().contains(&subject_name) {
            harness_error(
                &ctx,
                "dt-alice never delivered the subject and cannot have named it",
            );
        }
        let genuine = match carrier {
            Carrier::Event => line_of(&TransportMessage::Event {
                event: envelope(&ax, &f1()),
            }),
            Carrier::Batch => {
                let since = bob.r(A).since();
                line_of(&TransportMessage::Batch {
                    batch: batch_envelope(&alice.r_mut(A).pull(since), &f1()),
                })
            }
        };
        let forged_line = forge_line(&genuine, 150, &[subject_name], keep_signature);
        let decoded = read_line(&forged_line);
        let forged = event_in(&decoded, 150);
        let want = if keep_signature {
            Authorship::Refuted
        } else {
            Authorship::Unproven
        };
        let (got, _) = attest_at(&f1(), &forged);
        if got != want || forged.event().predecessors() != [subject_name] {
            harness_error(
                &ctx,
                format!(
                    "the forged line must decode to a {want:?} frame naming the subject: {got:?}"
                ),
            );
        }
        let forged_name = name_at(&ctx, &f1(), &forged);
        let before = fence_mark(&bob);
        dispatch(&mut bob, A, decoded);
        let (taken, reading) = tie_taken(&bob, before, &forged_name);
        let survival = survival_of(&bob, &subject_name);
        let verdict = ask(&bob, A, &subject);
        c.check(
            &format!("C3N-FF-{case}-T-forged"),
            !taken && survival.is_none(),
            format!(
                "dt-bob's fence evidence from the forged line: {reading}; survival {survival:?}"
            ),
        );
        c.check(
            &format!("C3N-FF-{case}-V1"),
            !has_delivered(&bob, A, subject_value),
            format!(
                "the fenced subject {subject_value} at dt-bob: delivered {} times",
                times_delivered(&bob, A, subject_value)
            ),
        );
        c.check(
            &format!("C3N-FF-{case}-F-released"),
            verdict == Verdict::Fenced,
            format!("dt-bob's gate on the subject after the forged line: {verdict:?}"),
        );
        c.check(
            &format!("C3N-FF-{case}-frame"),
            !has_delivered(&bob, A, 150),
            "the forged frame claiming dt-alice is not delivered at dt-bob",
        );
        bob.apply(&[gov.g.invite_carol.clone()]);
        c.check(
            &format!("C3N-FF-{case}-drain"),
            !has_delivered(&bob, A, subject_value) && !has_delivered(&bob, A, 150),
            "still neither after a governance apply drained dt-bob",
        );
        cases.push(c);
    }
    finish_all(cases);
}

/// F-signed at the node boundary: the genuine signed tie, as dt-alice's own
/// line, releases a legitimately fenced write whether it reaches dt-bob before
/// the withdrawal and the write or after both.
#[test]
fn dt12b_c3_node_signed_tie_releases_a_fenced_write() {
    let mut cases = Vec::new();
    for tie_late in [false, true] {
        let o = if tie_late { "tie-late" } else { "tie-early" };
        let ctx = format!("c3-node-signed-{o}");
        let mut c = Checks::new(&ctx);
        let gov = gov12b(&[ALICE, BOB]);
        let mut ledger = Ledger::new();
        let (mut alice, mut bob, mut jo) = cast(&gov, true, &ctx, &mut ledger);
        let jw = jo.must_write(A, JO_W, &mut ledger);
        let jw_name = name_at(&ctx, &f1(), &jw);
        send_line(&mut alice, A, &jw);
        if !has_delivered(&alice, A, JO_W) {
            harness_error(
                &ctx,
                "dt-alice must deliver JO-W while jo is a writer there",
            );
        }
        let tie = alice.must_write(A, 102, &mut ledger);
        let tie_name = name_at(&ctx, &f1(), &tie);
        if !tie.event().predecessors().contains(&jw_name) {
            harness_error(&ctx, "A-TIE must name JO-W");
        }
        let decoded_tie = event_in(
            &read_line(&line_of(&TransportMessage::Event {
                event: envelope(&tie, &f1()),
            })),
            102,
        );
        if attest_at(&f1(), &decoded_tie).0 != Authorship::Proven {
            harness_error(&ctx, "A-TIE's line must decode to a Proven frame");
        }
        alice.apply(&[gov.revoke_jo_after_approve.clone()]);
        let (taken, reading) = if tie_late {
            bob.apply(&[gov.revoke_jo_after_approve.clone()]);
            send_line(&mut bob, A, &jw);
            if ask(&bob, A, &jw) != Verdict::Fenced {
                harness_error(&ctx, "dt-bob must fence JO-W before the tie");
            }
            let before = fence_mark(&bob);
            send_line(&mut bob, A, &tie);
            tie_taken(&bob, before, &tie_name)
        } else {
            let before = fence_mark(&bob);
            send_line(&mut bob, A, &tie);
            let taken = tie_taken(&bob, before, &tie_name);
            bob.apply(&[gov.revoke_jo_after_approve.clone()]);
            send_line(&mut bob, A, &jw);
            taken
        };
        c.check(
            &format!("C3N-FS-{o}-tie"),
            taken,
            format!("dt-alice's signed line recorded as a tie at dt-bob: {reading}"),
        );
        let verdict = ask(&bob, A, &jw);
        c.check(
            &format!("C3N-FS-{o}-held"),
            has_delivered(&bob, A, JO_W) && verdict == Verdict::Survived,
            format!(
                "JO-W at dt-bob: delivered {}, gate {verdict:?}",
                times_delivered(&bob, A, JO_W)
            ),
        );
        let survival = survival_of(&bob, &jw_name);
        c.check(
            &format!("C3N-FS-{o}-record"),
            survival == Some((tie_name, pid(ALICE))),
            format!("dt-bob's survival of JO-W: {survival:?}"),
        );
        cause_check(
            &mut c,
            &format!("C3N-FS-{o}-T-cause"),
            &bob,
            &jw_name,
            gov.revoke_jo_after_approve.hash(),
        );
        for _ in 0..2 {
            sync_lines(&mut bob, &mut alice, A);
            sync_lines(&mut alice, &mut bob, A);
        }
        for (node, m) in [(&alice, "alice"), (&bob, "bob")] {
            let n = times_delivered(node, A, JO_W);
            c.check(
                &format!("C3N-FS-{o}-V2-{m}"),
                n == 1,
                format!("JO-W delivered {n} times at dt-{m}"),
            );
        }
        let (da, db) = (
            sorted(&delivered_values(&alice, A)),
            sorted(&delivered_values(&bob, A)),
        );
        c.check(
            &format!("C3N-FS-{o}-V4"),
            da == db,
            format!("delivered sets: dt-alice {da:?}, dt-bob {db:?}"),
        );
        check_ledger(&ctx, &ledger);
        cases.push(c);
    }
    finish_all(cases);
}
