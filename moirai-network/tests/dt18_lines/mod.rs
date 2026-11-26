//! DT.18 oracle, the node boundary (vault `spec/items/DT.18.md`; note 28
//! section 2, revision 3): frames as lines, the cast, and the worlds the two
//! DT.18 targets of this crate share (`dt18_destination.rs`,
//! `dt18_refuted_counter.rs`).
//!
//! A frame between two nodes is the line this crate's transports write and
//! read: a `TransportMessage` encoded by `serde_json::to_string` and a newline
//! (`transport::write_frame`), decoded by `serde_json::from_str` (as
//! `direct_transport.rs` does), and handed to the log it names as
//! `GenericNode::handle_transport_message` hands it: by the envelope's log id,
//! `Event` to `receive`, `Batch` to `receive_batch`, and a `StateResponse` to
//! `Replica::adopt` with the decoded log, as `GenericNode::adopt_state` does.
//! A forged frame is made the way a relay or a peer on the path makes one: by
//! editing the text of a genuine line (the envelope's log id, one event or
//! suffix entry swapped for another node-made one, a signature field), never
//! by building an event in memory. The receiving nodes are DT.12a's in-process
//! nodes (one `PlaneHost`, one node-wide member table, logs bootstrapped with
//! the node's own id, a `ModelSigner`): `GenericNode` hosts no governed log
//! until DT.13 ports "one plane gates every hosted log", so the receive and
//! the adoption through its own handler are DT.13's.
//!
//! # Amended by DT.20 (vault `spec/items/DT.20.md`, section 5, P-DT20)
//!
//! Note 28 section 3.4 to 3.5 changes the `StateResponse` frame: the snapshot
//! travels as the exact bytes the donor serialized (`snapshot_bytes`, a JSON
//! string), the exported log as `LogPayload::Plain` carrying its exact bytes as
//! a string, beside the donor's statement and signature. This harness adopts
//! at the `Replica` level and never verifies a statement, so it writes the
//! frame as text (`transfer_line`, statement and signature `null`) and reads it
//! back as text (`read_transfer`, `snapshot_of_line`), which keeps it
//! independent of the Rust shape of the variant. The suffix editors open the
//! `snapshot_bytes` string, edit the snapshot, and write it back as a string;
//! a line without it is edited as before. No DT.18 check changes.

#![allow(dead_code)]

#[path = "../../../moirai-governance/tests/dt18_common/mod.rs"]
mod dt18_common;
pub use dt18_common::*;

use moirai_network::transport::TransportMessage;
use moirai_protocol::{
    broadcast::{internalizer::lock_interner, message::EventMessage, tcsb::StateSnapshot},
    clock::version_vector::Version,
    replica::{IsReplica, ReplicaId, ReplicaIdx},
    state::po_log::VecLog,
};

// DT.164a5b: side's `envelope` by another name, so that DT.18's own `envelope`
// (an `EventSignature` over bytes, dt18_common) reaches the tests through the glob.
use super::side::{
    batch_envelope, envelope as net_envelope, opened, opened_batch, opened_since, since_envelope,
    Net,
};

/// S8: a model frame's event with its envelope; the protocol message has none.
type NetEventMessage<P> = moirai_network::message::EventMessage<P>;
use serde_json::{Map, Value};

pub const A: &str = "F1";
pub const B: &str = "F2";

// -----------------------------------------------------------------------------
// Frames as lines
// -----------------------------------------------------------------------------

/// The line a node's transport writes for `message`.
pub fn line_of(message: &TransportMessage<Reg>) -> String {
    let mut line = serde_json::to_string(message)
        .unwrap_or_else(|e| harness_error("wire", format!("a frame encodes: {e}")));
    line.push('\n');
    line
}

/// What a node's transport reads off one line.
pub fn read_line(line: &str) -> TransportMessage<Reg> {
    serde_json::from_str(line.trim_end())
        .unwrap_or_else(|e| harness_error("wire", format!("a frame decodes: {e}")))
}

/// The label under which `node` hosts `log`, if it does.
pub fn label_of(node: &Node, log: &impl Net) -> Option<&'static str> {
    let log = log.net();
    node.logs
        .keys()
        .copied()
        .find(|label| node.log_id(label).net() == log)
}

/// Hand a decoded model frame to the log its envelope names, as the node's
/// handler does.
pub fn dispatch(node: &mut Node, message: TransportMessage<Reg>) {
    match message {
        TransportMessage::Event { event } => {
            let Some(label) = label_of(node, event.log_id()) else {
                harness_error("dispatch", "an event line for a log the node does not host");
            };
            node.r_mut(label).receive(opened(&event));
        }
        TransportMessage::Batch { batch } => {
            let Some(label) = label_of(node, batch.log_id()) else {
                harness_error("dispatch", "a batch line for a log the node does not host");
            };
            node.r_mut(label).receive_batch(opened_batch(&batch));
        }
        _ => harness_error("dispatch", "only model frames are dispatched here"),
    }
}

/// One genuine event line from another node.
pub fn event_line(to: &mut Node, message: &NetEventMessage<Reg>) {
    let line = line_of(&TransportMessage::Event {
        event: message.clone(),
    });
    dispatch(to, read_line(&line));
}

/// `from`'s answer, as a line, to `to`'s sync request for `label`, itself a
/// line.
pub fn answer_line(from: &mut Node, to: &Node, label: &str) -> String {
    let request = line_of(&TransportMessage::SyncRequest {
        since: since_envelope(&to.r(label).since(), to.log_id(label)),
    });
    let TransportMessage::SyncRequest { since } = read_line(&request) else {
        harness_error("wire", "a sync request line decodes as one");
    };
    line_of(&TransportMessage::Batch {
        batch: batch_envelope(
            &from.r_mut(label).pull(opened_since(&since)),
            from.log_id(label),
        ),
    })
}

/// Anti-entropy by lines: `to`'s sync request, `from`'s batch answer.
pub fn sync_lines(from: &mut Node, to: &mut Node, label: &str) {
    let answer = answer_line(from, to, label);
    dispatch(to, read_line(&answer));
}

// -----------------------------------------------------------------------------
// Editing lines, as a peer on the path does
// -----------------------------------------------------------------------------

pub fn json_of(line: &str) -> Value {
    serde_json::from_str(line.trim_end())
        .unwrap_or_else(|e| harness_error("forge", format!("a genuine line is JSON: {e}")))
}

pub fn line_from(value: &Value) -> String {
    let mut line = serde_json::to_string(value)
        .unwrap_or_else(|e| harness_error("forge", format!("an edited line encodes: {e}")));
    line.push('\n');
    line
}

/// A line as JSON with a state response's `snapshot_bytes` string, if it has
/// one, replaced by the snapshot it holds, so that the snapshot's entries can
/// be found and edited like any other object (DT.20).
pub fn open_line(line: &str) -> Value {
    let mut value = json_of(line);
    if let Some(Value::String(text)) = value.get("snapshot_bytes") {
        let snapshot: Value = serde_json::from_str(text).unwrap_or_else(|e| {
            harness_error("forge", format!("a snapshot_bytes string holds JSON: {e}"))
        });
        value["snapshot_bytes"] = snapshot;
    }
    value
}

/// The inverse of [`open_line`]: an opened snapshot written back as a string.
pub fn close_line(mut value: Value) -> String {
    if let Some(snapshot) = value.get("snapshot_bytes").filter(|v| v.is_object()) {
        let text = serde_json::to_string(snapshot)
            .unwrap_or_else(|e| harness_error("forge", format!("a snapshot encodes: {e}")));
        value["snapshot_bytes"] = Value::String(text);
    }
    line_from(&value)
}

/// An encoded event of a model frame: it carries the four fields every event
/// has.
fn is_event(object: &Map<String, Value>) -> bool {
    ["id", "lamport", "op", "version"]
        .iter()
        .all(|k| object.contains_key(*k))
}

/// An encoded entry of a state snapshot's suffix (`EventWire`).
///
/// DT.164a5b, T-D3 (port design section 3.3, H15 as Cam ruled): on model-store's
/// snapshot shape the suffix is `outbox`, whose entries are whole events (`id`,
/// `lamport`, `op`, `version`, each with its own resolver), not 388715b's
/// flattened `EventWire`. Either form is a suffix entry here.
fn is_suffix_entry(object: &Map<String, Value>) -> bool {
    ["idx", "seq", "origin", "op", "version"]
        .iter()
        .all(|k| object.contains_key(*k))
        || is_event(object)
}

/// Apply `edit` to every object `pick` selects whose `op` is `op`; returns how
/// many were edited.
fn edit_where(
    value: &mut Value,
    pick: fn(&Map<String, Value>) -> bool,
    op: i64,
    edit: &mut dyn FnMut(&mut Value),
) -> usize {
    let selected = match value {
        Value::Object(object) => pick(object) && object.get("op") == Some(&Value::from(op)),
        _ => false,
    };
    if selected {
        edit(value);
        return 1;
    }
    match value {
        Value::Object(object) => object
            .values_mut()
            .map(|v| edit_where(v, pick, op, edit))
            .sum(),
        Value::Array(items) => items
            .iter_mut()
            .map(|v| edit_where(v, pick, op, edit))
            .sum(),
        _ => 0,
    }
}

fn find_where(value: &Value, pick: fn(&Map<String, Value>) -> bool, op: i64) -> Vec<Value> {
    let mut copy = value.clone();
    let mut found = Vec::new();
    edit_where(&mut copy, pick, op, &mut |v| found.push(v.clone()));
    found
}

fn exactly_one(found: Vec<Value>, what: &str) -> Value {
    if found.len() != 1 {
        harness_error(
            "forge",
            format!("exactly one {what} must match, found {}", found.len()),
        );
    }
    found.into_iter().next().unwrap_or(Value::Null)
}

/// The encoded event of a frame line whose operation is `op`.
pub fn event_json(line: &str, op: i64) -> Value {
    exactly_one(find_where(&json_of(line), is_event, op), "event")
}

/// The encoded suffix entry of a state-response line whose operation is `op`.
pub fn suffix_entry_json(line: &str, op: i64) -> Value {
    exactly_one(
        find_where(&open_line(line), is_suffix_entry, op),
        "suffix entry",
    )
}

fn edit_one(
    line: &str,
    pick: fn(&Map<String, Value>) -> bool,
    op: i64,
    edit: &mut dyn FnMut(&mut Value),
) -> String {
    let mut value = open_line(line);
    let n = edit_where(&mut value, pick, op, edit);
    if n != 1 {
        harness_error(
            "forge",
            format!("exactly one object must be edited, edited {n}"),
        );
    }
    close_line(value)
}

/// The envelope's log id rewritten from `from` to `to`, as a relay could.
pub fn retarget(line: &str, from: &LogId, to: &LogId) -> String {
    fn walk(value: &mut Value, from: &str, to: &str) -> usize {
        match value {
            Value::Object(object) => {
                let mut n = 0;
                for (k, v) in object.iter_mut() {
                    if k == "log_id" && v.as_str() == Some(from) {
                        *v = Value::from(to);
                        n += 1;
                    } else {
                        n += walk(v, from, to);
                    }
                }
                n
            }
            Value::Array(items) => items.iter_mut().map(|v| walk(v, from, to)).sum(),
            _ => 0,
        }
    }
    let mut value = json_of(line);
    let n = walk(&mut value, from.as_str(), to.as_str());
    if n != 1 {
        harness_error(
            "forge",
            format!("exactly one log id must be rewritten, rewrote {n}"),
        );
    }
    line_from(&value)
}

/// The frame's event whose operation is `op` replaced, whole, by `event`.
pub fn swap_event(line: &str, op: i64, event: &Value) -> String {
    edit_one(line, is_event, op, &mut |v| *v = event.clone())
}

/// The frame without its event whose operation is `op`.
pub fn drop_event(line: &str, op: i64) -> String {
    fn walk(value: &mut Value, op: i64) -> usize {
        match value {
            Value::Array(items) => {
                let before = items.len();
                items.retain(|v| {
                    !matches!(v, Value::Object(o) if is_event(o) && o.get("op") == Some(&Value::from(op)))
                });
                let mut n = before - items.len();
                n += items.iter_mut().map(|v| walk(v, op)).sum::<usize>();
                n
            }
            Value::Object(object) => object.values_mut().map(|v| walk(v, op)).sum(),
            _ => 0,
        }
    }
    let mut value = json_of(line);
    let n = walk(&mut value, op);
    if n != 1 {
        harness_error(
            "forge",
            format!("exactly one event must be dropped, dropped {n}"),
        );
    }
    line_from(&value)
}

/// The signature field of the frame's event whose operation is `op` replaced
/// by `signature` (a wire-encoded envelope).
pub fn set_event_signature(line: &str, op: i64, signature: &Value) -> String {
    edit_one(line, is_event, op, &mut |v| {
        if let Value::Object(o) = v {
            o.insert("signature".to_owned(), signature.clone());
        }
    })
}

/// The suffix entry whose operation is `op` replaced, whole, by `entry`.
///
/// DT.164a5b, T-D3: 388715b's suffix entry carried no resolver and was read
/// against the snapshot's one member list, so a transplanted entry took the
/// receiving snapshot's. On model-store's shape each event carries its own
/// (`id.resolver`, `version.resolver`), so the transplanted entry keeps the
/// resolvers of the entry it replaces: the same transplant, in this shape.
pub fn swap_suffix_entry(line: &str, op: i64, entry: &Value) -> String {
    edit_one(line, is_suffix_entry, op, &mut |v| {
        let mut transplanted = entry.clone();
        for field in ["id", "version"] {
            if let Some(resolver) = v.get(field).and_then(|f| f.get("resolver")).cloned() {
                if let Some(Value::Object(o)) = transplanted.get_mut(field) {
                    o.insert("resolver".to_owned(), resolver);
                }
            }
        }
        *v = transplanted;
    })
}

/// The signature field of the suffix entry whose operation is `op` replaced.
pub fn set_suffix_signature(line: &str, op: i64, signature: &Value) -> String {
    edit_one(line, is_suffix_entry, op, &mut |v| {
        if let Value::Object(o) = v {
            o.insert("signature".to_owned(), signature.clone());
        }
    })
}

/// The values of `keys` in an encoded object, for comparing two of them. A
/// version's entry list is grown lazily, so trailing zeros (entries a log has
/// not grown to) are trimmed: they read as zero either way.
///
/// DT.164a5b, T-D3: asked for 388715b's suffix-entry fields (`idx`, `seq`,
/// `origin`) of an entry in model-store's shape (a whole event), the fields are
/// read where that shape keeps them: `id.idx`, `id.seq`, `version.origin_idx`,
/// and `version` as its entries alone, as 388715b's flattened entry had them.
pub fn fields_json(object: &Value, keys: &[&str]) -> Vec<Value> {
    fn trim(entries: &mut Value) {
        if let Value::Array(items) = entries {
            while items.last() == Some(&Value::from(0)) {
                items.pop();
            }
        }
    }
    let wire = object.get("id").is_some_and(Value::is_object)
        && keys.iter().any(|k| ["idx", "seq", "origin"].contains(k));
    keys.iter()
        .map(|k| {
            let mut v = match (wire, *k) {
                (true, "idx") => object.pointer("/id/idx").cloned().unwrap_or(Value::Null),
                (true, "seq") => object.pointer("/id/seq").cloned().unwrap_or(Value::Null),
                (true, "origin") => object
                    .pointer("/version/origin_idx")
                    .cloned()
                    .unwrap_or(Value::Null),
                (true, "version") => object
                    .pointer("/version/entries")
                    .cloned()
                    .unwrap_or(Value::Null),
                _ => object.get(*k).cloned().unwrap_or(Value::Null),
            };
            if *k == "version" {
                match &mut v {
                    Value::Object(o) => {
                        if let Some(entries) = o.get_mut("entries") {
                            trim(entries);
                        }
                    }
                    other => trim(other),
                }
            }
            v
        })
        .collect()
}

/// The resolver a frame or snapshot line names its replicas by.
pub fn resolver_json(line: &str) -> Value {
    fn find(value: &Value) -> Option<Value> {
        match value {
            Value::Object(o) => o
                .get("resolver")
                .cloned()
                .or_else(|| o.values().find_map(find)),
            Value::Array(items) => items.iter().find_map(find),
            _ => None,
        }
    }
    find(&open_line(line)).unwrap_or_else(|| harness_error("forge", "a line without a resolver"))
}

/// The operations a decoded model frame carries, in frame order.
pub fn ops_in(message: &TransportMessage<Reg>) -> Vec<i64> {
    match message {
        TransportMessage::Event { event } => vec![event.event().op().0],
        TransportMessage::Batch { batch } => {
            batch.batch().events().iter().map(|e| e.op().0).collect()
        }
        _ => Vec::new(),
    }
}

/// The event a decoded model frame carries whose operation is `op`, as a
/// message of the frame's own envelope.
pub fn message_in(message: &TransportMessage<Reg>, op: i64) -> NetEventMessage<Reg> {
    match message {
        TransportMessage::Event { event } if event.event().op().0 == op => event.clone(),
        TransportMessage::Batch { batch } => batch
            .batch()
            .events()
            .iter()
            .find(|e| e.op().0 == op)
            .map(|e| {
                NetEventMessage::new(e.clone(), batch.resolver().clone(), batch.log_id().clone())
            })
            .unwrap_or_else(|| harness_error("forge", format!("the frame carries no {op}"))),
        _ => harness_error("forge", format!("the frame carries no {op}")),
    }
}

// -----------------------------------------------------------------------------
// State transfer by lines
// -----------------------------------------------------------------------------

/// A `StateResponse` line as note 28 section 3.4 to 3.5 writes it, with no
/// statement and no signature: the snapshot as the exact string `serde_json`
/// makes of it, the exported log as `LogPayload::Plain` carrying its exact
/// bytes as a string (DT.20).
pub fn transfer_line(snapshot: &StateSnapshot<Reg>, log: &Value, log_id: &LogId) -> String {
    let snapshot_bytes = serde_json::to_string(snapshot)
        .unwrap_or_else(|e| harness_error("wire", format!("a snapshot serializes: {e}")));
    let log_bytes = serde_json::to_string(log)
        .unwrap_or_else(|e| harness_error("wire", format!("a log serializes: {e}")));
    line_from(&serde_json::json!({
        "type": "StateResponse",
        "statement": null,
        "signature": null,
        "snapshot_bytes": snapshot_bytes,
        "log": {"encoding": "Plain", "log": log_bytes},
        "log_id": log_id.as_str(),
    }))
}

/// The snapshot a `StateResponse` line carries: parsed from its
/// `snapshot_bytes` string (DT.20), or from a `snapshot` object.
pub fn snapshot_of_line(line: &str) -> StateSnapshot<Reg> {
    let value = json_of(line);
    let parsed = match value.get("snapshot_bytes") {
        Some(Value::String(text)) => serde_json::from_str(text),
        _ => serde_json::from_value(value.get("snapshot").cloned().unwrap_or(Value::Null)),
    };
    parsed.unwrap_or_else(|e| harness_error("transfer", format!("the snapshot parses: {e}")))
}

/// What a `StateResponse` line carries, read as text: the snapshot, the
/// exported log (a `Plain` string, a `Plain` value, or `Deflate`), the log id.
pub fn read_transfer(line: &str) -> (StateSnapshot<Reg>, Value, LogId) {
    use std::io::Read as _;

    use base64::Engine as _;

    let value = json_of(line);
    if value.get("type").and_then(Value::as_str) != Some("StateResponse") {
        harness_error("transfer", "a state response line");
    }
    let snapshot = snapshot_of_line(line);
    let payload = value.get("log").cloned().unwrap_or(Value::Null);
    let log = match (
        payload.get("encoding").and_then(Value::as_str),
        payload.get("log"),
    ) {
        (Some("Plain"), Some(Value::String(text))) => serde_json::from_str(text)
            .unwrap_or_else(|e| harness_error("transfer", format!("a Plain log parses: {e}"))),
        (Some("Plain"), Some(other)) => other.clone(),
        (Some("Deflate"), Some(Value::String(text))) => {
            let deflated = base64::engine::general_purpose::STANDARD
                .decode(text)
                .unwrap_or_else(|e| harness_error("transfer", format!("base64: {e}")));
            let mut raw = Vec::new();
            flate2::read::ZlibDecoder::new(&deflated[..])
                .read_to_end(&mut raw)
                .unwrap_or_else(|e| harness_error("transfer", format!("inflate: {e}")));
            serde_json::from_slice(&raw)
                .unwrap_or_else(|e| harness_error("transfer", format!("a Deflate log parses: {e}")))
        }
        _ => harness_error("transfer", "a log payload of a known encoding"),
    };
    let log_id = LogId::parse(
        value
            .get("log_id")
            .and_then(Value::as_str)
            .unwrap_or_default(),
    )
    .unwrap_or_else(|e| harness_error("transfer", format!("the log id parses: {e}")));
    (snapshot, log, log_id)
}

/// The donor's answer to a state request for `label`, as a line:
/// `GenericNode::state_response_for` interns the requester into the node-wide
/// table, then answers with the snapshot and the exported log.
pub fn response_line(donor: &Node, label: &str, requester: &str) -> String {
    lock_interner(&donor.interner).intern(&ReplicaId::from(pid(requester)));
    let log = &donor.r(label).log().inner;
    let value = serde_json::to_value(log)
        .unwrap_or_else(|e| harness_error("wire", format!("a log exports: {e}")));
    transfer_line(&donor.r(label).snapshot(), &value, donor.log_id(label))
}

/// The joiner's half: read the line and adopt it into the log it names, as
/// `GenericNode::adopt_state` does after its checks. `Err` carries the
/// refusal's debug form.
pub fn adopt_line(joiner: &mut Node, line: &str) -> Result<(), String> {
    let (snapshot, value, log_id) = read_transfer(line);
    let Some(label) = label_of(joiner, &log_id) else {
        harness_error(
            "transfer",
            "a state response for a log the joiner does not host",
        );
    };
    let inner: VecLog<Reg> = serde_json::from_value(value)
        .unwrap_or_else(|e| harness_error("transfer", format!("the log imports: {e}")));
    let mut state = Rec::from_state(inner);
    state.stable = Some(by_ids(&Version::from((snapshot.stable(), ReplicaIdx(0)))));
    joiner
        .r_mut(label)
        .try_adopt(snapshot, state)
        .map_err(|e| format!("{e:?}"))
}

/// Everything a refused transfer must leave as it was in one log: the
/// stability report's fields as at `0a2e778` (a counter an implementation
/// adds beside them is not installed state and is not read), the delivered
/// list and value, the outbox, the hold and the inbox, the node-wide member
/// table's length, the matrix-clock rows of the cast, and the readiness
/// witness.
pub fn fingerprint(node: &Node, label: &str) -> String {
    let r = node.r(label);
    let rows: Vec<String> = CAST
        .iter()
        .map(|p| format!("{}={}", short(&pid(p)), show(&row_of(node, label, p))))
        .collect();
    let s = r.stability();
    let mut stable_version = s.stable_version.clone();
    stable_version.sort();
    format!(
        "stable_version {:?}, stable_prefix {}, delivered {}, known {}, pending {}, held {}, dropped_holds {}, retained {}; delivered {:?}; value {:?}; outbox {}; held {}; inbox {}; table {}; members {}; rows [{}]; witness {:?}",
        stable_version,
        s.stable_prefix,
        s.delivered,
        s.known_replicas,
        s.pending,
        s.held,
        s.dropped_holds,
        s.retained,
        delivered_values(node, label),
        value(node, label),
        r.tcsb().outbox_len(),
        r.tcsb().held_len(),
        r.tcsb().inbox_len(),
        lock_interner(&node.interner).resolver().len(),
        r.tcsb().matrix_clock().origin_version().resolver().len(),
        rows.join(" "),
        r.issue_witness()
    )
}

// -----------------------------------------------------------------------------
// The world of note 28 section 2.1
// -----------------------------------------------------------------------------

/// dt-alice hosts F1 (A) and F2 (B), two JSON documents with the same rules,
/// and has issued five operations in each, all delivered at dt-bob, who hosts
/// both. dt-carol is a roster member hosting F2 who never sends anything: an
/// admitted peer withholding its acknowledgements, so that dt-bob's stable
/// frontier in F2 cannot pass dt-alice's fifth operation (note 28 N7).
pub struct World {
    pub gov: Gov,
    pub alice: Node,
    pub bob: Node,
    pub carol: Node,
    pub ledger_a: Ledger,
    pub ledger_b: Ledger,
}

pub fn world(ctx: &str) -> World {
    let gov = gov(&[ALICE, BOB, CAROL]);
    let mut alice = Node::member(ALICE, &gov);
    alice.host_log(A, &f1(), true);
    alice.host_log(B, &f2(), true);
    let mut bob = Node::member(BOB, &gov);
    bob.host_log(A, &f1(), true);
    bob.host_log(B, &f2(), true);
    let mut carol = Node::member(CAROL, &gov);
    carol.host_log(B, &f2(), true);
    let mut ledger_a = Vec::new();
    let mut ledger_b = Vec::new();
    for k in 1..=5 {
        let m = alice.must_write(A, 100 + k, &mut ledger_a);
        event_line(&mut bob, &net_envelope(&m, alice.log_id(A)));
        let m = alice.must_write(B, 150 + k, &mut ledger_b);
        event_line(&mut bob, &net_envelope(&m, alice.log_id(B)));
    }
    if delivered_values(&bob, A) != [101, 102, 103, 104, 105]
        || delivered_values(&bob, B) != [151, 152, 153, 154, 155]
    {
        harness_error(
            ctx,
            format!(
                "dt-bob must hold dt-alice's first five operations in each log: F1 {:?}, F2 {:?}",
                delivered_values(&bob, A),
                delivered_values(&bob, B)
            ),
        );
    }
    let w = World {
        gov,
        alice,
        bob,
        carol,
        ledger_a,
        ledger_b,
    };
    w.stability_cannot_prune(ctx);
    w
}

impl World {
    /// dt-alice's next operation in `label`, issued and recorded, not sent.
    /// DT.164a5b, S8: in the network envelope of dt-alice's `label` log, as
    /// 388715b's protocol message carried its log id.
    pub fn write(&mut self, label: &str, value: i64) -> NetEventMessage<Reg> {
        let ledger = if label == A {
            &mut self.ledger_a
        } else {
            &mut self.ledger_b
        };
        let message = self.alice.must_write(label, value, ledger);
        net_envelope(&message, self.alice.log_id(label))
    }

    /// The N7 premise: dt-carol is counted in dt-bob's F2 and has
    /// acknowledged nothing, so dt-bob's stable version there has not passed
    /// dt-alice's fifth operation and cannot prune a copy of her sixth.
    pub fn stability_cannot_prune(&self, ctx: &str) {
        let stable = stable_of(&self.bob, B, ALICE);
        if row(&self.bob, B, CAROL) != Row::Counted || stable >= 6 {
            harness_error(
                ctx,
                format!(
                    "dt-carol must be counted at dt-bob's F2 and the stable version must stay below dt-alice's sixth: row {:?}, stable alice:{stable}",
                    row(&self.bob, B, CAROL)
                ),
            );
        }
    }
}

/// A principal's column of one log's stable version, from the log's own
/// stability report.
pub fn stable_of(node: &Node, label: &str, phrase: &str) -> usize {
    let id = pid(phrase);
    node.r(label)
        .stability()
        .stable_version
        .iter()
        .find(|(who, _)| *who == id)
        .map_or(0, |(_, seq)| *seq)
}

/// What one log holds in its hold, its inbox and its outbox, for the
/// "no hold slot" checks.
pub fn slots(node: &Node, label: &str) -> (usize, usize, u64) {
    let s = node.r(label).stability();
    (
        node.r(label).tcsb().held_len(),
        node.r(label).tcsb().inbox_len(),
        s.dropped_holds,
    )
}

/// The operations one log serves: its answer to dt-carol's F2 sync request
/// (a member that has received nothing) and its snapshot's suffix, each as a
/// sorted list of encoded events.
pub fn served(node: &mut Node, label: &str, probe: &Node) -> (Vec<String>, Vec<String>) {
    let request = line_of(&TransportMessage::SyncRequest {
        since: since_envelope(&probe.r(label).since(), probe.log_id(label)),
    });
    let TransportMessage::SyncRequest { since } = read_line(&request) else {
        harness_error("wire", "a sync request line decodes as one");
    };
    let batch = node.r_mut(label).pull(opened_since(&since));
    let mut answer: Vec<String> = batch
        .batch()
        .events()
        .iter()
        .map(|e| serde_json::to_string(e).unwrap_or_default())
        .collect();
    answer.sort();
    let mut suffix: Vec<String> = node
        .r(label)
        .snapshot()
        .outbox()
        .iter()
        .map(|e| serde_json::to_string(e).unwrap_or_default())
        .collect();
    suffix.sort();
    (answer, suffix)
}

/// Whether one log has delivered `ops` once each, in this order, after
/// everything it had delivered before.
pub fn delivered_in_order(node: &Node, label: &str, before: &[i64], ops: &[i64]) -> bool {
    let mut expected = before.to_vec();
    expected.extend_from_slice(ops);
    delivered_values(node, label) == expected
}

/// Every one of `ops` delivered once at `label`, `Proven`, named by the
/// oracle's v2 digest under the receiving log's id, and signed (by the
/// writer, as issued) over the oracle's v2 preimage with that id: note 28 P1
/// on one path.
pub fn p1_holds(node: &Node, label: &str, issued: &[NetEventMessage<Reg>]) -> (bool, String) {
    let log = node.log_id(label).clone();
    let mut ok = true;
    let mut detail = Vec::new();
    for m in issued {
        let v = m.event().op().0;
        let d = delivery_of(node, label, v);
        let name = v2_name(&log, m.event());
        let signed = v2_verifies(&log, m.event());
        let good = times_delivered(node, label, v) == 1
            && d.is_some_and(|d| d.authorship == Authorship::Proven && d.digest == Some(name))
            && signed;
        ok &= good;
        detail.push(format!(
            "{v}: delivered {}x {:?}, digest {} (oracle {}), writer's signature over v2({}) {}",
            times_delivered(node, label, v),
            d.map(|d| d.authorship),
            d.and_then(|d| d.digest)
                .map_or_else(|| "none".to_owned(), |h| short_hash(&h)),
            short_hash(&name),
            short_log(&log),
            if signed {
                "verifies"
            } else {
                "does not verify"
            }
        ));
    }
    (ok, detail.join("; "))
}

pub fn short_log(log: &LogId) -> String {
    let s = log.as_str();
    s.rsplit('_').next().unwrap_or(s).to_owned()
}

pub use moirai_protocol::governance::signature::Authorship;
