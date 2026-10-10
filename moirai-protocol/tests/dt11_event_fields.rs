//! DT.11 oracle, part E: the governance fields on `Event`, ported as at
//! `eab1c73`, and the wire of an ungoverned replica, kept as at `425602e`.
//!
//! Run as registered in `cea-cdrt-knowledge/spec/items/DT.11.md`:
//! `cargo test -p moirai-protocol --features serde --test dt11_event_fields --locked`.
//!
//! Ground truth. The field semantics are `moirai-protocol/src/event/mod.rs` at
//! `eab1c73` (six-argument constructor, three builders, five accessors, every
//! governance field empty, `Unproven` or `None` until a builder says otherwise,
//! `authorship` and `digest` never on the wire). The frames below were printed
//! by `425602e`'s own encoder (three `Tcsb`s scripted exactly as `mint_frames`
//! scripts them), so an ungoverned replica of this branch must still read them
//! and must still write them, up to the three governance keys at their empty
//! values.

use moirai_protocol::{
    broadcast::{
        internalizer::Interner,
        tcsb::{IsTcsb, Tcsb},
    },
    clock::version_vector::{Seq, Version},
    event::{Event, id::EventId, lamport::Lamport},
    governance::{
        gref::Gref,
        hash::{HASH_LEN, Hash},
        signature::{AUTHOR_LEN, Authorship, EVENT_SIGNATURE_LEN, EventSignature},
    },
    log_id::LogId,
};

#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
struct Op(u32);

fn h(tag: u8) -> Hash {
    Hash::from_bytes([tag; HASH_LEN])
}

/// One event by `a` at seq 4, in a two-member version, built by hand.
fn parts() -> (EventId, Lamport, Op, Version) {
    let mut interner = Interner::new();
    let (a, _) = interner.intern("a");
    let (b, _) = interner.intern("b");
    let resolver = interner.resolver().clone();
    let mut version = Version::new(a, resolver.clone());
    version.set_by_idx(a, 4 as Seq);
    version.set_by_idx(b, 2 as Seq);
    let lamport = Lamport::from(&version);
    (EventId::new(a, 4 as Seq, resolver), lamport, Op(7), version)
}

fn assert_ungoverned<O>(event: &Event<O>, what: &str) {
    assert!(event.gref().is_empty(), "{what}: gref not empty");
    assert!(
        event.predecessors().is_empty(),
        "{what}: predecessors not empty"
    );
    assert!(event.signature().is_none(), "{what}: signature present");
    assert_eq!(
        event.authorship(),
        Authorship::Unproven,
        "{what}: authorship"
    );
    assert_eq!(event.digest(), None, "{what}: digest present");
}

/// The model plane's four-argument constructor stays, and what it builds
/// carries no governance at all.
#[test]
fn dt11_e1_four_argument_new_leaves_every_governance_field_empty() {
    let (id, lamport, op, version) = parts();
    let event = Event::new(id, lamport, op, version);
    assert_eq!(event.op(), &Op(7));
    assert_eq!(event.id().seq(), 4);
    assert_ungoverned(&event, "Event::new");
}

/// The separate six-argument constructor, `eab1c73`'s `Event::new` under the
/// name the spec registers: gref canonical (sorted, deduplicated, as
/// `Gref::new` makes it), predecessors verbatim, nothing proven.
#[test]
fn dt11_e2_governed_carries_gref_and_predecessors_and_nothing_else() {
    let (id, lamport, op, version) = parts();
    let event = Event::governed(
        id,
        lamport,
        op,
        version,
        Gref::new(vec![h(2), h(1), h(2)]),
        vec![h(9), h(3)],
    );
    assert_eq!(event.gref().heads(), &[h(1), h(2)]);
    assert_eq!(event.predecessors(), &[h(9), h(3)]);
    assert!(event.signature().is_none());
    assert_eq!(event.authorship(), Authorship::Unproven);
    assert_eq!(event.digest(), None);
}

/// The three builders set exactly their own field.
#[test]
fn dt11_e3_builders_set_signature_authorship_and_digest() {
    let (id, lamport, op, version) = parts();
    let signature = EventSignature::from_parts([5; AUTHOR_LEN], [6; EVENT_SIGNATURE_LEN]);
    let event = Event::new(id, lamport, op, version)
        .with_signature(Some(signature))
        .with_authorship(Authorship::Proven)
        .with_digest(Some(h(8)));
    let got = event.signature().expect("with_signature(Some) keeps it");
    assert_eq!(got.author(), &[5; AUTHOR_LEN]);
    assert_eq!(got.bytes(), &[6; EVENT_SIGNATURE_LEN]);
    assert_eq!(event.authorship(), Authorship::Proven);
    assert_eq!(event.digest(), Some(h(8)));
    assert!(event.gref().is_empty());
    assert!(event.predecessors().is_empty());

    let cleared = event.with_signature(None);
    assert!(cleared.signature().is_none());
}

/// `unfold` keeps the declared governance context, as at `eab1c73`.
#[test]
fn dt11_e4_unfold_keeps_gref_and_predecessors() {
    let (id, lamport, op, version) = parts();
    let event = Event::governed(id, lamport, op, version, Gref::new(vec![h(1)]), vec![h(4)]);
    let unfolded: Event<u64> = event.unfold(11);
    assert_eq!(unfolded.op(), &11);
    assert_eq!(unfolded.gref().heads(), &[h(1)]);
    assert_eq!(unfolded.predecessors(), &[h(4)]);
}

/// The model plane's own minting path stamps nothing: no gate and no
/// governance context are wired in this step.
#[test]
fn dt11_e5_a_minted_event_is_ungoverned() {
    let (a1, b1, batch) = mint();
    assert_ungoverned(a1.event(), "a's first send");
    assert_ungoverned(b1.event(), "b's send after delivering a's");
    let events = batch.batch().events();
    assert_eq!(events.len(), 1, "the batch carries a's second event");
    assert_ungoverned(&events[0], "the batched event");
}

type Minted = (
    moirai_protocol::broadcast::message::EventMessage<Op>,
    moirai_protocol::broadcast::message::EventMessage<Op>,
    moirai_protocol::broadcast::message::BatchMessage<Op>,
);

/// The script the `425602e` frames were printed from: `a` sends 7, `b`
/// delivers it and sends 8, `a` sends 9, and `a` answers `b`'s pull.
fn mint() -> Minted {
    let log = LogId::from_bytes([0x5a; 16]);
    let mut ia = Interner::new();
    let (a_idx, _) = ia.intern("a");
    ia.intern("b");
    let mut a: Tcsb<Op> = Tcsb::new(a_idx, ia.into_shared(), log.clone());
    let mut ib = Interner::new();
    let (b_idx, _) = ib.intern("b");
    ib.intern("a");
    let mut b: Tcsb<Op> = Tcsb::new(b_idx, ib.into_shared(), log);

    let a1 = a.send(Op(7));
    b.receive(a1.clone());
    while b.next_causally_ready().is_some() {}
    let b1 = b.send(Op(8));
    let _a2 = a.send(Op(9));
    let batch = a.pull(b.since());
    (a1, b1, batch)
}

#[cfg(feature = "serde")]
mod wire {
    use moirai_protocol::broadcast::message::{EventMessage, Message, Payload};
    use serde_json::Value;

    use super::*;

    /// Printed by `425602e` (`git show 425602e`), compact JSON, one frame each.
    const FRAME_A1: &str = r#"{"payload":{"Event":{"id":{"idx":0,"seq":1,"resolver":["a","b"],"disambiguator":null},"lamport":1,"op":7,"version":{"entries":[1,0],"origin_idx":0,"resolver":["a","b"]}}},"resolver":["a","b"],"log_id":"5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a"}"#;
    const FRAME_B1: &str = r#"{"payload":{"Event":{"id":{"idx":0,"seq":1,"resolver":["b","a"],"disambiguator":null},"lamport":2,"op":8,"version":{"entries":[1,1],"origin_idx":0,"resolver":["b","a"]}}},"resolver":["b","a"],"log_id":"5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a"}"#;
    const FRAME_BATCH: &str = r#"{"payload":{"Batch":{"events":[{"id":{"idx":0,"seq":2,"resolver":["a","b"],"disambiguator":null},"lamport":2,"op":9,"version":{"entries":[2,0],"origin_idx":0,"resolver":["a","b"]}}],"version":{"entries":[2,0],"origin_idx":0,"resolver":["a","b"]}}},"resolver":["a","b"],"log_id":"5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a"}"#;

    /// The three keys an ungoverned event may add on the wire, at the empty
    /// value each has when nothing governs it.
    const GOVERNANCE_KEYS: [&str; 3] = ["gref", "predecessors", "signature"];

    fn is_event_object(object: &serde_json::Map<String, Value>) -> bool {
        ["id", "lamport", "op", "version"]
            .iter()
            .all(|key| object.contains_key(*key))
    }

    /// Remove the governance keys from every event object, failing if one
    /// carries anything but its empty value.
    fn strip_empty_governance(value: &mut Value, path: &str) {
        match value {
            Value::Object(object) => {
                if is_event_object(object) {
                    for key in GOVERNANCE_KEYS {
                        if let Some(found) = object.remove(key) {
                            let empty = match &found {
                                Value::Null => true,
                                Value::Array(items) => items.is_empty(),
                                _ => false,
                            };
                            assert!(
                                empty,
                                "{path}.{key} is not empty on an ungoverned event: {found}"
                            );
                        }
                    }
                }
                for (key, child) in object.iter_mut() {
                    strip_empty_governance(child, &format!("{path}.{key}"));
                }
            }
            Value::Array(items) => {
                for (nth, child) in items.iter_mut().enumerate() {
                    strip_empty_governance(child, &format!("{path}[{nth}]"));
                }
            }
            _ => {}
        }
    }

    /// What `425602e` wrote, this branch reads, and reads as ungoverned.
    #[test]
    fn dt11_w1_frames_from_425602e_decode_with_empty_governance_fields() {
        for (name, frame, op, seq) in [("A1", FRAME_A1, 7, 1), ("B1", FRAME_B1, 8, 1)] {
            let message: EventMessage<Op> = serde_json::from_str(frame)
                .unwrap_or_else(|e| panic!("{name}: a 425602e frame no longer decodes: {e}"));
            assert_eq!(message.event().op(), &Op(op), "{name}");
            assert_eq!(message.event().id().seq(), seq, "{name}");
            assert_ungoverned(message.event(), name);

            let any: Message<Op> =
                serde_json::from_str(frame).unwrap_or_else(|e| panic!("{name} as Message<_>: {e}"));
            match any.payload() {
                Payload::Event(event) => assert_ungoverned(event, name),
                _ => panic!("{name} is an event frame"),
            }
        }

        let batch: Message<Op> = serde_json::from_str(FRAME_BATCH)
            .unwrap_or_else(|e| panic!("BATCH: a 425602e frame no longer decodes: {e}"));
        match batch.payload() {
            Payload::Batch(batch) => {
                assert_eq!(batch.events().len(), 1);
                assert_eq!(batch.events()[0].op(), &Op(9));
                assert_ungoverned(&batch.events()[0], "BATCH[0]");
            }
            _ => panic!("BATCH is a batch frame"),
        }
    }

    /// What this branch writes for the same script is what `425602e` wrote,
    /// up to the three governance keys at their empty values.
    #[test]
    fn dt11_w2_ungoverned_frames_match_425602e_but_for_empty_governance_keys() {
        let (a1, b1, batch) = mint();
        let written = [
            ("A1", serde_json::to_string(&a1).expect("encode"), FRAME_A1),
            ("B1", serde_json::to_string(&b1).expect("encode"), FRAME_B1),
            (
                "BATCH",
                serde_json::to_string(&batch).expect("encode"),
                FRAME_BATCH,
            ),
        ];
        for (name, frame, then) in written {
            let mut now: Value = serde_json::from_str(&frame).expect("a frame is JSON");
            strip_empty_governance(&mut now, name);
            let then: Value = serde_json::from_str(then).expect("fixture is JSON");
            assert_eq!(
                now, then,
                "{name}: this branch wrote\n{frame}\n425602e wrote\n{then}"
            );
        }
    }

    /// Gref, predecessors and signature travel; authorship and digest are a
    /// receiver's own conclusions and never come off the wire, as at `eab1c73`.
    #[test]
    fn dt11_w3_gref_predecessors_and_signature_travel_authorship_and_digest_do_not() {
        let (id, lamport, op, version) = parts();
        let resolver = id.resolver().clone();
        let event = Event::governed(
            id,
            lamport,
            op,
            version,
            Gref::new(vec![h(2), h(1)]),
            vec![h(9)],
        )
        .with_signature(Some(EventSignature::from_parts(
            [5; AUTHOR_LEN],
            [6; EVENT_SIGNATURE_LEN],
        )))
        .with_authorship(Authorship::Proven)
        .with_digest(Some(h(8)));
        let message = EventMessage::new(event, resolver, LogId::from_bytes([0x5a; 16]));

        let frame = serde_json::to_string(&message).expect("encode");
        let back: EventMessage<Op> = serde_json::from_str(&frame).expect("decode");
        let back = back.event();
        assert_eq!(back.gref().heads(), &[h(1), h(2)], "{frame}");
        assert_eq!(back.predecessors(), &[h(9)], "{frame}");
        let signature = back.signature().expect("the signature travels");
        assert_eq!(signature.author(), &[5; AUTHOR_LEN]);
        assert_eq!(signature.bytes(), &[6; EVENT_SIGNATURE_LEN]);
        assert_eq!(
            back.authorship(),
            Authorship::Unproven,
            "authorship came off the wire: {frame}"
        );
        assert_eq!(back.digest(), None, "a digest came off the wire: {frame}");
    }
}

/// The wire half of this oracle needs the `serde` feature; run without it, the
/// file must not pass quietly with half its tests compiled out.
#[cfg(not(feature = "serde"))]
#[test]
fn dt11_wire_tests_need_the_serde_feature() {
    panic!("run with --features serde, as DT.11's spec registers");
}
