//! DT.11 oracle, part E: the governance fields on `Event`, ported as at
//! `eab1c73`. Ported by DT.164a1 from 388715b onto 356242b's API
//! (spec: cea-cdrt-knowledge/spec/items/DT.164a1.md): the log id left the
//! protocol, so `mint` builds its `Tcsb`s with `IsTcsb::new(idx, interner)`,
//! and the `wire` half moved to `moirai-network/tests/dt11_wire.rs` (design
//! T-D2), where the log id's envelope lives. E1 to E5 are unchanged.
//!
//! Run as `tests/dt164/a1/check.sh` runs it:
//! `cargo test -p moirai-protocol --features serde,test_utils --test dt11_event_fields`.

use moirai_protocol::{
    broadcast::{
        internalizer::Interner,
        message::{BatchMessage, EventMessage},
        tcsb::{IsTcsb, Tcsb},
    },
    clock::version_vector::{Seq, Version},
    event::{Event, id::EventId, lamport::Lamport},
    governance::{
        gref::Gref,
        hash::{HASH_LEN, Hash},
        signature::{AUTHOR_LEN, Authorship, EVENT_SIGNATURE_LEN, EventSignature},
    },
    replica::ReplicaId,
};

#[derive(Debug, Clone, PartialEq)]
struct Op(u32);

fn h(tag: u8) -> Hash {
    Hash::from_bytes([tag; HASH_LEN])
}

/// One event by `a` at seq 4, in a two-member version, built by hand.
fn parts() -> (EventId, Lamport, Op, Version) {
    let mut interner = Interner::new();
    let (a, _) = interner.intern(&ReplicaId::from("a"));
    let (b, _) = interner.intern(&ReplicaId::from("b"));
    let resolver = interner.resolver();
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

/// The script the `425602e` frames were printed from: `a` sends 7, `b`
/// delivers it and sends 8, `a` sends 9, and `a` answers `b`'s pull.
fn mint() -> (EventMessage<Op>, EventMessage<Op>, BatchMessage<Op>) {
    let mut ia = Interner::new();
    let (a_idx, _) = ia.intern(&ReplicaId::from("a"));
    ia.intern(&ReplicaId::from("b"));
    let mut a: Tcsb<Op> = Tcsb::new(a_idx, ia);
    let mut ib = Interner::new();
    let (b_idx, _) = ib.intern(&ReplicaId::from("b"));
    ib.intern(&ReplicaId::from("a"));
    let mut b: Tcsb<Op> = Tcsb::new(b_idx, ib);

    let a1 = a.send(Op(7));
    b.receive(a1.clone());
    while b.next_causally_ready().is_some() {}
    let b1 = b.send(Op(8));
    let _a2 = a.send(Op(9));
    let batch = a.pull(b.since());
    (a1, b1, batch)
}
