use super::*;
use moirai_protocol::{
    clock::version_vector::Seq, event::id::EventId, event::lamport::Lamport,
    governance::hash::HASH_LEN, replica::ReplicaIdx, broadcast::internalizer::Interner,
};

fn hash(tag: u8) -> Hash {
    Hash::from_bytes([tag; HASH_LEN])
}

/// A distinct name per index, for the tests that need more of them than a
/// byte can spell. Disjoint from [`hash`]'s range by the marker in the last
/// four bytes, so a test can mix the two without a collision deciding it.
fn hash_n(n: u32) -> Hash {
    let mut bytes = [0u8; HASH_LEN];
    bytes[..4].copy_from_slice(&n.to_be_bytes());
    bytes[HASH_LEN - 4..].copy_from_slice(&[0x5A; 4]);
    Hash::from_bytes(bytes)
}

fn tag(id: &str) -> Tag {
    let mut interner = Interner::new();
    let (idx, _) = interner.intern(&moirai_protocol::replica::ReplicaId::from(id));
    debug_assert_eq!(idx, ReplicaIdx(0));
    Tag::new(
        EventId::new(idx, 1 as Seq, interner.resolver().clone()),
        Lamport::new(1),
    )
}

fn fenced(subject: Hash, principal: &str) -> FenceEntry {
    FenceEntry::Fenced {
        tag: tag(principal),
        subject,
        principal: principal.to_owned(),
        revocation: hash(0xEE),
    }
}

/// Everybody survives, which is the membership a healthy cluster has.
fn anyone(_: &str) -> bool {
    true
}

/// Nobody survives, which is `gm14`'s mass revocation seen from the ledger.
fn nobody(_: &str) -> bool {
    false
}

/// A frontier that answers one member and nobody else, which is what a
/// prune test needs in order to say *which* evidence went.
struct FrontierOf<'a>(&'a [(&'a str, Seq)]);

impl StableFrontier for FrontierOf<'_> {
    fn stable_seq(&self, id: &str) -> Seq {
        self.0
            .iter()
            .find(|(who, _)| *who == id)
            .map_or(0, |(_, seq)| *seq)
    }
}

#[test]
fn a_tie_from_a_survivor_lifts_a_fence_and_one_from_nobody_does_not() {
    let mut ledger = FenceLedger::default();
    assert!(ledger.record_tie(hash(1), hash(2), "left", 1));
    assert_eq!(
        ledger.tied_by_survivor(&hash(1), &anyone).map(|t| *t.by()),
        Some(hash(2))
    );
    assert!(ledger.tied_by_survivor(&hash(1), &nobody).is_none());
    assert!(ledger.tied_by_survivor(&hash(9), &anyone).is_none());
}

/// The transitive case: the only operation naming the fenced one was itself
/// issued by a revoked writer, and is itself fenced. It is worth nothing
/// until it survives, and worth everything afterwards.
#[test]
fn a_tie_offered_by_a_fenced_operation_counts_only_once_that_one_survives() {
    let mut ledger = FenceLedger::default();
    ledger.record_tie(hash(1), hash(2), "revoked-b", 1);
    ledger.record_tie(hash(2), hash(3), "revoked-c", 1);
    let live = |id: &str| id == "left";
    assert!(
        ledger.tied_by_survivor(&hash(1), &live).is_none(),
        "a chain of revoked writers vouching for one another admitted work"
    );

    ledger.note_survived(FenceEntry::Survived {
        tag: tag("revoked-b"),
        subject: hash(2),
        principal: "revoked-b".to_owned(),
        revocation: hash(0xEE),
        tie: hash(3),
        witness: "left".to_owned(),
    });
    assert_eq!(
        ledger.tied_by_survivor(&hash(1), &live).map(|t| *t.by()),
        Some(hash(2)),
        "an operation that has itself survived is as good a witness as any"
    );
}

/// A cycle in the evidence — which a Byzantine pair could construct — must
/// terminate rather than recurse.
#[test]
fn evidence_that_names_itself_in_a_circle_terminates() {
    let mut ledger = FenceLedger::default();
    ledger.record_tie(hash(1), hash(2), "revoked-b", 1);
    ledger.record_tie(hash(2), hash(1), "revoked-a", 1);
    assert!(ledger.tied_by_survivor(&hash(1), &nobody).is_none());
}

#[test]
fn the_record_is_written_once_however_often_the_gate_is_asked() {
    let mut ledger = FenceLedger::default();
    for _ in 0..5 {
        ledger.note_fenced(fenced(hash(1), "revoked-a"));
    }
    assert_eq!(ledger.log().len(), 1);
    assert!(!ledger.log()[0].is_survival());
    assert_eq!(ledger.log()[0].principal(), "revoked-a");
    assert_eq!(ledger.log()[0].revocation(), &hash(0xEE));
}

#[test]
fn a_survival_is_permanent_and_the_record_keeps_both_halves() {
    let mut ledger = FenceLedger::default();
    ledger.note_fenced(fenced(hash(1), "revoked-a"));
    ledger.note_survived(FenceEntry::Survived {
        tag: tag("revoked-a"),
        subject: hash(1),
        principal: "revoked-a".to_owned(),
        revocation: hash(0xEE),
        tie: hash(2),
        witness: "left".to_owned(),
    });
    assert!(ledger.has_survived(&hash(1)));
    assert_eq!(
        ledger.log().len(),
        2,
        "the record has to carry the fencing as well as its lifting, or an \
         auditor cannot say what happened"
    );
}

#[test]
fn a_redelivered_tie_is_not_a_second_tie() {
    let mut ledger = FenceLedger::default();
    assert!(ledger.record_tie(hash(1), hash(2), "left", 1));
    assert!(!ledger.record_tie(hash(1), hash(2), "left", 1));
    assert_eq!(ledger.tie_count(), 1);
    assert_eq!(ledger.evicted_ties(), 0);
}

/// A full ledger still honours a tie that arrives now.
///
/// This is the direction the bound used to fail in, and the failure was not
/// a matter of degree: a refusing bound turns away *every* later tie, so a
/// revocation raised after the ledger filled could never be lifted by
/// anything, however honest. The evidence that fills a ledger is the
/// evidence recorded before any fence existed; the evidence that lifts one
/// always arrives afterwards.
///
/// Filled with real entries rather than by winding a counter, because what
/// is being asserted is that eviction frees a slot — and a counter wound to
/// the bound with an empty map would let an implementation that evicts
/// nothing pass.
///
/// Falsified by: refusing the new tie, or evicting something other than the
/// oldest.
#[test]
fn the_bound_evicts_the_oldest_and_still_honours_a_new_tie() {
    let mut ledger = FenceLedger::default();
    for n in 0..MAX_TIES as u32 {
        assert!(ledger.record_tie(hash_n(n), hash(0xB0), "old", 1));
    }
    assert_eq!(ledger.tie_count(), MAX_TIES);
    assert_eq!(ledger.evicted_ties(), 0, "the bound was reached too early");

    // A fence raised now, over work named by a tie that arrives now.
    let fresh = hash(0xF0);
    assert!(
        ledger.record_tie(fresh, hash(0xF1), "left", 2),
        "a full ledger turned away the only evidence that could lift a fence"
    );
    assert_eq!(
        ledger.tied_by_survivor(&fresh, &anyone).map(|t| *t.by()),
        Some(hash(0xF1)),
        "the new tie was counted as stored and then could not be read back"
    );
    assert_eq!(
        ledger.evicted_ties(),
        1,
        "the bound made room without saying"
    );
    assert_eq!(ledger.tie_count(), MAX_TIES, "the bound was exceeded");
    assert!(
        ledger.tied_by_survivor(&hash_n(0), &anyone).is_none(),
        "the eviction took something other than the oldest tie"
    );
    assert!(
        ledger.tied_by_survivor(&hash_n(1), &anyone).is_some(),
        "the eviction took more than it needed to"
    );
}

/// Eviction may take evidence, and may never take an answer.
///
/// The argument the eviction rule rests on, asserted rather than left in a
/// doc comment: a tie that has admitted an operation is not in the evidence
/// map at all — `note_survived` moved the operation into `survived` and
/// dropped it — so overflowing the ledger cannot withdraw an acquittal, and
/// cannot break a chain that runs through one.
///
/// Falsified by: an eviction that reached into `survived`, or a
/// `tied_by_survivor` that re-derived a survival from evidence instead of
/// reading it off the record.
#[test]
fn an_acquittal_survives_the_bound_being_reached() {
    let mut ledger = FenceLedger::default();
    // `hash(2)` was fenced and has since survived on a tie from `left`.
    ledger.record_tie(hash(2), hash(3), "left", 1);
    ledger.note_survived(FenceEntry::Survived {
        tag: tag("revoked-b"),
        subject: hash(2),
        principal: "revoked-b".to_owned(),
        revocation: hash(0xEE),
        tie: hash(3),
        witness: "left".to_owned(),
    });
    // And `hash(1)` is fenced, named only by `hash(2)`, whose author is
    // revoked — so the chain runs through the acquittal above.
    ledger.record_tie(hash(1), hash(2), "revoked-b", 1);
    let live = |id: &str| id == "left";
    assert_eq!(
        ledger.tied_by_survivor(&hash(1), &live).map(|t| *t.by()),
        Some(hash(2))
    );

    for n in 0..MAX_TIES as u32 {
        ledger.record_tie(hash_n(n), hash(0xB0), "old", 1);
    }
    assert!(
        ledger.evicted_ties() > 0,
        "the ledger never reached its bound"
    );
    assert!(
        ledger.has_survived(&hash(2)),
        "an eviction withdrew an acquittal already given"
    );
    assert_eq!(
        ledger.log().len(),
        1,
        "the durable record is not a buffer and nothing may evict from it"
    );
}

/// The frontier takes the evidence it has passed and leaves the rest.
///
/// A tie is filed under the *subject* and carries the tying operation's own
/// position, so the prune has to read the value rather than the key. Two
/// authors and two frontiers, so that a prune keyed on the wrong one — or on
/// nothing at all — shows up as the wrong survivors rather than as a count.
///
/// Falsified by: pruning nothing, pruning everything, pruning by an author
/// the frontier said nothing about, or a prune that reaches past the
/// evidence into the answers.
#[test]
fn the_frontier_takes_the_evidence_it_has_passed_and_leaves_the_rest() {
    let mut ledger = FenceLedger::default();
    for seq in 1..=5 {
        ledger.record_tie(hash_n(seq as u32), hash(0xA0 + seq as u8), "a", seq);
    }
    ledger.record_tie(hash_n(9), hash(0xB9), "b", 9);
    assert_eq!(ledger.tie_count(), 6);

    // An acquittal already given, sitting well below the frontier the prune
    // is about to be handed. It is an *answer*, not evidence, and the prune
    // may not reach it — monotone survival is the property that no
    // bookkeeping ever withdraws one.
    ledger.note_fenced(fenced(hash(0xD0), "revoked-a"));
    ledger.note_survived(FenceEntry::Survived {
        tag: tag("revoked-a"),
        subject: hash(0xD0),
        principal: "revoked-a".to_owned(),
        revocation: hash(0xEE),
        tie: hash(0xD1),
        witness: "a".to_owned(),
    });

    // `a` is stable to 3; `b` is not in the frontier at all, which reads as
    // nothing of `b`'s being stable.
    let dropped = ledger.prune_stable(&FrontierOf(&[("a", 3)]));

    assert_eq!(dropped, 3, "the prune took the wrong number of ties");
    assert_eq!(ledger.tie_count(), 3);
    assert_eq!(ledger.pruned_ties(), 3);
    for seq in 1..=3 {
        assert!(
            ledger.tied_by_survivor(&hash_n(seq), &anyone).is_none(),
            "evidence at sequence {seq} is below the frontier and was kept"
        );
    }
    for seq in 4..=5 {
        assert!(
            ledger.tied_by_survivor(&hash_n(seq), &anyone).is_some(),
            "evidence at sequence {seq} is above the frontier and was taken"
        );
    }
    assert!(
        ledger.tied_by_survivor(&hash_n(9), &anyone).is_some(),
        "a principal the frontier says nothing about had its evidence taken"
    );
    assert_eq!(
        ledger.evicted_ties(),
        0,
        "a prune is not an eviction and the two must not share a counter"
    );
    assert!(
        ledger.has_survived(&hash(0xD0)),
        "the prune reached past the evidence and withdrew an acquittal"
    );
    assert_eq!(
        ledger.log().len(),
        2,
        "the prune took lines out of the durable record"
    );

    // And a second prune at the same frontier is a no-op, which is what
    // makes the signal safe to send on every advance.
    assert_eq!(ledger.prune_stable(&FrontierOf(&[("a", 3)])), 0);
}

/// The walk is paid for once per [`PRUNE_STRIDE`] recorded ties, and the
/// question that decides it is answerable under a shared lock.
#[test]
fn a_prune_is_asked_for_only_once_the_evidence_has_grown() {
    let mut ledger = FenceLedger::default();
    assert!(!ledger.wants_prune(), "an empty ledger asked for a walk");
    for n in 0..PRUNE_STRIDE as u32 - 1 {
        ledger.record_tie(hash_n(n), hash(0xB0), "a", 1);
    }
    assert!(!ledger.wants_prune());
    ledger.record_tie(hash_n(PRUNE_STRIDE as u32), hash(0xB0), "a", 1);
    assert!(ledger.wants_prune());

    // A prune that frees nothing still resets the stride, or a ledger whose
    // evidence is all above the frontier would ask for a walk on every
    // delivered operation for ever.
    ledger.prune_stable(&FrontierOf(&[]));
    assert!(!ledger.wants_prune());
}
