//! DT.164a2 oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a2.md), piece
//! P2 of the DT.164a port (vault spec/items/DT.164a-port-design.md, sections
//! 2.2 and 2.3): the governance gate is in `Tcsb` and `Replica`, hook by hook,
//! as 388715b behaves.
//!
//! The scenarios drive real replicas through a scripted admission oracle
//! (`Gate`) and a scripted authenticator (`side::Keys`). Every name that
//! differs between the two lines comes from `side`: `dt164a2/side.rs` gives
//! it on this tree, `dt164a2/side_388715b.rs` on 388715b, where the spec ran
//! these same tests (section 5).

#![cfg(all(feature = "serde", feature = "test_utils"))]

#[path = "dt164a2/side.rs"]
mod side;

use std::sync::{Arc, Mutex};

use moirai_protocol::{
    broadcast::tcsb::{AdoptRefused, IsTcsb, IssueRefused},
    clock::version_vector::Seq,
    event::Event,
    governance::{
        admission::{Admission, AdmissionOracle, AdmissionRequest},
        gref::Gref,
        hash::Hash,
        signature::{AUTHOR_LEN, Attestation, Authorship, EVENT_SIGNATURE_LEN, EventSignature},
        stability::StableFrontier,
    },
    replica::{DeliveryObserver, IsReplica, IssueError},
};
use side::{
    T, held_len, keys, keys_replica, origin, refuted_in_suffix, replica, send_checked, stability,
    tcsb, try_adopt,
};

/// The operation `Keys` signs with bytes that refute it.
const BAD: u32 = 666;
const GOOD_SIG: [u8; EVENT_SIGNATURE_LEN] = [0x11; EVENT_SIGNATURE_LEN];
const BAD_SIG: [u8; EVENT_SIGNATURE_LEN] = [0x99; EVENT_SIGNATURE_LEN];

/// What `Keys` signs: every operation, `BAD` with bytes no key made.
fn signature_of(event: &Event<u32>) -> Option<EventSignature> {
    let bytes = if *event.op() == BAD {
        BAD_SIG
    } else {
        GOOD_SIG
    };
    Some(EventSignature::from_parts([0x22; AUTHOR_LEN], bytes))
}

/// What `Keys` names an event: its origin's first byte, then its sequence number.
fn digest_of(event: &Event<u32>) -> Option<Hash> {
    let mut bytes = [event.id().seq() as u8; 32];
    bytes[0] = origin(event).as_bytes()[0];
    Some(Hash::from_bytes(bytes))
}

/// What `Keys` says about an arriving event: no signature is unproven,
/// `BAD_SIG` is refuted, any other signature is proven.
fn attest(event: &Event<u32>) -> Attestation {
    let authorship = match event.signature() {
        None => Authorship::Unproven,
        Some(signature) if signature.bytes() == &BAD_SIG => Authorship::Refuted,
        Some(_) => Authorship::Proven,
    };
    Attestation {
        authorship,
        digest: digest_of(event),
    }
}

/// A scripted plane: holds the origins in `held`, does not count the
/// principals in `uncounted`, asks a writer for a witness when
/// `witness_required`, and keeps every frontier it is told is stable, read at
/// `a`, `b` and `m`.
#[derive(Debug, Default, Clone)]
struct Gate(Arc<Mutex<Script>>);

#[derive(Debug, Default)]
struct Script {
    held: Vec<String>,
    uncounted: Vec<String>,
    witness_required: bool,
    noted: Vec<(Seq, Seq, Seq)>,
}

impl Gate {
    fn hold(&self, id: &str) {
        self.0.lock().unwrap().held.push(id.to_string());
    }
    fn release(&self, id: &str) {
        self.0.lock().unwrap().held.retain(|held| held != id);
    }
    fn uncount(&self, id: &str) {
        self.0.lock().unwrap().uncounted.push(id.to_string());
    }
    fn require_witness(&self) {
        self.0.lock().unwrap().witness_required = true;
    }
    fn last_noted(&self) -> Option<(Seq, Seq, Seq)> {
        self.0.lock().unwrap().noted.last().copied()
    }
}

impl AdmissionOracle for Gate {
    fn verdict(&self, request: &AdmissionRequest<'_>) -> Admission {
        let id: &str = request.origin().origin_id().as_ref();
        if self.0.lock().unwrap().held.iter().any(|held| held == id) {
            Admission::Hold
        } else {
            Admission::Admit
        }
    }
    fn admits_principal(&self, id: &str) -> bool {
        !self.0.lock().unwrap().uncounted.iter().any(|u| u == id)
    }
    fn governs_principal(&self, _id: &str) -> bool {
        true
    }
    fn issue_witness_required(&self, _id: &str) -> bool {
        self.0.lock().unwrap().witness_required
    }
    fn note_stable(&self, frontier: &dyn StableFrontier) {
        let read = (
            frontier.stable_seq("a"),
            frontier.stable_seq("b"),
            frontier.stable_seq("m"),
        );
        self.0.lock().unwrap().noted.push(read);
    }
}

/// Deliver what is ready, asking for stability after each delivery, as
/// `Replica::deliver` does; the delivered ids in order.
fn drain(t: &mut T) -> Vec<(String, Seq)> {
    let mut delivered = Vec::new();
    while let Some(event) = t.next_causally_ready() {
        delivered.push((origin(&event), event.id().seq()));
        t.is_stable();
    }
    delivered
}

fn ids(list: &[(&str, Seq)]) -> Vec<(String, Seq)> {
    list.iter()
        .map(|(id, seq)| (id.to_string(), *seq))
        .collect()
}

/// H2: a refuted operation is refused before it is internalized, alone in a
/// batch and whole as a single frame; its sender is not interned.
#[test]
fn dt164a2_h2_a_refuted_operation_is_refused_before_it_is_internalized() {
    let mut s = tcsb("s", &["s", "r"]);
    keys(&mut s);
    let mut r = tcsb("r", &["r", "s"]);
    keys(&mut r);
    s.send(7);
    s.send(BAD);
    let batch = s.pull(r.since());
    r.receive_batch(batch);
    assert_eq!(drain(&mut r), ids(&[("s", 1)]));
    assert_eq!(r.refuted_refusals(), 1);

    let mut t = tcsb("t", &["t"]);
    keys(&mut t);
    let t1 = t.send(BAD);
    r.receive(t1);
    assert_eq!(r.refuted_refusals(), 2);
    assert_eq!(r.members_len(), 2, "the refuted sender was interned");
    assert!(drain(&mut r).is_empty());
    assert_eq!(r.stability().pending, 0);
}

/// H3 and H9: a held origin's operations wait in the hold, suffix and all, out
/// of the delivery path and in `since`'s except set; `drain_ready` releases
/// them in order once the plane admits the origin.
#[test]
fn dt164a2_h3_h9_a_hold_is_kept_out_of_since_and_released_by_drain_ready() {
    let gate = Gate::default();
    gate.hold("s");
    let mut r = replica("r", &["r", "s"]);
    r.set_oracle(Box::new(gate.clone()));
    let mut s = replica("s", &["s", "r"]);
    let m1 = send_checked(&mut s, 1).unwrap();
    let m2 = send_checked(&mut s, 2).unwrap();
    r.receive(m1);
    r.receive(m2);
    assert!(r.log().0.is_empty());
    let st = stability(&r);
    assert_eq!((st.delivered, st.pending, st.held), (0, 0, 2));
    assert_eq!(r.tcsb().held_by_origin(), vec![("s".to_string(), 2)]);
    assert_eq!(r.since().since().except().len(), 2);

    gate.release("s");
    r.drain_ready();
    assert_eq!(
        r.log().0,
        vec![("s".to_string(), 1, 1), ("s".to_string(), 2, 2)]
    );
    let st = stability(&r);
    assert_eq!((st.delivered, st.held), (2, 0));
}

/// H4: the gate is asked again when an operation becomes ready, so an
/// operation admitted on arrival and held by then is held, not delivered.
#[test]
fn dt164a2_h4_the_gate_is_asked_again_when_an_operation_becomes_ready() {
    let gate = Gate::default();
    let mut r = tcsb("r", &["r", "s", "t"]);
    r.set_oracle(Box::new(gate.clone()));
    let mut s = tcsb("s", &["s", "r", "t"]);
    let mut t = tcsb("t", &["t", "r", "s"]);
    let f = t.send(1);
    s.receive(f.clone());
    assert_eq!(drain(&mut s), ids(&[("t", 1)]));
    let e = s.send(2);
    r.receive(e);
    assert_eq!(r.stability().pending, 1);

    gate.hold("s");
    r.receive(f);
    assert_eq!(drain(&mut r), ids(&[("t", 1)]));
    let st = r.stability();
    assert_eq!((st.pending, st.held), (0, 1));
    assert_eq!(held_len(&r), 1);
}

/// H5 and H6: a principal the plane does not count gets a masked row, so it
/// pins neither the frontier nor the report; the plane is told the frontier;
/// a donor's snapshot carries the mask (H10). The ungoverned peer is
/// unchanged: the silent member's row of zeros holds its frontier at zero.
#[test]
fn dt164a2_h5_h6_a_masked_member_leaves_the_frontier_and_the_report() {
    let gate = Gate::default();
    gate.uncount("m");
    let mut a = tcsb("a", &["a", "b", "m"]);
    a.set_oracle(Box::new(gate.clone()));
    let mut b = tcsb("b", &["b", "a", "m"]);
    let a1 = a.send(1);
    b.receive(a1);
    assert_eq!(drain(&mut b), ids(&[("a", 1)]));
    let b1 = b.send(2);
    a.receive(b1);
    assert_eq!(drain(&mut a), ids(&[("b", 1)]));

    let sa = a.stability();
    assert_eq!(sa.stable_version, ids(&[("a", 1), ("b", 1)]));
    assert_eq!(sa.known_replicas, 2);
    assert_eq!(gate.last_noted(), Some((1, 1, 0)));
    assert_eq!(a.snapshot().admitted(), &[true, true, false][..]);

    let sb = b.stability();
    assert_eq!(sb.stable_version, ids(&[("b", 0), ("a", 0), ("m", 0)]));
    assert_eq!(sb.known_replicas, 3);
}

/// H7 and H8: an issued operation carries its gref, predecessors and
/// signature; the trait's `send` signs too, with an empty gref and the causal
/// frontier as its predecessors (388715b's `IsTcsb::send`); the frontier names
/// the last issue; a receiver delivers the writer's declaration and signature
/// unchanged.
#[test]
fn dt164a2_h7_h8_a_writers_declaration_and_signature_cross_unchanged() {
    let mut s = tcsb("s", &["s", "r"]);
    keys(&mut s);
    let mut r = tcsb("r", &["r", "s"]);
    let gref = Gref::new(vec![Hash::from_bytes([7; 32])]);
    let predecessors = vec![Hash::from_bytes([8; 32])];
    let m1 = s.send_in_context(5, gref.clone(), predecessors.clone());
    assert_eq!(m1.event().gref(), &gref);
    assert_eq!(m1.event().predecessors(), &predecessors[..]);
    assert_eq!(m1.event().signature().copied(), signature_of(m1.event()));
    assert_eq!(s.causal_frontier(), vec![digest_of(m1.event()).unwrap()]);

    let m2 = s.send(6);
    assert!(m2.event().gref().is_empty());
    assert_eq!(
        m2.event().predecessors(),
        &[digest_of(m1.event()).unwrap()][..]
    );
    assert_eq!(m2.event().signature().copied(), signature_of(m2.event()));
    assert_eq!(s.causal_frontier(), vec![digest_of(m2.event()).unwrap()]);

    r.receive(m1.clone());
    let delivered = r
        .next_causally_ready()
        .expect("s's first operation is ready");
    assert_eq!(delivered.gref(), &gref);
    assert_eq!(delivered.predecessors(), &predecessors[..]);
    assert_eq!(delivered.signature().copied(), signature_of(m1.event()));
}

/// H10: `try_adopt` takes a fresh joiner, and refuses, with nothing changed,
/// one that has delivered, one whose gate holds work, and a transfer whose
/// suffix is refuted under the joiner's key.
#[test]
fn dt164a2_h10_try_adopt_takes_a_fresh_joiner_and_refuses_the_others() {
    let mut d = replica("d", &["d", "j"]);
    let d1 = send_checked(&mut d, 1).unwrap();
    send_checked(&mut d, 2).unwrap();

    let mut fresh = replica("j", &["j", "d"]);
    assert_eq!(try_adopt(&mut fresh, d.snapshot(), d.log().clone()), Ok(()));
    assert_eq!(stability(&fresh).delivered, 2);

    let mut delivered = replica("j", &["j", "d"]);
    send_checked(&mut delivered, 9).unwrap();
    assert_eq!(
        try_adopt(&mut delivered, d.snapshot(), d.log().clone()),
        Err(AdoptRefused {
            delivered: 1,
            held: 0,
            refuted: 0
        })
    );
    assert_eq!(stability(&delivered).delivered, 1);

    let gate = Gate::default();
    gate.hold("d");
    let mut holding = replica("j", &["j", "d"]);
    holding.set_oracle(Box::new(gate));
    holding.receive(d1);
    assert_eq!(
        try_adopt(&mut holding, d.snapshot(), d.log().clone()),
        Err(AdoptRefused {
            delivered: 0,
            held: 1,
            refuted: 0
        })
    );

    let mut e = replica("e", &["e", "j"]);
    keys_replica(&mut e);
    send_checked(&mut e, BAD).unwrap();
    let mut keyed = replica("j", &["j", "e"]);
    keys_replica(&mut keyed);
    assert_eq!(refuted_in_suffix(&keyed, &e.snapshot()), 1);
    assert_eq!(
        try_adopt(&mut keyed, e.snapshot(), e.log().clone()),
        Err(AdoptRefused {
            delivered: 0,
            held: 0,
            refuted: 1
        })
    );
    assert_eq!(stability(&keyed).delivered, 0);
}

#[derive(Debug)]
struct Seen(Arc<Mutex<Vec<(String, Seq)>>>);

impl DeliveryObserver<u32> for Seen {
    fn before_effect(&mut self, event: &Event<u32>) {
        self.0
            .lock()
            .unwrap()
            .push((origin(event), event.id().seq()));
    }
}

/// H11: the delivery observer sees every delivery once, local and remote, in
/// delivery order.
#[test]
fn dt164a2_h11_the_delivery_observer_sees_each_delivery_once_in_order() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut r = replica("r", &["r", "s"]);
    r.set_delivery_observer(Box::new(Seen(seen.clone())));
    let mut s = replica("s", &["s", "r"]);
    send_checked(&mut r, 1).unwrap();
    let m = send_checked(&mut s, 2).unwrap();
    r.receive(m.clone());
    r.receive(m);
    assert_eq!(*seen.lock().unwrap(), ids(&[("r", 1), ("s", 1)]));
}

/// H12: `send_checked` refuses an unready writer before anything is issued,
/// and issues as `send` does on a log with no plane.
#[test]
fn dt164a2_h12_send_checked_refuses_an_unready_writer_and_issues_nothing() {
    let gate = Gate::default();
    gate.require_witness();
    let mut r = replica("r", &["r", "s"]);
    r.set_oracle(Box::new(gate));
    assert_eq!(r.issue_refusal(), Some(IssueRefused::NotSynchronized));
    assert!(matches!(
        send_checked(&mut r, 1),
        Err(IssueError::NotReady(IssueRefused::NotSynchronized))
    ));
    assert_eq!(stability(&r).delivered, 0);
    assert!(r.log().0.is_empty());

    let mut u = replica("u", &["u", "s"]);
    assert_eq!(u.issue_refusal(), None);
    let m = send_checked(&mut u, 1).unwrap();
    assert_eq!(m.event().id().seq(), 1);
    assert_eq!(u.log().0, vec![("u".to_string(), 1, 1)]);
}

/// H14 (Cam, 2026-11-24): an operation received back by its own origin is
/// dropped silently, on a log with no plane, where 356242b panics.
#[test]
fn dt164a2_h14_an_operation_received_back_by_its_origin_is_dropped_silently() {
    let mut a = tcsb("a", &["a", "b"]);
    let a1 = a.send(1);
    let before = a.stability();
    a.receive(a1);
    assert!(a.next_causally_ready().is_none());
    assert_eq!(a.stability(), before);

    let mut r = replica("r", &["r", "s"]);
    let m = send_checked(&mut r, 1).unwrap();
    r.receive(m);
    assert_eq!(r.log().0, vec![("r".to_string(), 1, 1)]);
}
