//! The inline tests of `governance::admission` at 388715b (akira/detune-component),
//! ported by DT.164a1 onto 356242b's API. Oracle file: `admission.rs` declares it as
//! `#[cfg(test)] mod tests;`, so the names stay `governance::admission::tests::*`.
//! Spec: cea-cdrt-knowledge/spec/items/DT.164a1.md.

use super::*;
use crate::{
    broadcast::internalizer::Interner,
    clock::version_vector::Seq,
    event::id::EventId,
    governance::{gref::Gref, hash::Hash},
    replica::{ReplicaId, ReplicaIdx},
};

fn request_parts() -> (EventId, Gref, Vec<Hash>) {
    let mut interner = Interner::new();
    let (idx, _) = interner.intern(&ReplicaId::from("replica-a"));
    let id = EventId::new(idx, 1 as Seq, interner.resolver());
    (id, Gref::empty(), Vec::new())
}

#[test]
fn the_default_oracle_admits_an_undeclared_governance_context() {
    let (id, gref, preds) = request_parts();
    let oracle = <Box<dyn AdmissionOracle>>::default();
    let request = AdmissionRequest::new(&id, &gref, &preds);
    assert_eq!(oracle.verdict(&request), Admission::Admit);
    assert!(oracle.verdict(&request).is_admit());
}

#[test]
fn admit_and_hold_are_the_only_two_answers() {
    assert!(Admission::Admit.is_admit());
    assert!(!Admission::Admit.is_hold());
    assert!(Admission::Hold.is_hold());
    assert!(!Admission::Hold.is_admit());
}

#[test]
fn a_request_carries_the_origin_sequence_the_suffix_hold_needs() {
    let (id, gref, preds) = request_parts();
    let request = AdmissionRequest::new(&id, &gref, &preds);
    assert_eq!(request.origin().seq(), 1);
    assert_eq!(request.origin().idx(), ReplicaIdx(0));
    assert!(request.gref().is_empty());
    assert!(request.predecessors().is_empty());
}
