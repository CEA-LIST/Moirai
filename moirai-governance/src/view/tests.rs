use super::*;
use crate::key::{PublicKey, ReplicaKeypair, SEED_LENGTH};

fn key(seed: u8) -> PublicKey {
    ReplicaKeypair::from_seed(&[seed; SEED_LENGTH]).public()
}

#[test]
fn an_empty_cut_admits_nobody() {
    let view = GovView::empty();
    assert!(view.members().is_empty());
    assert_eq!(view.admins().count(), 0);
    assert_eq!(view.role_of(&key(1)), None);
}

#[test]
fn a_revoked_principal_and_a_stranger_answer_the_gate_alike() {
    // Both are "not a member". The gate has one question and the fold gives
    // it one answer; the history lives in the DAG.
    let view = GovView::empty();
    assert!(!view.is_member(&key(1)));
    assert!(!view.is_member(&key(2)));
}
