use super::*;
use crate::{key::SEED_LENGTH, policy::Policy, session::GenesisCertificate};

fn keypair(seed: u8) -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
}

fn session(seed: u8) -> SessionId {
    GenesisCertificate::create(&keypair(seed), "cea-crdt", Policy::default()).session_id()
}

fn head(tag: u8) -> Hash {
    Hash::from_bytes([tag; moirai_protocol::governance::hash::HASH_LEN])
}

#[test]
fn an_honest_head_verifies_only_under_the_id_it_was_signed_as() {
    let key = keypair(2);
    let assertion = MembershipHead::assert(session(1), 3, vec![head(1)], &key);

    assert!(assertion.verifies_for(&key.public().display_id()));
    assert!(
        !assertion.verifies_for("replica-a"),
        "a directory would have listed a caller under an id no key of its \
         own spells"
    );
    assert!(
        !assertion.verifies_for(&keypair(3).public().display_id()),
        "a head signed by one key was accepted as another key's"
    );
}

/// Each covered field, one tampered copy each. The session is in there
/// because a head that did not name its cluster would be presentable in
/// every cluster at once.
#[test]
fn every_covered_field_is_covered() {
    let key = keypair(2);
    let id = key.public().display_id();
    let honest = MembershipHead::assert(session(1), 3, vec![head(1)], &key);
    assert!(honest.verifies_for(&id), "the fixture has to verify");

    let mut wrong_session = honest.clone();
    wrong_session.session = session(9);
    let mut wrong_epoch = honest.clone();
    wrong_epoch.epoch = 4;
    let mut wrong_heads = honest.clone();
    wrong_heads.heads = vec![head(2)];
    let mut wrong_author = honest;
    wrong_author.author = keypair(3).public();

    for (name, tampered) in [
        ("the session", wrong_session),
        ("the epoch", wrong_epoch),
        ("the heads", wrong_heads),
        ("the author", wrong_author),
    ] {
        assert!(
            !tampered.verifies_for(&id)
                && !tampered.verifies_for(&keypair(3).public().display_id()),
            "{name} is not covered by the signature"
        );
    }
}

#[test]
fn a_head_list_above_the_bound_does_not_verify_however_well_signed() {
    let key = keypair(2);
    let heads: Vec<Hash> = (0..=MAX_HEAD_ASSERTION)
        .map(|i| {
            let mut bytes = [0u8; moirai_protocol::governance::hash::HASH_LEN];
            bytes[0] = (i % 251) as u8;
            bytes[1] = (i / 251) as u8;
            Hash::from_bytes(bytes)
        })
        .collect();
    let assertion = MembershipHead::assert(session(1), 1, heads, &key);
    assert!(!assertion.verifies_for(&key.public().display_id()));
}

#[test]
fn a_head_signs_its_cut_as_a_set() {
    let key = keypair(2);
    let one = MembershipHead::assert(session(1), 1, vec![head(1), head(2)], &key);
    let other = MembershipHead::assert(session(1), 1, vec![head(2), head(1), head(1)], &key);
    assert_eq!(one, other);
}

#[test]
fn a_head_round_trips_and_a_malformed_one_is_an_error() {
    let key = keypair(2);
    let assertion = MembershipHead::assert(session(1), 7, vec![head(1)], &key);
    let json = serde_json::to_string(&assertion).expect("a head serializes");
    let back: MembershipHead = serde_json::from_str(&json).expect("and comes back");
    assert_eq!(back, assertion);
    assert!(back.verifies_for(&key.public().display_id()));

    for bad in [
        r"{}",
        r#"{"session":"AAAA","epoch":1,"heads":[],"author":"AAAA","signature":"AAAA"}"#,
        r#"{"session":1,"epoch":"one","heads":null,"author":null,"signature":null}"#,
    ] {
        assert!(
            serde_json::from_str::<MembershipHead>(bad).is_err(),
            "accepted {bad}"
        );
    }
}
