use super::*;
use crate::{
    key::{ReplicaKeypair, SEED_LENGTH},
    op::{GovOp, SignedGovOp},
    policy::{Credential, Policy, Role},
    session::GenesisCertificate,
};
use moirai_protocol::governance::hash::HASH_LEN;

fn keypair(seed: u8) -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
}

/// Append one approval and return the head it becomes.
fn extend(dag: &mut GovDag, founder: &ReplicaKeypair, principal: u8) -> Hash {
    let heads = dag.heads();
    let signed = SignedGovOp::sign(
        GovOp::Approve {
            principal: keypair(principal).public(),
            role: Role::Member,
            credential: Credential::Human,
        },
        heads.heads().to_vec(),
        founder,
    );
    dag.insert(signed).expect("a well-formed operation appends")
}

/// gu9, from the D2 validation plan.
///
/// Setup: a receiver DAG and three writer head lists — one strictly in the
/// receiver's past, one identical to the receiver's own heads, one naming an
/// unknown head. Asserted: `Resolved` with the correct cut for the first
/// two, `Missing` naming exactly the absent hashes for the third. Falsified
/// by a receiver strictly *ahead* of the writer reporting `Missing`, which
/// is the failure an opaque digest would produce and the reason the design
/// carries an explicit list.
#[test]
fn gref_resolution_names_exactly_the_missing_hashes() {
    let founder = keypair(1);
    let genesis = GenesisCertificate::create(&founder, "cea-crdt", Policy::default());
    let mut dag = GovDag::from_genesis(genesis);

    // The writer's cut, taken while the receiver was level with it.
    let behind = extend(&mut dag, &founder, 2);
    // The receiver then moves on, twice, so it is strictly ahead.
    extend(&mut dag, &founder, 3);
    let level = extend(&mut dag, &founder, 4);

    // One: strictly in the receiver's past. This is the case the whole
    // design of the gref exists for, and it must cost no round trip.
    let stale = Gref::new(vec![behind]);
    assert_eq!(
        dag.resolve(&stale),
        Resolution::Resolved { cut: vec![behind] },
        "a receiver ahead of the writer must recognise the writer's cut, not report it missing"
    );

    // Two: identical to the receiver's own heads.
    let current = Gref::new(vec![level]);
    assert_eq!(
        dag.resolve(&current),
        Resolution::Resolved { cut: vec![level] }
    );

    // Three: one head this replica has never seen, alongside one it has.
    // The answer names the absent hash and *only* the absent hash, because
    // that list is the fetch request.
    let unknown = Hash::from_bytes([0xcd; HASH_LEN]);
    let ahead = Gref::new(vec![level, unknown]);
    assert_eq!(
        dag.resolve(&ahead),
        Resolution::Missing {
            missing: vec![unknown]
        }
    );
    assert!(!dag.resolve(&ahead).is_resolved());

    // And the cut a resolution names really is foldable, so `Resolved` is a
    // usable answer rather than a label.
    let Resolution::Resolved { cut } = dag.resolve(&stale) else {
        panic!("the stale cut resolves");
    };
    let view = dag.fold(&cut).expect("a resolved cut folds");
    assert!(view.is_member(&keypair(2).public()));
    // The writer's cut is its own: the two approvals the receiver added
    // afterwards are not in it.
    assert!(!view.is_member(&keypair(4).public()));
}

#[test]
fn an_empty_gref_resolves_at_the_genesis_and_nothing_later() {
    let founder = keypair(1);
    let genesis = GenesisCertificate::create(&founder, "cea-crdt", Policy::default());
    let mut dag = GovDag::from_genesis(genesis);
    extend(&mut dag, &founder, 2);

    let Resolution::Resolved { cut } = dag.resolve(&Gref::empty()) else {
        panic!("the empty gref resolves");
    };
    assert_eq!(cut, vec![*dag.session_id().as_hash()]);
    let view = dag.fold(&cut).expect("the genesis cut folds");
    // The founder, and nobody the founder later admitted.
    assert_eq!(view.members().len(), 1);
    assert!(view.is_member(&founder.public()));
}

#[test]
fn a_cut_naming_only_unknown_heads_names_all_of_them() {
    let founder = keypair(1);
    let genesis = GenesisCertificate::create(&founder, "cea-crdt", Policy::default());
    let dag = GovDag::from_genesis(genesis);
    let one = Hash::from_bytes([1u8; HASH_LEN]);
    let other = Hash::from_bytes([2u8; HASH_LEN]);
    assert_eq!(
        dag.resolve(&Gref::new(vec![other, one])).missing(),
        &[one, other],
        "the fetch request is the whole absent set, in canonical order"
    );
}
