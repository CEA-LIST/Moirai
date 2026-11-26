use super::*;
use crate::{
    key::{ReplicaKeypair, SEED_LENGTH},
    op::GovOp,
    policy::{Credential, Policy, Role},
    session::GenesisCertificate,
};

fn keypair(seed: u8) -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
}

fn approve(principal: u8) -> GovOp {
    GovOp::Approve {
        principal: keypair(principal).public(),
        role: Role::Member,
        credential: Credential::Human,
    }
}

/// A log holding only its genesis, and a chain of three operations off it
/// that the log has never seen.
fn chain() -> (GovDag, Vec<SignedGovOp>) {
    let founder = keypair(1);
    let genesis = GenesisCertificate::create(&founder, "cea-crdt", Policy::default());
    let dag = GovDag::from_genesis(genesis);
    let mut head = dag.heads().heads()[0];
    let mut chain = Vec::new();
    for principal in 2..5u8 {
        let signed = SignedGovOp::sign(approve(principal), vec![head], &founder);
        head = *signed.hash();
        chain.push(signed);
    }
    (dag, chain)
}

#[test]
fn a_chain_offered_backwards_comes_back_in_dependency_order() {
    // The case the buffer exists for: a peer hands over its suffix first.
    // Without the buffer the first insert refuses and the heal stops.
    let (dag, chain) = chain();
    let expected: Vec<Hash> = chain.iter().map(|op| *op.hash()).collect();

    let mut pending = Pending::default();
    for op in chain.into_iter().rev() {
        pending.park(op).expect("the buffer is empty");
    }
    let ready: Vec<Hash> = pending.ready(&dag).iter().map(|op| *op.hash()).collect();

    assert_eq!(ready, expected);
    assert_eq!(pending.len(), 0, "the buffer kept work it had handed over");
}

#[test]
fn an_operation_whose_ancestor_is_absent_stays_parked_and_names_it() {
    let (dag, chain) = chain();
    let absent = *chain[0].hash();

    // The tail of the chain, without the operation that roots it in the log.
    let mut pending = Pending::default();
    for op in chain.into_iter().skip(1) {
        pending.park(op).expect("the buffer is empty");
    }

    assert!(
        pending.ready(&dag).is_empty(),
        "an operation was placed on top of a hole"
    );
    assert_eq!(pending.len(), 2);
    assert_eq!(
        pending.missing(&dag),
        vec![absent],
        "the boundary of what this replica holds is exactly one hash, and a \
         predecessor that is itself parked must not be asked for"
    );
}

/// The buffer is bounded, and the operation that hits the bound is reported
/// rather than dropped.
///
/// Anyone who can reach the merge path can mint keypairs and sign
/// well-formed operations naming predecessors that will never exist, and
/// each one is retained until something places it. Nothing ever does. The
/// falsifier is the unbounded buffer: it accepts every one of them, answers
/// `Ok` to all of them, and grows until the process does.
#[test]
fn the_parked_buffer_is_bounded_and_says_so() {
    let founder = keypair(1);
    let genesis = GenesisCertificate::create(&founder, "cea-crdt", Policy::default());
    let dag = GovDag::from_genesis(genesis);

    // Operations naming a predecessor no log will ever hold, each distinct.
    let mut pending = Pending::default();
    let mut absent = [0u8; 32];
    for i in 0..MAX_PENDING {
        absent[..8].copy_from_slice(&(i as u64).to_be_bytes());
        let op = SignedGovOp::sign(
            approve(2),
            vec![Hash::from_bytes(absent)],
            &keypair(u8::try_from(i % 200).unwrap_or(0).saturating_add(2)),
        );
        pending.park(op).expect("the buffer is not full yet");
    }
    assert_eq!(pending.len(), MAX_PENDING);

    absent[..8].copy_from_slice(&u64::MAX.to_be_bytes());
    let overflow = SignedGovOp::sign(approve(3), vec![Hash::from_bytes(absent)], &founder);
    assert_eq!(
        pending.park(overflow.clone()),
        Err(*overflow.hash()),
        "a full buffer accepted one more, so nothing bounds it"
    );
    assert_eq!(pending.len(), MAX_PENDING);
    assert!(pending.ready(&dag).is_empty(), "none of them are placeable");
}

#[test]
fn a_merge_that_named_nothing_to_fetch_is_complete() {
    assert!(Merged::default().is_complete());
    let merged = Merged::new(Vec::new(), vec![Hash::from_bytes([3u8; 32])], Vec::new());
    assert!(!merged.is_complete());
    assert_eq!(merged.missing().len(), 1);
}
