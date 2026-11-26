use super::*;
use crate::key::{ReplicaKeypair, SEED_LENGTH};
use moirai_protocol::governance::hash::HASH_LEN;

fn keypair(seed: u8) -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
}

fn head(tag: u8) -> Hash {
    Hash::from_bytes([tag; HASH_LEN])
}

fn revoke_of(key: &ReplicaKeypair) -> GovOp {
    GovOp::Revoke {
        principal: key.public(),
    }
}

/// Signature coverage: crypto build only — the lite build has no
/// signature to verify, and its tamper property (a changed field is a
/// *different* operation, not a refused one) is the lu3 test's subject.
#[cfg(feature = "crypto")]
#[test]
fn a_signed_operation_verifies_and_a_tampered_one_does_not() {
    let admin = keypair(1);
    let victim = keypair(2);
    let signed = SignedGovOp::sign(revoke_of(&victim), vec![head(1)], &admin);

    // The honest parts rebuild.
    assert!(
        SignedGovOp::from_parts(
            signed.op().clone(),
            signed.predecessors().to_vec(),
            *signed.author(),
            *signed.signature(),
        )
        .is_ok()
    );

    // The operation, the predecessors and the author are each covered.
    for tampered in [
        SignedGovOp::from_parts(
            revoke_of(&keypair(3)),
            signed.predecessors().to_vec(),
            *signed.author(),
            *signed.signature(),
        ),
        SignedGovOp::from_parts(
            signed.op().clone(),
            vec![head(9)],
            *signed.author(),
            *signed.signature(),
        ),
        SignedGovOp::from_parts(
            signed.op().clone(),
            signed.predecessors().to_vec(),
            keypair(4).public(),
            *signed.signature(),
        ),
    ] {
        assert!(matches!(
            tampered,
            Err(GovernanceError::InvalidSignature { .. })
        ));
    }
}

#[test]
fn two_writers_holding_one_predecessor_set_produce_one_operation() {
    let admin = keypair(1);
    let victim = keypair(2);
    let one = SignedGovOp::sign(revoke_of(&victim), vec![head(1), head(2)], &admin);
    let other = SignedGovOp::sign(revoke_of(&victim), vec![head(2), head(1), head(1)], &admin);
    assert_eq!(one.hash(), other.hash());
    assert_eq!(one, other);
}

#[cfg(feature = "crypto")]
#[test]
fn moving_an_operation_to_a_different_causal_position_breaks_its_signature() {
    // A relaying peer that could rewrite predecessors would choose where in
    // the DAG an operation sits, and arbitration is defined at exactly that
    // position.
    let admin = keypair(1);
    let signed = SignedGovOp::sign(revoke_of(&keypair(2)), vec![head(1)], &admin);
    let moved = SignedGovOp::from_parts(
        signed.op().clone(),
        vec![head(1), head(2)],
        *signed.author(),
        *signed.signature(),
    );
    assert!(matches!(
        moved,
        Err(GovernanceError::InvalidSignature { .. })
    ));
}

/// Crypto build only, because the fixture enumerates `PolicyChange`,
/// which the lite build does not have; the lite identity property is lu3's.
#[cfg(feature = "crypto")]
#[test]
fn each_variant_has_its_own_identity_under_one_author_and_one_cut() {
    let admin = keypair(1);
    let subject = keypair(2).public();
    let ops = [
        GovOp::Invite {
            invitee: subject,
            role: Role::Member,
            credential: Credential::Human,
        },
        GovOp::Approve {
            principal: subject,
            role: Role::Member,
            credential: Credential::Human,
        },
        GovOp::Revoke { principal: subject },
        GovOp::Succeed {
            successor: subject,
            credential: Credential::Human,
            retiring: admin.public(),
        },
        GovOp::PolicyChange {
            policy: Policy::default(),
        },
    ];
    let hashes: Vec<Hash> = ops
        .iter()
        .map(|op| *SignedGovOp::sign(op.clone(), vec![head(1)], &admin).hash())
        .collect();
    for (i, one) in hashes.iter().enumerate() {
        for other in &hashes[i + 1..] {
            assert_ne!(one, other);
        }
    }
}

/// Crypto build only, for the fixture's `PolicyChange` arm.
#[cfg(feature = "crypto")]
#[test]
fn the_subject_is_the_principal_the_operation_is_about() {
    let subject = keypair(2).public();
    assert_eq!(
        GovOp::Revoke { principal: subject }.subject(),
        Some(&subject)
    );
    assert_eq!(
        GovOp::PolicyChange {
            policy: Policy::default()
        }
        .subject(),
        None
    );
    // A composite names the principal it retires, which is the half that
    // needs authority.
    let retiring = keypair(1).public();
    assert_eq!(
        GovOp::Succeed {
            successor: subject,
            credential: Credential::Human,
            retiring,
        }
        .subject(),
        Some(&retiring)
    );
}

#[test]
fn a_composite_that_swaps_its_two_principals_is_a_different_operation() {
    // The successor and the retiree occupy fixed positions in the preimage,
    // so a relaying peer cannot turn a handover into its reverse.
    let admin = keypair(1);
    let successor = keypair(2).public();
    let forward = SignedGovOp::sign(
        GovOp::Succeed {
            successor: successor.to_owned(),
            credential: Credential::Human,
            retiring: admin.public(),
        },
        vec![head(1)],
        &admin,
    );
    let reversed = SignedGovOp::sign(
        GovOp::Succeed {
            successor: admin.public(),
            credential: Credential::Human,
            retiring: successor,
        },
        vec![head(1)],
        &admin,
    );
    assert_ne!(forward.hash(), reversed.hash());
}
