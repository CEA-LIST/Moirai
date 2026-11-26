use super::*;
use crate::key::{ReplicaKeypair, SEED_LENGTH};

fn bytes_of(value: &impl Canonical) -> Vec<u8> {
    let mut out = CanonicalWriter::new();
    value.write_canonical(&mut out);
    out.finish()
}

#[test]
fn the_shipped_default_is_deny_precedence() {
    assert_eq!(Policy::default().tie_break(), TieBreak::DenyPrecedence);
    assert_eq!(TieBreak::default(), TieBreak::DenyPrecedence);
}

#[test]
fn two_policies_that_differ_only_in_the_tie_break_encode_differently() {
    // The tie-break is a value the signature has to cover, or an operation
    // could be replayed under the other arm.
    let deny = Policy::new(2, 2, 3, TieBreak::DenyPrecedence);
    let grant = Policy::new(2, 2, 3, TieBreak::GrantPrecedence);
    assert_ne!(bytes_of(&deny), bytes_of(&grant));
}

#[test]
fn quorums_reach_the_preimage_in_a_fixed_order() {
    let one = Policy::new(1, 2, 3, TieBreak::DenyPrecedence);
    let permuted = Policy::new(3, 2, 1, TieBreak::DenyPrecedence);
    assert_ne!(bytes_of(&one), bytes_of(&permuted));
}

#[test]
fn an_agents_accountable_human_is_part_of_its_credential() {
    let human = ReplicaKeypair::from_seed(&[1u8; SEED_LENGTH]).public();
    let other = ReplicaKeypair::from_seed(&[2u8; SEED_LENGTH]).public();
    assert_ne!(
        bytes_of(&Credential::Agent {
            accountable_to: human.to_owned()
        }),
        bytes_of(&Credential::Agent {
            accountable_to: other
        })
    );
    assert_ne!(
        bytes_of(&Credential::Human),
        bytes_of(&Credential::Agent {
            accountable_to: human
        })
    );
}

#[test]
fn roles_are_distinguishable_in_a_preimage() {
    assert_ne!(bytes_of(&Role::Admin), bytes_of(&Role::Member));
    assert_ne!(bytes_of(&Role::Member), bytes_of(&Role::Observer));
}

#[test]
fn the_restriction_order_leaves_a_traded_quorum_uncompared() {
    let strict = Policy::new(3, 1, 1, TieBreak::DenyPrecedence);
    let strict_elsewhere = Policy::new(1, 3, 1, TieBreak::DenyPrecedence);
    // Neither dominates: this is the case the lowest-hash fallback exists
    // for, and a derived `Ord` would have hidden it behind field order.
    assert!(!strict.is_at_least_as_restrictive_as(&strict_elsewhere));
    assert!(!strict_elsewhere.is_at_least_as_restrictive_as(&strict));
}

#[test]
fn raising_a_quorum_or_denying_first_is_the_stricter_direction() {
    let lax = Policy::new(1, 1, 1, TieBreak::GrantPrecedence);
    let strict = Policy::new(2, 2, 2, TieBreak::DenyPrecedence);
    assert!(strict.is_at_least_as_restrictive_as(&lax));
    assert!(!lax.is_at_least_as_restrictive_as(&strict));
    // Reflexive, so an unchanged policy never loses to itself.
    assert!(lax.is_at_least_as_restrictive_as(&lax));
}
