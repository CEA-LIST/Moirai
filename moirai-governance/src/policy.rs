//! Authority as data: the values a policy-change operation writes.

use crate::{
    encoding::{Canonical, CanonicalWriter},
    principal::Principal,
};

/// What a principal is allowed to do once admitted.
///
/// # Why an enum here and a lattice later
///
/// D2 says the role lattice is a policy value, and it will be — a table written
/// by a policy-change operation rather than a Rust enum. What the branch needs
/// first is one distinction the fold cannot do without: the non-strandedness
/// check requires knowing which principals are administrators, because an
/// operation whose post-state would empty the admin role is invalid. Everything
/// past that distinction is deferred rather than guessed at.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum Role {
    /// May write governance operations, subject to the quorum in force.
    Admin,
    /// May write model operations in the logs the cluster governs.
    Member,
    /// Holds the governance stream and writes nothing.
    ///
    /// This is the audit replica of the D2 architecture, and its defining
    /// property is negative: it occupies no matrix-clock column in any model
    /// log, because a compliance replica with a column would pin every
    /// stability frontier to its own lag and turn the audit function into a
    /// stability hostage.
    Observer,
}

impl Role {
    /// The tag this role carries in a preimage.
    ///
    /// Written out rather than taken from the discriminant, because reordering
    /// the variants must not change what a signature covers.
    const fn tag(self) -> u8 {
        match self {
            Self::Admin => 1,
            Self::Member => 2,
            Self::Observer => 3,
        }
    }
}

impl Canonical for Role {
    fn write_canonical(&self, out: &mut CanonicalWriter) {
        out.u8(self.tag());
    }
}

/// What kind of principal holds a key.
///
/// The distinction is the reason this system has a governance plane at all:
/// agents write membership at machine speed, and an agent's authority has to be
/// traceable to a human who answers for it. Recording the binding at admission
/// is what makes "who approved this" a question the log can answer later.
#[derive(
    Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
// `Copy` only where a principal is one: the lite principal is a string, so the
// lite build clones what the crypto build copies, and shared code spells both
// as `to_owned`.
#[cfg_attr(feature = "gov-crypto", derive(Copy))]
pub enum Credential {
    /// A person.
    Human,
    /// An autonomous agent, bound to the human accountable for it.
    Agent {
        /// The principal who answers for this agent's actions.
        accountable_to: Principal,
    },
}

impl Canonical for Credential {
    fn write_canonical(&self, out: &mut CanonicalWriter) {
        match self {
            Self::Human => out.u8(1),
            Self::Agent { accountable_to } => {
                out.u8(2);
                accountable_to.write_canonical(out);
            }
        }
    }
}

/// How concurrent operations on the same principal are arbitrated.
///
/// # Why this is a value and not code
///
/// Every surveyed system hard-codes its answer — seniority in localfirst/auth
/// and Keyhive, strong removal in p2panda — and the choice is exactly what a
/// cluster's operators disagree about. Holding it as a policy value means a
/// cluster can state its own and that a comparison against the shipped
/// alternatives is a configuration rather than a fork. The arbitrating value is
/// the one folded at the greatest common causal prefix of the whole conflict
/// set, so a policy change concurrent with a conflict never arbitrates it.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Serialize,
    serde::Deserialize,
)]
pub enum TieBreak {
    /// A concurrent revoke beats a concurrent grant. The shipped default.
    ///
    /// Asymmetric on purpose: a wrong denial is repaired by re-granting, and a
    /// wrong admission has already shipped ciphertext to somebody who should
    /// not have it. The asymmetry is in the consequences, not in the mechanism.
    #[default]
    DenyPrecedence,
    /// A concurrent grant beats a concurrent revoke.
    ///
    /// The honest opposite arm, and it is here so that the claim above is a
    /// configuration a cluster can refuse rather than an assumption baked into
    /// the fold. Availability-first clusters that would rather re-revoke than
    /// stall honest work choose it knowingly.
    GrantPrecedence,
}

impl TieBreak {
    /// The tag this value carries in a preimage.
    const fn tag(self) -> u8 {
        match self {
            Self::DenyPrecedence => 1,
            Self::GrantPrecedence => 2,
        }
    }

    /// Where this value sits in the restriction order: higher is stricter.
    ///
    /// Concurrent policy changes resolve by taking the more restrictive value
    /// on each key, so the two arms have to be *comparable* rather than merely
    /// distinct. Denying is stricter than granting for the same asymmetry the
    /// default rests on: a wrong denial is repaired by re-granting, a wrong
    /// admission has already shipped ciphertext.
    const fn restriction_rank(self) -> u8 {
        match self {
            Self::GrantPrecedence => 0,
            Self::DenyPrecedence => 1,
        }
    }
}

impl Canonical for TieBreak {
    fn write_canonical(&self, out: &mut CanonicalWriter) {
        out.u8(self.tag());
    }
}

/// The policy in force at a cut of the governance DAG.
///
/// Quorums are counts of admin approvals, because that is the shape the
/// non-strandedness meta-rule needs: a policy change is valid only under the
/// quorum of the *old* policy, so a cluster cannot lower its own bar in one
/// step.
///
/// The derived `Ord` below is a storage order for `BTreeMap` keys and is not
/// the restriction order. See [`Policy::is_at_least_as_restrictive_as`].
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct Policy {
    /// Admin approvals required to admit a principal.
    admission_quorum: u16,
    /// Admin approvals required to revoke one.
    revocation_quorum: u16,
    /// Admin approvals required to change this policy.
    policy_change_quorum: u16,
    /// How a concurrent grant and revoke on one principal resolve.
    tie_break: TieBreak,
}

impl Policy {
    /// A policy with explicit quorums and tie-break.
    pub const fn new(
        admission_quorum: u16,
        revocation_quorum: u16,
        policy_change_quorum: u16,
        tie_break: TieBreak,
    ) -> Self {
        Self {
            admission_quorum,
            revocation_quorum,
            policy_change_quorum,
            tie_break,
        }
    }

    /// Admin approvals required to admit a principal.
    pub const fn admission_quorum(&self) -> u16 {
        self.admission_quorum
    }

    /// Admin approvals required to revoke a principal.
    pub const fn revocation_quorum(&self) -> u16 {
        self.revocation_quorum
    }

    /// Admin approvals required to change this policy.
    pub const fn policy_change_quorum(&self) -> u16 {
        self.policy_change_quorum
    }

    /// How a concurrent grant and revoke on one principal resolve.
    pub const fn tie_break(&self) -> TieBreak {
        self.tie_break
    }

    /// Whether this policy is at least as strict as `other` on every key.
    ///
    /// # The restriction order is this function, and it is not `Ord`
    ///
    /// `Policy` does derive `Ord`, and that derived order is a *storage* order
    /// and nothing else: it exists because `ClaimKind::Adopt(Policy)` is a
    /// `BTreeMap` key, and it answers by field declaration order. Nothing in the
    /// fold may use it to decide a governance outcome, and nothing does — every
    /// comparison that arbitrates goes through this function.
    ///
    /// The reason the two must not be confused is that "more restrictive" is
    /// genuinely partial: a policy that raises the admission quorum while
    /// lowering the revocation quorum is neither stricter nor laxer than the one
    /// it races. `Ord` is total, so reaching for `<` would answer that question
    /// by declaration order — a governance outcome decided by a line nobody
    /// wrote down. So the comparison is spelled out, and what it leaves
    /// uncompared falls through to the lowest operation hash, which is the same
    /// escape the membership tie-break uses and for the same reason.
    ///
    /// (This paragraph used to claim the type did not derive `Ord`, twelve lines
    /// under the derive that does. The derive is the truth; the claim was not.)
    ///
    /// Deliberately *not* a componentwise merge into a maximum: that would put
    /// a cluster under a policy no member ever signed. The arbitration picks
    /// one of the policies that were actually written.
    pub const fn is_at_least_as_restrictive_as(&self, other: &Self) -> bool {
        self.admission_quorum >= other.admission_quorum
            && self.revocation_quorum >= other.revocation_quorum
            && self.policy_change_quorum >= other.policy_change_quorum
            && self.tie_break.restriction_rank() >= other.tie_break.restriction_rank()
    }
}

impl Default for Policy {
    /// Single-admin quorums and deny precedence.
    ///
    /// A quorum of one is what a cluster founded by one person has, and raising
    /// it is a policy-change operation the founder writes once there is someone
    /// else to raise it with. Defaulting to a higher number would make the
    /// first cluster ungovernable by its own founder.
    fn default() -> Self {
        Self::new(1, 1, 1, TieBreak::DenyPrecedence)
    }
}

impl Canonical for Policy {
    fn write_canonical(&self, out: &mut CanonicalWriter) {
        out.u16(self.admission_quorum);
        out.u16(self.revocation_quorum);
        out.u16(self.policy_change_quorum);
        self.tie_break.write_canonical(out);
    }
}

#[cfg(test)]
mod tests {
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
}
