//! The membership view a cut of the governance DAG folds to.

use std::collections::{BTreeMap, BTreeSet};

use moirai_protocol::governance::hash::Hash;

use crate::{
    policy::{Credential, Policy, Role, TieBreak},
    principal::Principal,
};

/// What a principal holds once the fold has decided about it.
///
/// Role and credential travel together because they are decided together: a
/// principal's authority and the human who answers for it are written by the
/// same operation, so a view that could report one without the other would
/// invite exactly the question "approved by whom, and accountable to whom" that
/// the governance plane exists to answer.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "crypto", derive(Copy))]
pub struct Membership {
    role: Role,
    credential: Credential,
}

impl Membership {
    /// What this principal is allowed to do.
    pub const fn role(&self) -> Role {
        self.role
    }

    /// What kind of principal it is, and for an agent, who answers for it.
    ///
    /// By reference, because the lite build's principal is a string: a copy
    /// here would be an allocation per question in one mode and free in the
    /// other, and no caller needs ownership.
    pub const fn credential(&self) -> &Credential {
        &self.credential
    }

    /// Build a membership entry. Crate-internal: the only legitimate author of
    /// one is the fold, and a membership nobody folded is a membership nobody
    /// signed for.
    pub(crate) const fn new(role: Role, credential: Credential) -> Self {
        Self { role, credential }
    }
}

/// An outstanding offer of membership.
///
/// Changes no member set — that is what `Approve` is for — but it is what
/// carries an invitee's public key into the DAG before anybody has admitted it,
/// which is what an invitee shows a bootnode while it is still a stranger.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "crypto", derive(Copy))]
pub struct Invitation {
    role: Role,
    credential: Credential,
    inviter: Principal,
}

impl Invitation {
    /// The role the offer is for.
    pub const fn role(&self) -> Role {
        self.role
    }

    /// The credential class recorded at the offer.
    ///
    /// By reference, for [`Membership::credential`]'s reason.
    pub const fn credential(&self) -> &Credential {
        &self.credential
    }

    /// Who made the offer, which is who an approver checks the authority of.
    pub const fn inviter(&self) -> &Principal {
        &self.inviter
    }

    /// Build an invitation record. Crate-internal, for the same reason
    /// [`Membership::new`] is.
    pub(crate) const fn new(role: Role, credential: Credential, inviter: Principal) -> Self {
        Self {
            role,
            credential,
            inviter,
        }
    }
}

/// What a set of mutually concurrent decisions is about.
///
/// A principal, or the policy itself. The policy is a subject rather than a
/// special case because concurrent policy changes are arbitrated by the same
/// machinery that arbitrates concurrent grants and revokes: one conflict set,
/// one cut, one verdict. Two mechanisms for one rule is how they drift apart.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "crypto", derive(Copy))]
pub enum Subject {
    /// A principal's membership and role.
    Principal(Principal),
    /// The policy in force.
    Policy,
}

/// The record of one n-ary arbitration: what raced, where it was judged, and
/// what won.
///
/// # Why this is in the view rather than in a log line
///
/// Because "one fold at one cut" is the claim, and a claim that leaves no trace
/// is a claim a pairwise cascade also satisfies from the outside. A cascade
/// produces *n − 1* verdicts where the joint rule produces one, so counting
/// these is what separates the two implementations. `gu3` counts them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Arbitration {
    conflict: Vec<Hash>,
    cut: Vec<Hash>,
    tie_break: TieBreak,
    winner: Hash,
}

impl Arbitration {
    /// The decisions that raced, each named by the lowest hash among the
    /// operations that voted for it, sorted.
    pub fn conflict(&self) -> &[Hash] {
        &self.conflict
    }

    /// The frontier of the greatest common causal prefix of the whole conflict
    /// set: the one cut the arbitrating policy was folded at.
    pub fn cut(&self) -> &[Hash] {
        &self.cut
    }

    /// The tie-break in force at that cut, which is the value that arbitrated.
    ///
    /// A policy change concurrent with the conflict is *not* in the cut, so it
    /// cannot appear here. That is the whole content of `gu2`.
    pub const fn tie_break(&self) -> TieBreak {
        self.tie_break
    }

    /// The decision that carried the outcome.
    pub const fn winner(&self) -> &Hash {
        &self.winner
    }

    /// Build an arbitration record. Crate-internal: only the fold arbitrates.
    pub(crate) fn new(
        conflict: Vec<Hash>,
        cut: Vec<Hash>,
        tie_break: TieBreak,
        winner: Hash,
    ) -> Self {
        Self {
            conflict,
            cut,
            tie_break,
            winner,
        }
    }
}

/// The governance state at one cut of the DAG.
///
/// # The property that matters
///
/// This is a pure function of the head set and of nothing else. No clock, no
/// socket, no arrival order, no local state. Two replicas holding the same
/// heads derive the same value here, byte for byte, whatever sequence the
/// operations reached them in — which is what makes an admission decision
/// something replicas converge on rather than negotiate. `gu1` folds a
/// generated DAG in a hundred distinct topological orders and asserts exactly
/// that.
///
/// # What is in it beyond the member set
///
/// Three records that are evidence rather than state, and each is here because
/// a rule with no observable is a rule that can be implemented as a no-op:
/// [`GovView::voids`] is what the equivocation rule removed, and `gu6` asserts
/// it grows strictly as evidence arrives; [`GovView::refused_for_stranding`] is
/// what the last-admin rule refused, and `gu7` asserts a quorum-valid
/// self-retirement lands in it; [`GovView::arbitrations`] is where concurrency
/// was resolved, and `gu3` asserts there is exactly one entry where a cascade
/// would have left several.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GovView {
    members: BTreeMap<Principal, Membership>,
    invitations: BTreeMap<Principal, Invitation>,
    policy: Policy,
    equivocators: BTreeSet<Principal>,
    voids: BTreeSet<Hash>,
    refused_for_stranding: BTreeSet<Hash>,
    arbitrations: BTreeMap<Subject, Arbitration>,
    withdrawn: BTreeSet<Principal>,
    withdrawals: BTreeMap<Principal, Hash>,
}

impl GovView {
    /// Everyone the cluster has admitted, and what each of them holds.
    pub const fn members(&self) -> &BTreeMap<Principal, Membership> {
        &self.members
    }

    /// What a principal holds, or `None` if it is not a member.
    ///
    /// The gate's question, and the fold's answer to it. A revoked principal
    /// and a principal nobody ever admitted are indistinguishable here on
    /// purpose: authority is what the log currently says, not a history of what
    /// it once said, and the history is in the DAG for anyone who needs it.
    pub fn role_of(&self, principal: &Principal) -> Option<Role> {
        self.members.get(principal).map(Membership::role)
    }

    /// Whether a principal is admitted at all, in any role.
    pub fn is_member(&self, principal: &Principal) -> bool {
        self.members.contains_key(principal)
    }

    /// The administrators, in key order.
    ///
    /// Never empty for a cut that contains a genesis: the non-strandedness rule
    /// refuses any decision whose post-state would empty this, which is what
    /// stops a quorum-valid history from freezing the cluster's governance.
    pub fn admins(&self) -> impl Iterator<Item = &Principal> {
        self.members
            .iter()
            .filter(|(_, membership)| membership.role() == Role::Admin)
            .map(|(principal, _)| principal)
    }

    /// Offers of membership nobody has acted on yet.
    pub const fn invitations(&self) -> &BTreeMap<Principal, Invitation> {
        &self.invitations
    }

    /// The policy in force at this cut.
    pub const fn policy(&self) -> &Policy {
        &self.policy
    }

    /// Principals proven to have forked their own history at this cut.
    ///
    /// Proven, not suspected: the evidence is two operations by one author that
    /// are concurrent with each other, both signed, both in this cut. An honest
    /// author always extends from its own latest operation, so a fork is a
    /// deliberate act of showing two partitions different histories.
    pub const fn equivocators(&self) -> &BTreeSet<Principal> {
        &self.equivocators
    }

    /// The operations the equivocation rule removed from this fold.
    ///
    /// Monotone in evidence: a cut that contains strictly more operations
    /// yields a void set that is a superset of this one. That property is what
    /// makes the rule safe to apply on partial information — a replica holding
    /// one half of an equivocation has merely not converged yet, and it can
    /// never compute a void set that the second half would shrink.
    pub const fn voids(&self) -> &BTreeSet<Hash> {
        &self.voids
    }

    /// The operations the last-admin rule refused, by hash.
    ///
    /// A quorum-valid retirement of the final administrator is *invalid*, not
    /// merely inadvisable, so this is not a warning: the operations named here
    /// gathered their quorum, were checked, and had no effect.
    pub const fn refused_for_stranding(&self) -> &BTreeSet<Hash> {
        &self.refused_for_stranding
    }

    /// Where concurrency was resolved, one entry per subject that had a
    /// conflict.
    pub const fn arbitrations(&self) -> &BTreeMap<Subject, Arbitration> {
        &self.arbitrations
    }

    /// The principals whose winning decision at this cut is a withdrawal.
    ///
    /// Effective withdrawals only: a `Revoke` counts here when the fold
    /// carried it (cast by administrators at its own causal position, with
    /// the revocation quorum in force at its common prefix), arbitration chose
    /// it over any concurrent decision about the same principal, and the
    /// last-admin rule did not refuse it. A `Revoke` that a member signed, or
    /// that fell short of its quorum, is in the DAG and absent here. DT.40
    /// reads this set, and only this set, to end a pending invitation's place
    /// in the stability denominator. Also the retiring half of a `Succeed`.
    pub const fn withdrawn(&self) -> &BTreeSet<Principal> {
        &self.withdrawn
    }

    /// The winning decision behind each principal in [`GovView::withdrawn`],
    /// by the identity the fold gives a decision: the lowest hash among its
    /// votes, which is also its name for the tie-break.
    ///
    /// For a single administrator's `Revoke` that is the `Revoke` itself; for
    /// a decision carried by several votes it is one of them, and the others
    /// are the votes for the same withdrawal in the governance log. Like the
    /// rest of the view it is a function of the cut, so two replicas holding
    /// the same operations name the same decision, whatever order the
    /// withdrawals reached them in, and a withdrawal the fold did not carry is
    /// never named. DT.40, rule R1m-f-p: what a durable fence record names as
    /// the withdrawal a fenced operation raced.
    pub const fn withdrawals(&self) -> &BTreeMap<Principal, Hash> {
        &self.withdrawals
    }

    /// The view of a cut that contains nothing.
    ///
    /// Reachable only by folding at an empty head list, which is what an
    /// operation declaring no governance context asks for. It has no members
    /// and carries [`Policy::default`] as a placeholder that no decision is ever
    /// judged against, because a decision needs a vote and a vote needs an
    /// operation.
    pub(crate) fn empty() -> Self {
        Self {
            members: BTreeMap::new(),
            invitations: BTreeMap::new(),
            policy: Policy::default(),
            equivocators: BTreeSet::new(),
            voids: BTreeSet::new(),
            refused_for_stranding: BTreeSet::new(),
            arbitrations: BTreeMap::new(),
            withdrawn: BTreeSet::new(),
            withdrawals: BTreeMap::new(),
        }
    }

    /// Assemble a view. Crate-internal: the fold is the only thing entitled to
    /// state what a cut means.
    ///
    /// One parameter per field, deliberately. A builder would put a second way
    /// to describe a governance state into the crate, and two descriptions of
    /// one state is how they diverge.
    #[allow(
        clippy::too_many_arguments,
        reason = "one parameter per field, as the paragraph above argues; the two \
                  DT.40 fields made it nine"
    )]
    pub(crate) const fn new(
        members: BTreeMap<Principal, Membership>,
        invitations: BTreeMap<Principal, Invitation>,
        policy: Policy,
        equivocators: BTreeSet<Principal>,
        voids: BTreeSet<Hash>,
        refused_for_stranding: BTreeSet<Hash>,
        arbitrations: BTreeMap<Subject, Arbitration>,
        withdrawn: BTreeSet<Principal>,
        withdrawals: BTreeMap<Principal, Hash>,
    ) -> Self {
        Self {
            members,
            invitations,
            policy,
            equivocators,
            voids,
            refused_for_stranding,
            arbitrations,
            withdrawn,
            withdrawals,
        }
    }
}

#[cfg(test)]
mod tests {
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
}
