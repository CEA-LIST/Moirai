//! What the governance plane decides, and how little of it the model plane
//! hears.

use moirai_protocol::governance::{admission::Admission, hash::Hash};

/// The governance plane's answer about one model operation.
///
/// # Five values here, two at the boundary
///
/// The plane distinguishes *why* it is not admitting something, because each
/// reason is lifted by different evidence and a replica that confuses them
/// waits for the wrong thing. A missing governance prefix is repaired by
/// pulling named operations from the peer that sent the frame. A writer the
/// cluster does not admit is repaired by an `approve`, or never. A fence is
/// lifted only by a surviving member's operation tying the fenced one into the
/// model DAG. The delivery path needs none of those distinctions — it holds,
/// and asks again — so [`Admission`] carries two values and this carries five.
///
/// The two admitting answers are separated for the same reason the refusing
/// ones are: [`Verdict::Admit`] is a statement about the membership *now* and
/// would be re-derived identically at every consultation, while
/// [`Verdict::Survived`] is a statement about evidence, is permanent once given,
/// and is written to the durable fence record. A caller that could not tell them
/// apart could not write that record.
///
/// What none of them carries is a rejection. Refusing an operation because its
/// governance context has not arrived would destroy honest work over transient
/// lag, which is the silent drop this whole design exists to stop reproducing
/// at the plane boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// The writer is authorised under the cut it declared. Deliver.
    Admit,
    /// The writer was revoked, this operation raced the revocation, and a
    /// surviving member's operation has tied it into the model DAG. Deliver, and
    /// never ask again.
    ///
    /// Permanent by construction rather than by convention: the answer is
    /// written to the fence record the first time it is given, and every later
    /// consultation reads it back from there instead of re-deriving it. So a
    /// tying member revoked afterwards cannot withdraw an acquittal it has
    /// already given, which is the *monotone* half of monotone survival and the
    /// half a re-derivation would quietly lose.
    Survived,
    /// The writer is not a principal this replica's governance state admits to
    /// a model log.
    ///
    /// Either revoked or never approved, and the fold answers the two alike on
    /// purpose — see [`crate::GovView::role_of`]. It is also what an
    /// [`Observer`] gets: the audit role holds the governance stream and writes
    /// nothing, so an operation signed under it belongs in no model log.
    ///
    /// # Judged at the receiver's heads, not at the writer's declared cut
    ///
    /// This is the one place the plane deliberately does *not* fold at the cut
    /// the writer named, and the reason is that folding there would make the
    /// rule self-defeating: a revoked writer chooses its own gref, so it would
    /// simply keep declaring the last cut in which it was still a member. D2
    /// states the rule the other way round — when a receiver applies
    /// `revoke(a)`, its gate stops admitting new operations by `a` in every
    /// model log in the same instant — and that is a statement about the
    /// receiver's governance state. The design names two residuals in its
    /// limits: an operation already delivered before the revocation arrived is
    /// not withdrawn, and backdating inside the pre-stability window is
    /// attributable after the fact rather than prevented.
    ///
    /// # What this verdict is *not* used for, and why that matters
    ///
    /// It is permanent — nothing lifts it — and it maps to a hold, while
    /// `Tcsb::is_causally_ready` still quantifies over the held origin's column.
    /// So a permanently held operation blocks every causally later operation
    /// from every honest replica. That is why an operation *concurrent* with the
    /// revocation of its author is [`Verdict::Fenced`] and not this: a fence is
    /// liftable, and it is what stops one revocation from ending convergence
    /// between two members that both remain admitted.
    ///
    /// This verdict is reserved for the cases where nothing could lift it
    /// honestly: a principal the cluster never approved, a refuted signature,
    /// and a revoked writer that issued the operation under a governance cut
    /// *containing its own revocation* — which is not a race but a writer that
    /// had been told and wrote anyway.
    ///
    /// An id that does not spell a public key never reaches this verdict. A
    /// hostname is not a principal, nobody signed for it, and the governance
    /// plane has no opinion to offer about it — see `GovPlane::writes_model_ops`
    /// for the door that leaves open until model operations are signed.
    ///
    /// [`Observer`]: crate::policy::Role::Observer
    Unauthorized,
    /// The declared governance cut names operations this replica does not hold.
    ///
    /// Carries exactly which ones, rather than a bare "behind", because that
    /// list is the fetch request. An opaque digest could not produce it, which
    /// is why the gref is an explicit list of hashes in the first place.
    AwaitingGovernance {
        /// The heads named by the writer that this replica cannot resolve.
        missing: Vec<Hash>,
    },
    /// The writer was revoked, and this operation was concurrent with the
    /// revocation.
    ///
    /// Tentative by construction, and acceptable permanently and at every
    /// replica once some surviving member's operation names it as a predecessor.
    /// The tie is operational rather than declarative because a witness that
    /// delivered the operation and then died without publishing anything must
    /// not decide the outcome — evidence has to travel with the log. See
    /// [`crate::fence`], which holds both the predicate and the record.
    ///
    /// # How "concurrent" is decided, and what a liar gets for lying
    ///
    /// From the gref: the operation is concurrent with the revocation exactly
    /// when the revocation is *not* in the causal past of the governance cut its
    /// writer declared. A revoked writer chooses its own gref, so it can always
    /// claim a cut from before its revocation — and that buys it a fence rather
    /// than an admission, which is the point. Backdating cannot admit anything;
    /// only a survivor's tie can, and a survivor that ties a liar's work has
    /// vouched for it in the log where everybody can see. That is the
    /// after-the-fact attributability D2 accepts as its residual, made concrete.
    Fenced,
}

impl Verdict {
    /// Reduce to the two answers the delivery path understands.
    ///
    /// The whole of the dependency between the two crates runs through this
    /// function, in one direction.
    pub const fn admission(&self) -> Admission {
        match self {
            Self::Admit | Self::Survived => Admission::Admit,
            Self::AwaitingGovernance { .. } | Self::Unauthorized | Self::Fenced => Admission::Hold,
        }
    }

    /// Whether this answer is one the durable fence record has to carry.
    ///
    /// The two answers a revocation race produces, and nothing else. It is what
    /// keeps the write lock off the hot path: a plane is read to decide, and
    /// written only when the decision was about a fence — which happens for a
    /// revoked writer's concurrent work and for no other operation in the
    /// system.
    pub const fn is_fence_outcome(&self) -> bool {
        matches!(self, Self::Fenced | Self::Survived)
    }

    /// The governance operations that would lift an `AwaitingGovernance`
    /// verdict, and nothing for the other three.
    ///
    /// Empty is the honest answer for the other three rather than a placeholder
    /// one: an unauthorized writer is not repaired by fetching anything, and
    /// neither is a fence. Naming operations there would send a receiver after
    /// evidence that would not change the verdict when it arrived.
    pub fn missing(&self) -> &[Hash] {
        match self {
            Self::AwaitingGovernance { missing } => missing,
            Self::Admit | Self::Survived | Self::Unauthorized | Self::Fenced => &[],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_verdict_that_is_not_admit_holds_rather_than_drops() {
        assert_eq!(Verdict::Admit.admission(), Admission::Admit);
        assert_eq!(Verdict::Survived.admission(), Admission::Admit);
        assert_eq!(Verdict::Unauthorized.admission(), Admission::Hold);
        assert_eq!(Verdict::Fenced.admission(), Admission::Hold);
        assert_eq!(
            Verdict::AwaitingGovernance {
                missing: vec![Hash::from_bytes([1u8; 32])]
            }
            .admission(),
            Admission::Hold
        );
    }

    #[test]
    fn a_lagging_verdict_names_the_operations_to_fetch() {
        let head = Hash::from_bytes([7u8; 32]);
        let verdict = Verdict::AwaitingGovernance {
            missing: vec![head],
        };
        assert_eq!(verdict.missing(), &[head]);
        // Neither a fence nor an unadmitted writer is repaired by fetching
        // governance, so neither names anything.
        assert!(Verdict::Fenced.missing().is_empty());
        assert!(Verdict::Unauthorized.missing().is_empty());
        assert!(Verdict::Admit.missing().is_empty());
        assert!(Verdict::Survived.missing().is_empty());
    }

    /// The record is written for a revocation race and for nothing else, which
    /// is what keeps the write lock off every other operation's path.
    #[test]
    fn only_the_two_fence_answers_are_written_to_the_record() {
        assert!(Verdict::Fenced.is_fence_outcome());
        assert!(Verdict::Survived.is_fence_outcome());
        assert!(!Verdict::Admit.is_fence_outcome());
        assert!(!Verdict::Unauthorized.is_fence_outcome());
        assert!(
            !Verdict::AwaitingGovernance {
                missing: vec![Hash::from_bytes([1u8; 32])]
            }
            .is_fence_outcome()
        );
    }
}
