//! Resolving the governance cut a model operation declared.

use moirai_protocol::governance::{gref::Gref, hash::Hash};

use crate::dag::GovDag;

/// What this replica can say about a cut somebody else declared.
///
/// # Two answers, and neither of them is a rejection
///
/// A gref is a causal dependency, so the only two honest answers are "I can
/// judge this now" and "I am missing these". Refusing would destroy honest work
/// over transient lag, and admitting blind would let a revoked writer's
/// operations through on exactly the replicas that have not yet heard about the
/// revocation. The plane boundary holds; it never drops.
///
/// # Why the missing half names hashes
///
/// Because that list *is* the fetch request, and it can only exist because the
/// gref is an explicit list of heads rather than a digest. Under a digest a
/// lagging receiver would know only that it disagreed, with nothing to ask for;
/// and a receiver that was *ahead* would compute a different digest over its own
/// heads and could not tell that the writer's cut already lay in its past. That
/// second case is the common one, and it has to cost no round trip at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resolution {
    /// Every named head is held. The cut is exactly the head list, ready to
    /// fold at.
    ///
    /// This is the answer whether the receiver is level with the writer or far
    /// ahead of it: being ahead is not a mismatch, it is having the writer's
    /// past in your own past, and the fold at the named cut recovers precisely
    /// the view the writer was acting under.
    Resolved {
        /// The heads to fold at, sorted.
        cut: Vec<Hash>,
    },
    /// Some named heads are absent. Exactly those, and nothing else.
    Missing {
        /// The governance operations to fetch, sorted. The peer that delivered
        /// the frame necessarily applied them first, so the fetch always has a
        /// live source.
        missing: Vec<Hash>,
    },
}

impl Resolution {
    /// Whether the declared cut can be folded here and now.
    pub const fn is_resolved(&self) -> bool {
        matches!(self, Self::Resolved { .. })
    }

    /// The heads to fetch, empty when there is nothing to fetch.
    pub fn missing(&self) -> &[Hash] {
        match self {
            Self::Missing { missing } => missing,
            Self::Resolved { .. } => &[],
        }
    }
}

impl GovDag {
    /// Whether every head a cut names is held here.
    ///
    /// The gate's half of [`GovDag::resolve`], separated out because the gate
    /// runs once per delivered operation and never reads the cut: the full
    /// answer allocates a `Vec<Hash>` for the resolved case that the one caller
    /// immediately discards. Same predicate, same empty-gref rule, no
    /// allocation on the common path.
    pub fn resolves(&self, gref: &Gref) -> bool {
        gref.is_empty() || gref.heads().iter().all(|head| self.contains(head))
    }

    /// Classify the governance cut a model operation declared.
    ///
    /// The empty gref resolves at the genesis and nothing later. It is not a
    /// wildcard: an operation that declares no governance context is judged
    /// under the cluster's founding state, which is the strictest reading
    /// available and the one that cannot be manufactured by omitting a field.
    pub fn resolve(&self, gref: &Gref) -> Resolution {
        if gref.is_empty() {
            return Resolution::Resolved {
                cut: vec![*self.session_id().as_hash()],
            };
        }
        let missing: Vec<Hash> = gref
            .heads()
            .iter()
            .filter(|head| !self.contains(head))
            .copied()
            .collect();
        if missing.is_empty() {
            Resolution::Resolved {
                cut: gref.heads().to_vec(),
            }
        } else {
            Resolution::Missing { missing }
        }
    }
}

#[cfg(test)]
mod tests {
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
}
