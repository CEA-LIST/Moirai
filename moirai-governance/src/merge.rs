//! Taking a peer's governance history into this replica's, in any order.
//!
//! # Why a buffer, and not a caller that sorts
//!
//! [`GovDag::insert`] refuses an operation whose predecessors are absent, and
//! that refusal is right: a DAG with a hole in it has cuts nobody can fold, so
//! every fold taken against it would answer a question about a governance state
//! no replica holds. But it makes "take these operations" a request a caller can
//! only satisfy by topologically sorting them first, and a partition heal is
//! exactly where that breaks down. The operations arrive in whatever order the
//! peer's gossip produced them, a peer may hand over its own suffix before an
//! ancestor that a third replica is still relaying, and a caller that sorted
//! would be keeping a second copy of the DAG's own ordering rule — which is how
//! two implementations of one rule start disagreeing.
//!
//! So the plane takes them in any order and parks what it cannot place yet.
//! Parking rather than refusing is the same choice the plane boundary makes
//! about model operations, for the same reason: an operation that is *early* is
//! not invalid, and dropping it would lose governance over transient lag.
//!
//! # What is refused rather than parked
//!
//! Two shapes that can never become applicable however long they wait: a second
//! genesis, and a non-genesis naming no predecessor. Both are second roots, and
//! a DAG with two roots has no common causal prefix for arbitration to happen
//! at. They are named in [`Merged::refused`] rather than dropped, because a peer
//! that sends either is broken or lying, and a parked operation that can never
//! be placed is a leak that looks exactly like lag from outside.
//!
//! # Why "nothing to fetch" is the same statement as "nothing parked"
//!
//! [`Merged::is_complete`] reads the missing list alone, and that is sound
//! rather than approximate. A parked operation has at least one predecessor the
//! DAG does not hold — otherwise `Pending::ready` would have yielded it — and
//! that predecessor is either parked as well or absent from both, in which case
//! it is reported as missing. Following the parked chain downwards is finite, so
//! it terminates at an operation with an absent, unparked predecessor. Parked
//! non-empty therefore implies missing non-empty, and one number answers both
//! questions.

use std::collections::{BTreeMap, BTreeSet};

use moirai_protocol::governance::hash::Hash;

use crate::{dag::GovDag, op::SignedGovOp};

/// What one merge did to a replica's governance state.
///
/// Three lists, because a heal has three outcomes and a caller acts differently
/// on each: what moved, what has to be fetched before the rest can move, and
/// what this replica will never take whatever else arrives.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Merged {
    applied: Vec<Hash>,
    missing: Vec<Hash>,
    refused: Vec<Hash>,
}

impl Merged {
    /// The operations this merge put into the log, in the order it applied
    /// them.
    ///
    /// A dependency order rather than the order the caller offered them in,
    /// which is the whole service the buffer provides. Redeliveries of
    /// operations already held are absent: they moved nothing, and counting
    /// them would make the length a function of the gossip topology rather than
    /// of the governance history.
    pub fn applied(&self) -> &[Hash] {
        &self.applied
    }

    /// The governance operations this replica must obtain before the rest of
    /// what it was handed can be applied.
    ///
    /// The same shape as [`crate::Verdict::AwaitingGovernance`]'s list and for
    /// the same reason: it *is* the fetch request. The peer that sent the batch
    /// necessarily applied these first, so the fetch always has a live source.
    pub fn missing(&self) -> &[Hash] {
        &self.missing
    }

    /// The operations refused outright, by hash.
    ///
    /// Never parked and never retried, because neither shape becomes valid with
    /// time. See this module's header for the two of them.
    pub fn refused(&self) -> &[Hash] {
        &self.refused
    }

    /// Whether everything the plane is holding for later has now been placed.
    ///
    /// Reads the missing list alone; the module header argues why that is the
    /// same statement as "nothing is parked".
    pub fn is_complete(&self) -> bool {
        self.missing.is_empty()
    }

    /// Assemble a report. Crate-internal: only a merge is entitled to say what
    /// a merge did.
    pub(crate) const fn new(applied: Vec<Hash>, missing: Vec<Hash>, refused: Vec<Hash>) -> Self {
        Self {
            applied,
            missing,
            refused,
        }
    }
}

/// The most governance operations one replica will hold waiting for their
/// predecessors.
///
/// # Why there is a number here at all
///
/// A `SignedGovOp` proves its own signature — that is the type's invariant —
/// but a signature is proof that *some* key signed, not that an admitted
/// principal did, and authority is only decided later in the fold. So anyone who
/// can reach the merge path can mint keypairs and sign operations naming
/// predecessor hashes that do not exist, and each one would otherwise be
/// retained for ever: nothing places it, nothing evicts it, and
/// [`Merged::missing`] would go on naming hashes no peer can supply. This
/// module's own header calls that shape "a leak that looks exactly like lag from
/// outside" and then, until this bound existed, left it unbounded.
///
/// The number is generous against the workload it is for. The buffer holds one
/// partition's governance operations across a heal and is empty on a converged
/// replica, so a cluster that reaches this has a fault to report rather than a
/// heal to finish.
pub(crate) const MAX_PENDING: usize = 4096;

/// Governance operations that arrived before their predecessors did.
///
/// Keyed by hash so that a redelivery replaces rather than duplicates, and
/// ordered rather than hashed for the reason [`GovDag`] gives: what a replica
/// does must not depend on a per-process hash seed.
#[derive(Clone, Debug, Default)]
pub(crate) struct Pending(BTreeMap<Hash, SignedGovOp>);

impl Pending {
    /// Hold an operation until the log can take it, or report that the buffer
    /// is full.
    ///
    /// The full buffer answers `Err(hash)` rather than dropping quietly, so the
    /// caller reports it as a refusal. A redelivery of something already parked
    /// is admitted whatever the occupancy, because it replaces rather than adds
    /// and turning it away would make a peer's retry look like an attack.
    pub(crate) fn park(&mut self, op: SignedGovOp) -> Result<(), Hash> {
        let hash = *op.hash();
        if self.0.len() >= MAX_PENDING && !self.0.contains_key(&hash) {
            return Err(hash);
        }
        self.0.insert(hash, op);
        Ok(())
    }

    /// How many operations are waiting.
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// Remove and return everything `dag` can now accept, in an order it will
    /// accept them in.
    ///
    /// Repeated passes rather than a topological sort, because the sort would
    /// need an edge set spanning the buffer *and* the DAG, and the pass already
    /// has both: an operation is placeable when every predecessor is either in
    /// the log or was placed by an earlier pass. Within one pass no operation
    /// depends on another in the same pass — a dependent one would have failed
    /// the test, since its predecessor was not placed by an *earlier* pass — so
    /// the caller may insert a pass in any order.
    ///
    /// # Cost
    ///
    /// One pass per level of the parked chain, each linear in what is still
    /// parked. That is quadratic in the worst case, which is a peer handing over
    /// a long chain in exactly reverse order; the buffer holds a partition's
    /// governance operations and is empty on a converged replica, so this is a
    /// heal-time cost and not a delivery-path one.
    pub(crate) fn ready(&mut self, dag: &GovDag) -> Vec<SignedGovOp> {
        let mut placed: BTreeSet<Hash> = BTreeSet::new();
        let mut order: Vec<Hash> = Vec::new();
        loop {
            let pass: Vec<Hash> = self
                .0
                .iter()
                .filter(|(hash, _)| !placed.contains(*hash))
                .filter(|(_, op)| {
                    op.predecessors()
                        .iter()
                        .all(|pred| dag.contains(pred) || placed.contains(pred))
                })
                .map(|(hash, _)| *hash)
                .collect();
            if pass.is_empty() {
                break;
            }
            placed.extend(pass.iter().copied());
            order.extend(pass);
        }
        order
            .into_iter()
            .filter_map(|hash| self.0.remove(&hash))
            .collect()
    }

    /// The hashes that would unblock what is still parked.
    ///
    /// A predecessor that is itself parked is not named: fetching it would
    /// return an operation this replica already has, and the caller would come
    /// back with the same list. What is named is exactly the boundary of what
    /// this replica holds, which is what a peer can actually answer.
    /// Sorted and deduplicated, which is what the `BTreeSet` is for: one
    /// predecessor is commonly named by several parked operations, and a fetch
    /// request that asked for it once per namer would be a request whose size is
    /// a function of the buffer rather than of the boundary.
    /// What one parked operation waits for, or `None` when it is not parked:
    /// every hash reachable from it through its predecessors, directly or
    /// through other parked operations, that neither `dag` nor this buffer
    /// holds (DT.21, the door's `missing`).
    pub(crate) fn missing_of(&self, hash: &Hash, dag: &GovDag) -> Option<Vec<Hash>> {
        self.0.get(hash)?;
        let mut seen: BTreeSet<Hash> = BTreeSet::new();
        let mut missing: BTreeSet<Hash> = BTreeSet::new();
        let mut stack = vec![*hash];
        while let Some(next) = stack.pop() {
            if !seen.insert(next) {
                continue;
            }
            match self.0.get(&next) {
                Some(op) => stack.extend(
                    op.predecessors()
                        .iter()
                        .filter(|pred| !dag.contains(pred))
                        .copied(),
                ),
                None => {
                    missing.insert(next);
                }
            }
        }
        Some(missing.into_iter().collect())
    }

    pub(crate) fn missing(&self, dag: &GovDag) -> Vec<Hash> {
        let boundary: BTreeSet<Hash> = self
            .0
            .values()
            .flat_map(SignedGovOp::predecessors)
            .filter(|pred| !dag.contains(pred) && !self.0.contains_key(pred))
            .copied()
            .collect();
        boundary.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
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
}
