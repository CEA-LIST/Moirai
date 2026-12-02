//! The governance log: an append-only, signed hash-DAG.

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, BinaryHeap},
};

use crate::seam::{gref::Gref, hash::Hash};

use crate::{
    error::GovernanceError,
    op::SignedGovOp,
    session::{GenesisCertificate, SessionId},
};

/// One cluster's governance log.
///
/// # Why this is not a Moirai log
///
/// Running G on TCSB would make the member set depend on the machinery the
/// member set is supposed to govern: TCSB's stability denominator *is* the
/// member set, and `MatrixClock::add_replica` is precisely the ungoverned door
/// this design exists to close. So G is a CRDT in the mathematical sense — a
/// grow-only set of signed operations with a deterministic fold — and is not a
/// PO-Log, has no matrix clock, and never stabilizes. Its convergence is argued
/// and tested here rather than inherited.
///
/// # What this type does, and what it does not
///
/// It stores, it verifies structure, it tracks heads, and it exposes the causal
/// vocabulary the fold is written in: [`GovDag::cut`], the frontier, and
/// [`GovDag::greatest_common_prefix`]. The fold itself is [`GovDag::fold`], and
/// gref classification is [`GovDag::resolve`].
///
/// It does not fence. The revocation fence with its operational tie predicate
/// is a statement about *model* operations and their predecessor hashes, so it
/// belongs at the plane boundary rather than here, and it is the milestone after
/// this one.
///
/// # Ordered collections, deliberately
///
/// `BTreeMap` and `BTreeSet` rather than the crate's usual `FxHashMap`, because
/// the fold has to produce the same answer at every replica and iteration order
/// is an input to that. A hash map ordered by a per-process seed is exactly the
/// kind of nondeterminism that shows up as two replicas disagreeing about a
/// member set and is reproducible nowhere.
#[derive(Clone, Debug)]
pub struct GovDag {
    /// Every operation held, keyed by its own hash.
    ops: BTreeMap<Hash, SignedGovOp>,
    /// Operations no other held operation names as a predecessor.
    heads: BTreeSet<Hash>,
    /// The root, and therefore the cluster's identity.
    session_id: SessionId,
}

impl GovDag {
    /// Start a log from a genesis certificate.
    ///
    /// Infallible: a [`GenesisCertificate`] has already proved it is a signed
    /// genesis with no predecessors, which is everything this needs.
    pub fn from_genesis(genesis: GenesisCertificate) -> Self {
        let session_id = genesis.session_id();
        let root = *genesis.signed().hash();
        let mut ops = BTreeMap::new();
        ops.insert(root, genesis.signed().clone());
        let mut heads = BTreeSet::new();
        heads.insert(root);
        Self {
            ops,
            heads,
            session_id,
        }
    }

    /// Start a log from a genesis certificate presented under a claimed session
    /// id, refusing the pair if they do not belong together.
    ///
    /// This is the check that makes genesis-hash identity worth anything. A
    /// replica told "join session X" and handed a governance log derives X for
    /// itself and compares; a peer that hands over somebody else's cluster —
    /// or its own fork of this one — is refused here rather than discovered
    /// later as a member set nobody else agrees with.
    pub fn open(genesis: GenesisCertificate, claimed: &SessionId) -> Result<Self, GovernanceError> {
        let derived = genesis.session_id();
        if &derived != claimed {
            return Err(GovernanceError::SessionIdMismatch {
                claimed: *claimed,
                derived,
            });
        }
        Ok(Self::from_genesis(genesis))
    }

    /// The cluster's identity. Fixed at construction and never recomputed,
    /// because nothing appended later can change the root.
    pub const fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    /// Whether this is a signed session: its genesis is signed (runtime-signed build).
    #[cfg(all(feature = "signing", not(feature = "gov-crypto"), not(test)))]
    pub fn is_signed(&self) -> bool {
        self.ops
            .get(self.session_id.as_hash())
            .is_some_and(SignedGovOp::is_signed)
    }

    /// Append an operation.
    ///
    /// Three refusals, and each is a different kind of wrong. A second genesis
    /// is a second root. An operation with no predecessors that is not the
    /// genesis is also a second root, wearing a different hat. And an operation
    /// naming a predecessor this log does not hold is not invalid at all — it
    /// is *early*, and the caller's remedy is to fetch the named operation from
    /// the peer that sent this one, which necessarily applied it first.
    ///
    /// Re-inserting an operation already held is a no-op rather than an error,
    /// because a grow-only set that refused duplicates would make every
    /// redelivery a failure and every gossip topology a bug report.
    pub fn insert(&mut self, op: SignedGovOp) -> Result<Hash, GovernanceError> {
        let hash = *op.hash();
        if self.ops.contains_key(&hash) {
            return Ok(hash);
        }
        #[cfg(all(feature = "signing", not(feature = "gov-crypto"), not(test)))]
        if op.is_signed() != self.is_signed() {
            return Err(GovernanceError::MixedModes { hash });
        }
        // A signed op every peer would refuse is refused here too (GV.09).
        #[cfg(all(feature = "signing", not(feature = "gov-crypto"), not(test)))]
        if let Some(id) = op.not_a_key() {
            return Err(GovernanceError::NotAKeyId { id });
        }
        if op.op().is_genesis() {
            return Err(GovernanceError::MisplacedGenesis(
                "a governance log has exactly one genesis, fixed when it was opened",
            ));
        }
        if op.predecessors().is_empty() {
            return Err(GovernanceError::RootlessOperation { hash });
        }
        if let Some(missing) = op
            .predecessors()
            .iter()
            .find(|pred| !self.ops.contains_key(pred))
        {
            return Err(GovernanceError::UnknownPredecessor {
                operation: hash,
                missing: *missing,
            });
        }

        for pred in op.predecessors() {
            self.heads.remove(pred);
        }
        self.heads.insert(hash);
        self.ops.insert(hash, op);
        Ok(hash)
    }

    /// The current head set, in the form a model operation carries.
    ///
    /// A [`Gref`] rather than a bare list because this is exactly what a writer
    /// stamps onto every operation it issues, and building it here means the
    /// canonical sort happens once in one place.
    pub fn heads(&self) -> Gref {
        self.heads.iter().copied().collect()
    }

    /// Whether this log holds a given operation.
    ///
    /// The primitive behind gref resolution: a writer's cut lies in this
    /// replica's past exactly when every head it names answers `true` here.
    pub fn contains(&self, hash: &Hash) -> bool {
        self.ops.contains_key(hash)
    }

    /// One operation, by hash.
    pub fn get(&self, hash: &Hash) -> Option<&SignedGovOp> {
        self.ops.get(hash)
    }

    /// Every operation held, predecessors first and then lowest hash: one order
    /// at every replica that holds them, whatever the order they arrived in.
    pub fn ordered(&self) -> Vec<&SignedGovOp> {
        self.topological_order(&self.ops.keys().copied().collect())
            .iter()
            .filter_map(|hash| self.ops.get(hash))
            .collect()
    }

    /// How many operations this log holds.
    ///
    /// Never zero — a log always has its genesis — which is why there is no
    /// companion emptiness test. G is retained in full until Proposal F prunes
    /// it behind an external anchor, so this number only grows, and it is the
    /// quantity the evaluation's governance-bytes column tracks.
    pub fn operation_count(&self) -> usize {
        self.ops.len()
    }

    /// How many concurrent governance branches this log currently has.
    ///
    /// The quantity the per-operation gref cost is a function of, and the whole
    /// point of the D2 head-count claim: this tracks how much governance
    /// activity is in flight, not how many replicas exist. One after any quiet
    /// period, one per concurrent branch otherwise. `gu10` is what holds the
    /// claim to account.
    pub fn head_count(&self) -> usize {
        self.heads.len()
    }

    /// Every operation reachable from `heads`, the heads themselves included.
    ///
    /// This is *the cut*: the causal past a head set names, and the only thing
    /// a fold is allowed to look at. A set rather than a sequence, because a
    /// verdict that depended on the order this was produced in would be a
    /// verdict two replicas could disagree about.
    ///
    /// An unknown head is an error rather than a silent omission. Folding at a
    /// cut one is missing part of would answer a question about a governance
    /// state nobody holds, which is worse than refusing: the caller's remedy is
    /// to fetch the named operation, which is precisely what
    /// [`GovDag::resolve`](crate::resolve) is for.
    pub fn cut(&self, heads: &[Hash]) -> Result<BTreeSet<Hash>, GovernanceError> {
        let mut seen = BTreeSet::new();
        let mut frontier: Vec<Hash> = Vec::new();
        for head in heads {
            if !self.ops.contains_key(head) {
                return Err(GovernanceError::UnknownHead { head: *head });
            }
            if seen.insert(*head) {
                frontier.push(*head);
            }
        }
        while let Some(hash) = frontier.pop() {
            let Some(op) = self.ops.get(&hash) else {
                // Unreachable: every hash in `frontier` was taken either from
                // the checked head list or from a stored operation's
                // predecessor list, and `insert` refuses an operation whose
                // predecessors are absent.
                continue;
            };
            for pred in op.predecessors() {
                if seen.insert(*pred) {
                    frontier.push(*pred);
                }
            }
        }
        Ok(seen)
    }

    /// The strict causal past of one operation: its cut, minus itself.
    fn strict_past(&self, hash: &Hash) -> Result<BTreeSet<Hash>, GovernanceError> {
        match self.ops.get(hash) {
            Some(op) => self.cut(op.predecessors()),
            None => Err(GovernanceError::UnknownHead { head: *hash }),
        }
    }

    /// The frontier of a cut: the operations in it that nothing else in it
    /// names as a predecessor.
    ///
    /// A cut is closed under predecessors, so its frontier regenerates it
    /// exactly. That is what makes the frontier the right way to *name* a cut:
    /// it is small enough to be a memo key and to appear in an arbitration
    /// record, where the cut itself would be the whole history.
    pub(crate) fn frontier(&self, cut: &BTreeSet<Hash>) -> Vec<Hash> {
        let mut covered = BTreeSet::new();
        for hash in cut {
            if let Some(op) = self.ops.get(hash) {
                covered.extend(op.predecessors().iter().copied());
            }
        }
        cut.iter()
            .filter(|h| !covered.contains(*h))
            .copied()
            .collect()
    }

    /// The greatest common causal prefix of a set of operations, named by its
    /// frontier.
    ///
    /// This is the cut D2 arbitrates at. "In force" means the policy folded
    /// *here* and nowhere else, so that a policy change concurrent with a
    /// conflict cannot arbitrate the conflict it races — it governs only what
    /// lies entirely in its own causal future. The rule is n-ary: the prefix is
    /// taken over the whole conflict set at once, which is what collapses a
    /// three-way race into one fold at one cut instead of a cascade of pairwise
    /// verdicts whose outcome would depend on the order they were evaluated in.
    ///
    /// An empty input has no common prefix and yields an empty frontier, which
    /// folds to the empty view.
    pub fn greatest_common_prefix(&self, ops: &[Hash]) -> Result<Vec<Hash>, GovernanceError> {
        let mut common: Option<BTreeSet<Hash>> = None;
        for hash in ops {
            let past = self.strict_past(hash)?;
            common = Some(match common {
                None => past,
                Some(so_far) => so_far.intersection(&past).copied().collect(),
            });
        }
        Ok(common.map(|cut| self.frontier(&cut)).unwrap_or_default())
    }

    /// A total order over a cut consistent with causality, chosen the same way
    /// at every replica.
    ///
    /// Kahn's algorithm with the ready set drained lowest hash first. The tie
    /// is broken by hash rather than by insertion order because insertion order
    /// is exactly what `gu1` denies the fold: two replicas that received the
    /// same operations in different sequences have to linearise them
    /// identically or every downstream answer is a coin toss.
    ///
    /// Nothing in the fold's *semantics* depends on this order — concurrency is
    /// arbitrated explicitly, never by whoever the linearisation happened to put
    /// first — and it exists only to build ancestor sets in one pass.
    pub(crate) fn topological_order(&self, cut: &BTreeSet<Hash>) -> Vec<Hash> {
        let mut outstanding: BTreeMap<Hash, usize> = BTreeMap::new();
        let mut dependents: BTreeMap<Hash, Vec<Hash>> = BTreeMap::new();
        let mut ready: BinaryHeap<Reverse<Hash>> = BinaryHeap::new();

        for hash in cut {
            let count = self.ops.get(hash).map_or(0, |op| {
                op.predecessors()
                    .iter()
                    .filter(|pred| cut.contains(*pred))
                    .count()
            });
            if let Some(op) = self.ops.get(hash) {
                for pred in op.predecessors().iter().filter(|p| cut.contains(*p)) {
                    dependents.entry(*pred).or_default().push(*hash);
                }
            }
            if count == 0 {
                ready.push(Reverse(*hash));
            }
            outstanding.insert(*hash, count);
        }

        let mut order = Vec::with_capacity(cut.len());
        while let Some(Reverse(hash)) = ready.pop() {
            order.push(hash);
            for next in dependents.get(&hash).into_iter().flatten() {
                if let Some(count) = outstanding.get_mut(next) {
                    *count -= 1;
                    if *count == 0 {
                        ready.push(Reverse(*next));
                    }
                }
            }
        }
        order
    }

    /// For every operation in a cut, its strict ancestors *within that cut*.
    ///
    /// Built once per fold and consulted for supersession — whether one
    /// decision lies entirely in another's past, which is the difference
    /// between a state change and a conflict — and by the equivocation rule,
    /// which asks the same question about one author's own operations.
    pub(crate) fn ancestry(&self, cut: &BTreeSet<Hash>) -> Ancestry {
        let order = self.topological_order(cut);
        let position: BTreeMap<Hash, usize> = order
            .iter()
            .enumerate()
            .map(|(at, hash)| (*hash, at))
            .collect();
        let words = order.len().div_ceil(u64::BITS as usize);

        let mut rows: Vec<Vec<u64>> = Vec::with_capacity(order.len());
        for hash in &order {
            let mut past = vec![0u64; words];
            if let Some(op) = self.ops.get(hash) {
                for at in op
                    .predecessors()
                    .iter()
                    .filter_map(|pred| position.get(pred).copied())
                {
                    past[at / u64::BITS as usize] |= 1 << (at % u64::BITS as usize);
                    // The predecessor's own row is complete already: a
                    // topological order puts it before everything that names it,
                    // so one pass builds the whole transitive closure.
                    if let Some(older) = rows.get(at) {
                        for (mine, theirs) in past.iter_mut().zip(older) {
                            *mine |= *theirs;
                        }
                    }
                }
            }
            rows.push(past);
        }
        Ancestry { position, rows }
    }
}

/// Which operations of a cut lie in which others' causal past.
///
/// # Why a bitmap and not a set per operation
///
/// The relation is quadratic in the cut however it is stored — a cut of `n`
/// operations has up to `n^2` ancestor pairs and the fold asks about them by
/// pairs — so what is left to choose is the constant, and here the constant was
/// the whole cost. A `BTreeMap<Hash, BTreeSet<Hash>>` spends a tree node and
/// thirty-two bytes of key on each pair and builds each row by merging its
/// predecessors' rows an element at a time; one bit per pair, in a row of words
/// merged by `|`, answers the same question with the same asymptote and about a
/// thousandth of the work. At four hundred operations the map form was 6.8 ms of
/// a 9.4 ms fold.
///
/// The index is the operation's position in [`GovDag::topological_order`], so it
/// is a property of the cut and not of the log — two replicas holding the same
/// cut build the same bitmap, which matters because [`crate::equivocation`]
/// reads the ordering itself and not only the bits.
#[derive(Clone, Debug)]
pub(crate) struct Ancestry {
    /// Where each operation of the cut sits in the canonical order.
    position: BTreeMap<Hash, usize>,
    /// Row `i` has bit `j` set when the operation at `j` is a strict ancestor of
    /// the operation at `i`.
    rows: Vec<Vec<u64>>,
}

impl Ancestry {
    /// Whether `earlier` lies in `later`'s causal past within the cut.
    ///
    /// An operation the cut does not hold is in nothing's past and has nothing
    /// in its own, which is the same answer the ancestor-set form gave for a
    /// missing key: a fold only ever asks about operations it is folding.
    pub(crate) fn is_ancestor(&self, earlier: &Hash, later: &Hash) -> bool {
        let (Some(&earlier), Some(&later)) = (self.position.get(earlier), self.position.get(later))
        else {
            return false;
        };
        self.rows.get(later).is_some_and(|row| {
            row.get(earlier / u64::BITS as usize)
                .is_some_and(|word| word >> (earlier % u64::BITS as usize) & 1 == 1)
        })
    }

    /// Where an operation sits in the cut's canonical topological order.
    ///
    /// Crypto only in fact as well as in gate: its one caller is the
    /// equivocation detector's chain sort, which the lite build strips.
    #[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
    pub(crate) fn position(&self, hash: &Hash) -> Option<usize> {
        self.position.get(hash).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        key::{ReplicaKeypair, SEED_LENGTH},
        op::GovOp,
        policy::{Credential, Policy, Role},
    };

    fn keypair(seed: u8) -> ReplicaKeypair {
        ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
    }

    fn founded() -> (ReplicaKeypair, GovDag) {
        let founder = keypair(1);
        let genesis = GenesisCertificate::create(&founder, "cea-crdt", Policy::default());
        (founder, GovDag::from_genesis(genesis))
    }

    fn approve(principal: u8) -> GovOp {
        GovOp::Approve {
            principal: keypair(principal).public(),
            role: Role::Member,
            credential: Credential::Human,
        }
    }

    #[test]
    fn a_fresh_log_is_its_genesis_and_nothing_else() {
        let (_, dag) = founded();
        assert_eq!(dag.operation_count(), 1);
        assert_eq!(dag.heads().len(), 1);
        assert_eq!(dag.heads().heads()[0], *dag.session_id().as_hash());
    }

    #[test]
    fn appending_moves_the_head_from_the_predecessor_to_the_operation() {
        let (founder, mut dag) = founded();
        let root = dag.heads();
        let signed = SignedGovOp::sign(approve(2), root.heads().to_vec(), &founder);
        let hash = dag.insert(signed).expect("a well-formed operation appends");

        assert_eq!(dag.heads().len(), 1);
        assert_eq!(dag.heads().heads()[0], hash);
        assert!(dag.contains(&root.heads()[0]) && dag.contains(&hash));
    }

    #[test]
    fn two_concurrent_operations_leave_two_heads() {
        // The gref length claim is about exactly this: heads track governance
        // concurrency, not cluster size.
        let (founder, mut dag) = founded();
        let root = dag.heads();
        let one = SignedGovOp::sign(approve(2), root.heads().to_vec(), &founder);
        let other = SignedGovOp::sign(approve(3), root.heads().to_vec(), &founder);
        dag.insert(one).expect("the first branch appends");
        dag.insert(other).expect("the second branch appends");
        assert_eq!(dag.heads().len(), 2);

        // And a merge collapses them back to one.
        let merge = SignedGovOp::sign(approve(4), dag.heads().heads().to_vec(), &founder);
        dag.insert(merge).expect("a merge appends");
        assert_eq!(dag.heads().len(), 1);
    }

    #[test]
    fn redelivery_of_a_held_operation_is_not_a_failure() {
        let (founder, mut dag) = founded();
        let signed = SignedGovOp::sign(approve(2), dag.heads().heads().to_vec(), &founder);
        let first = dag
            .insert(signed.clone())
            .expect("the first delivery appends");
        let second = dag.insert(signed).expect("a redelivery is a no-op");
        assert_eq!(first, second);
        assert_eq!(dag.operation_count(), 2);
    }

    #[test]
    fn an_operation_ahead_of_this_log_names_the_hash_it_is_waiting_on() {
        // Not a rejection: the caller's remedy is to fetch what is named.
        let (founder, mut dag) = founded();
        let unknown = Hash::from_bytes([0xaa; 32]);
        let signed = SignedGovOp::sign(approve(2), vec![unknown], &founder);
        let refused = dag.insert(signed);
        assert!(matches!(
            refused,
            Err(GovernanceError::UnknownPredecessor { missing, .. }) if missing == unknown
        ));
        assert_eq!(dag.operation_count(), 1);
    }

    #[test]
    fn a_second_root_is_refused_in_both_of_its_forms() {
        let (founder, mut dag) = founded();

        let second_genesis =
            GenesisCertificate::create(&keypair(9), "another-cluster", Policy::default());
        assert!(matches!(
            dag.insert(second_genesis.signed().clone()),
            Err(GovernanceError::MisplacedGenesis(_))
        ));

        let rootless = SignedGovOp::sign(approve(2), Vec::new(), &founder);
        assert!(matches!(
            dag.insert(rootless),
            Err(GovernanceError::RootlessOperation { .. })
        ));
        assert_eq!(dag.operation_count(), 1);
    }

    /// gu10, from the D2 validation plan.
    ///
    /// Setup: seeded workloads sweeping governance concurrency and cluster size
    /// independently. Asserted: the head list is length one after any quiet
    /// period, and its length tracks the number of concurrent governance
    /// branches. Falsified by head count rising with cluster size at fixed
    /// concurrency.
    ///
    /// This is the model behind the whole per-operation cost argument. A gref is
    /// one hash per governance head, so if the head count tracked the cluster
    /// the gref would too, and the evaluation's mean-64-byte budget would be
    /// blown by cluster size alone. The test runs in milliseconds and settles
    /// the model long before a rig is booked.
    ///
    /// # The falsifier has to be reachable, and once it was not
    ///
    /// An adversarial review found this test passing by construction: the
    /// generator emitted exactly `concurrency` operations per round, none of
    /// them a predecessor of another, so `head_count() == concurrency` was a
    /// statement about the generator and the cluster-size sweep compared three
    /// numbers that could not have differed. The generator now has every writer
    /// in the cluster write every round, arranged into `concurrency` lanes — so
    /// the assertion below reads `concurrency` tips out of `cluster_size`
    /// operations, and a `GovDag` that failed to retire a head when it is named
    /// as a predecessor reports `cluster_size` instead. The operation count is
    /// asserted alongside, because that is what separates the two situations
    /// from outside.
    #[test]
    fn head_count_tracks_governance_concurrency_not_cluster_size() {
        use crate::testkit::{generate, keypair};

        let seed = 0x5EED_0000_0000_0002;
        for concurrency in [1usize, 2, 3] {
            let mut across_cluster_sizes = Vec::new();
            for cluster_size in [3usize, 8, 16] {
                let generated = generate(seed, cluster_size, 6, concurrency);
                let order: Vec<usize> = (0..generated.ops.len()).collect();
                let mut dag = generated.assemble(&order);
                let seed = generated.seed;

                // The round produced one operation per writer, so the head count
                // below is being read out of a DAG whose last round is
                // `cluster_size` operations wide. Without this the assertion
                // that follows cannot tell a correct head count from a generator
                // that simply emitted `concurrency` operations.
                assert_eq!(
                    dag.operation_count(),
                    1 + (cluster_size - 1) + 6 * cluster_size,
                    "seed {seed:#x}, cluster {cluster_size}: genesis, the admission \
                     chain, and one operation per writer per round"
                );
                assert_eq!(
                    dag.head_count(),
                    concurrency,
                    "seed {seed:#x}, cluster {cluster_size}, concurrency {concurrency}: \
                     head count follows the number of concurrent branches and not \
                     the number of operations in the last round"
                );
                // The gref a writer would stamp on its next model operation is
                // this same list, which is where the byte budget is spent.
                assert_eq!(dag.heads().len(), dag.head_count());
                across_cluster_sizes.push(dag.head_count());

                // A quiet period is one operation that names every head. After
                // it the list is length one, whatever the cluster size and
                // whatever the concurrency was a moment earlier.
                let heads = dag.heads().heads().to_vec();
                let merge = SignedGovOp::sign(approve(2), heads, &keypair(1));
                dag.insert(merge).expect("a merge appends");
                assert_eq!(
                    dag.head_count(),
                    1,
                    "seed {seed:#x}, cluster {cluster_size}: a quiet period leaves one head"
                );
                assert_eq!(dag.heads().len(), 1);
            }
            // The falsifier, stated directly: at fixed concurrency, growing the
            // cluster more than fivefold must not move the head count at all.
            assert!(
                across_cluster_sizes
                    .windows(2)
                    .all(|pair| pair[0] == pair[1]),
                "seed {seed:#x}, concurrency {concurrency}: head count moved with cluster \
                 size: {across_cluster_sizes:?}"
            );
        }
    }

    #[test]
    fn a_cut_is_everything_reachable_and_a_frontier_regenerates_it() {
        let (founder, mut dag) = founded();
        let root = dag.heads();
        let one = SignedGovOp::sign(approve(2), root.heads().to_vec(), &founder);
        let one_hash = *one.hash();
        dag.insert(one).expect("appends");
        let two = SignedGovOp::sign(approve(3), vec![one_hash], &founder);
        let two_hash = *two.hash();
        dag.insert(two).expect("appends");

        let cut = dag.cut(&[two_hash]).expect("the cut resolves");
        assert_eq!(cut.len(), 3, "the head, its predecessor, and the genesis");
        assert_eq!(dag.frontier(&cut), vec![two_hash]);
        // And the frontier really does regenerate the cut it came from, which
        // is what makes it safe to name a cut by its frontier.
        assert_eq!(dag.cut(&dag.frontier(&cut)).expect("refolds"), cut);
    }

    #[test]
    fn the_greatest_common_prefix_of_a_conflict_set_excludes_the_conflict() {
        // The property arbitration rests on: the cut a conflict is judged at
        // contains none of the conflicting operations, so none of them can
        // influence the policy that judges them.
        let (founder, mut dag) = founded();
        let root = dag.heads().heads()[0];
        let mut branches = Vec::new();
        for principal in 2..5u8 {
            let signed = SignedGovOp::sign(approve(principal), vec![root], &founder);
            branches.push(*signed.hash());
            dag.insert(signed).expect("a branch appends");
        }
        let prefix = dag
            .greatest_common_prefix(&branches)
            .expect("the branches share a prefix");
        assert_eq!(prefix, vec![root]);
        let cut = dag.cut(&prefix).expect("the prefix resolves");
        assert!(branches.iter().all(|branch| !cut.contains(branch)));
    }

    #[test]
    fn a_cut_at_a_head_this_log_does_not_hold_is_refused() {
        let (_, dag) = founded();
        let stranger = Hash::from_bytes([0x11; 32]);
        assert!(matches!(
            dag.cut(&[stranger]),
            Err(GovernanceError::UnknownHead { head }) if head == stranger
        ));
    }

    #[test]
    fn a_stored_operation_comes_back_as_it_went_in() {
        let (founder, mut dag) = founded();
        let signed = SignedGovOp::sign(approve(2), dag.heads().heads().to_vec(), &founder);
        let hash = dag.insert(signed.clone()).expect("it appends");
        assert_eq!(dag.get(&hash), Some(&signed));
        assert_eq!(dag.get(&Hash::from_bytes([0u8; 32])), None);
    }
}
