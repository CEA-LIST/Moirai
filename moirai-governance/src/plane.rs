//! The plane a replica's model logs read through, and the handle they hold it
//! by.
//!
//! # Why a shared value and not a service
//!
//! D2's whole claim is that one governance operation is applied *once* per
//! replica however many model logs that replica hosts. A replica hosting N logs
//! is N delivery paths, each of which asks the same question about every
//! operation it receives, so the plane has to be readable from all of them. A
//! channel, a request-response hop or a service endpoint between the plane and
//! the gate would turn one apply into N round trips, which is exactly the
//! per-log cost D2 exists to remove — and it would do it invisibly, because the
//! answers would still be correct.
//!
//! So the shape is a value behind a read-mostly lock: [`SharedPlane`] is an
//! `Arc<RwLock<GovPlane>>` and [`PlaneOracle`] is a clone of that `Arc`. A lock
//! appearing here is not the early-warning sign; a hop would be.
//!
//! # What the gate decides, and what it does not
//!
//! Two questions, asked in that order. Has the governance prefix the writer
//! declared arrived here yet? That is [`GovDag::resolve`]. And: is the writer a
//! principal this replica's governance state admits to a model log at all? That
//! is the membership at the local heads, and it is what makes one `revoke`
//! stop admission in every model log on the replica in the same instant —
//! every gate is a clone of one `Arc`, so the answer changes for all of them at
//! the moment of the apply and nothing has to be notified.
//!
//! A third question is asked only of a revoked writer's work, because it is the
//! only work it can be about. Was this operation issued *concurrently* with the
//! revocation — and if so, has some surviving member's operation since tied it
//! into the model DAG? That is the tentative fence, it is decided from
//! [`crate::fence::FenceLedger`], and it is the one answer here that is
//! permanent once given.
//!
//! What the gate does not have yet, and what it costs, said plainly: model
//! operations are unsigned until M3, so the writer this module judges is the
//! one the operation *claims* to be. The binding from a replica id to a public
//! key is real — a replica id under D2 is a key's display form, so there is
//! nothing to look up and nothing to spoof by collision — but nothing yet
//! proves the claimant holds the private half. A signature turns a claimed id
//! that no key backs into a forgery; it does not change any rule here.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{Debug, Formatter, Result as FmtResult},
    sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError},
};

use moirai_protocol::{
    event::tag::Tag,
    governance::{
        admission::{Admission, AdmissionOracle, AdmissionRequest},
        gref::Gref,
        hash::Hash,
        signature::Authorship,
        stability::StableFrontier,
    },
    replica::{ReplicaId, ReplicaIdOwned},
};

use crate::{
    dag::GovDag,
    error::GovernanceError,
    fence::{FenceEntry, FenceLedger},
    fold::FoldMemo,
    merge::{Merged, Pending},
    op::{GovOp, SignedGovOp},
    policy::Role,
    resolve::Resolution,
    session::{GenesisCertificate, SessionId},
    verdict::Verdict,
    view::GovView,
};

/// One replica's governance state.
///
/// A thin owner around [`GovDag`] rather than a second copy of it: the fold and
/// the resolution live on the DAG, and what this adds is the three things a
/// *delivery path* needs from them — the cut to stamp on operations this
/// replica issues, the verdict on operations it receives, and the membership
/// that decides whose acknowledgement a stability frontier waits for.
#[derive(Clone, Debug)]
pub struct GovPlane {
    dag: GovDag,
    /// The membership at this replica's own heads, refolded once per apply.
    ///
    /// # Why a materialized answer and not a fold per question
    ///
    /// Both the gate and the denominator mask ask about the *local* heads, and
    /// both are asked often: the gate once per model operation received, the
    /// mask once per masked column per governance apply. Folding G on each of
    /// those is `O(|G|)` on the model hot path, against a governance log that
    /// only grows — D2 gives G no compaction until Proposal F. So the fold
    /// happens where governance changes, which is [`GovPlane::apply`], and
    /// every reader after that pays a map lookup.
    ///
    /// It is a re-fold and not an incremental update, deliberately. An
    /// incremental membership update would be a second implementation of the
    /// fold living beside the pure one, and two implementations of one function
    /// is how the determinism `gu1` asserts gets broken without `gu1` failing,
    /// since `gu1` tests the pure one. Re-folding keeps exactly one answer in
    /// the crate — a cost on the rare path, paid once per replica however many
    /// model logs read it, which is the whole of D2's amortization claim.
    ///
    /// What that cost is was stated here as `O(|G|)` and was wrong by two
    /// orders: the fold asks a nested fold at every operation's own
    /// predecessors, so a refold at `|G|` operations took `O(|G|^3)`. See
    /// [`GovPlane::memo`], which is what made the stated shape true without
    /// touching the fold's semantics.
    local: GovView,
    /// Folds this plane has already taken, kept between applies.
    ///
    /// The whole of the fix for the cost above, and it is a cache and not a
    /// rule: every entry is a value [`GovDag::fold`] would compute again, and
    /// [`crate::fold::FoldMemo`] argues why a complete cut's fold cannot go
    /// stale in an append-only log. Dropping it would change no answer anywhere
    /// — `a_memoized_plane_folds_what_a_cold_fold_folds` is that statement as a
    /// test — and would put the `O(|G|^3)` back.
    memo: FoldMemo,
    /// The display form of every principal [`GovPlane::local`] puts in a model
    /// log, refreshed with it.
    ///
    /// # Why the same answer twice, in two spellings
    ///
    /// Because the two planes meet at a *string* and the conversion is not free.
    /// `PublicKey::from_display_id` runs a curve decompression, measured at
    /// 4.06 µs against 8 ns for the length check that rejects a non-key id — so
    /// in a governed deployment, where every replica id *is* a key's display
    /// form, the gate paid a point decompression per delivered operation and the
    /// hot path took the expensive branch every time. A set of strings answers
    /// the same question by lookup.
    ///
    /// It also removes the second copy of the *rule*. The gate and the
    /// denominator mask both ask "does this id write model operations here", and
    /// while each parsed the id for itself the two could disagree — and did, for
    /// an id that is not a key at all. One set, built in one place, cannot.
    writers: BTreeSet<String>,
    /// The display form of every principal this plane's history has *decided*
    /// about, in either direction.
    ///
    /// A superset of [`GovPlane::writers`]: it also holds the principals a
    /// `Revoke` or a `Succeed` withdrew, which are exactly the ones the fold
    /// reports identically to a total stranger — see [`GovView::role_of`], where
    /// that conflation is deliberate and right for the gate.
    ///
    /// The denominator needs the distinction the gate does not. A stranger's
    /// column may legitimately be counted, because the static bootstrap member
    /// list is this branch's stated exemption from governance and `gm4b` records
    /// it; a revoked principal's column may not, because its row stops advancing
    /// at the revocation — everything it writes afterwards is held — and a
    /// counted row that can never advance freezes the stable frontier for the
    /// whole session.
    ///
    /// Accumulated at apply time rather than rebuilt from the fold, because the
    /// fold cannot answer it: a revoked principal is *absent* from the view, and
    /// "was once decided against" is a property of the history rather than of
    /// the cut. Monotone, which is the honest shape — a principal that was
    /// revoked and later re-approved is in both sets, and the admit answer wins.
    decided: BTreeSet<String>,
    /// The display form of every principal invited to a writing role whose
    /// invitation stands at the local heads: not admitted (the fold drops an
    /// admitted invitee from its invitations) and not withdrawn by an
    /// effective decision ([`GovView::withdrawn`]). Refreshed with the fold.
    ///
    /// DT.40, rule R1m. Counted in the stability denominator and given a row
    /// in every hosted log as soon as this replica applies the invitation, so
    /// that no member's frontier passes what the invitee had seen while its
    /// approval is pending. Derived from the fold and never from
    /// [`GovPlane::decided`]: a `Revoke` a member signed, or one below its
    /// quorum, enters the DAG and `decided` on receipt, and must not end the
    /// invitee's protection. An invitation to the observer role is left out:
    /// that seat writes nothing, and counting it would stop every frontier for
    /// good.
    invitees: BTreeSet<String>,
    /// The display form of every principal whose winning decision at the local
    /// heads is a withdrawal ([`GovView::withdrawn`]): a `Revoke`, or the
    /// retiring half of a `Succeed`, that the fold carried and arbitration
    /// chose. Refreshed with the fold.
    ///
    /// DT.40, rule R1m-f. The gate's question "decided against" reads this set
    /// and not [`GovPlane::decided`], which takes a withdrawal-shaped operation
    /// on receipt whatever its authority: the effective-withdrawal rule that
    /// ends an invitee's place in the denominator (this type's `invitees`
    /// field) also decides whether an operation reaches the fence.
    withdrawn: BTreeSet<String>,
    /// The effective decision behind each principal in `withdrawn`, by display
    /// form: the identity the fold gives the carried withdrawal that
    /// arbitration chose ([`GovView::withdrawals`]). Refreshed with the fold.
    ///
    /// DT.40, rule R1m-f-p. What the durable fence record names as the
    /// withdrawal a fenced operation raced ([`GovPlane::record_fence`]), in
    /// place of [`GovPlane::revocations`], the last withdrawal-shaped operation
    /// this replica applied, which can be one without authority and depends on
    /// the order the withdrawals reached it in.
    withdrawals: BTreeMap<String, Hash>,
    /// The writers of the roster this node started from, once the node has
    /// pinned it (DT.40, the readiness contract).
    ///
    /// A principal in it is counted in every hosted log from that log's
    /// creation, at every member that loaded the same roster before hosting
    /// anything, so its first operation in any log can be below no member's
    /// frontier. Every other principal needs an issue witness per log. `None`
    /// until pinned, which keeps every existing deployment and test as it was.
    roster: Option<BTreeSet<String>>,
    /// The configured cut [`GovPlane::roster`] was folded at, recorded with it
    /// so that a second pin can be compared and the cut read back.
    roster_heads: Option<Vec<Hash>>,
    /// The governance operation that withdrew each principal in
    /// [`GovPlane::decided`] that was withdrawn by one.
    ///
    /// A strict subset of `decided`, which also holds every principal the fold
    /// currently admits. What the fence needs from it is one hash: *which*
    /// revocation a fenced operation raced, because that is the question a
    /// durable fence record has to answer and because the concurrency test is
    /// "is this operation in that revocation's causal future".
    ///
    /// Last writer wins on re-revocation, which is the honest reading: the
    /// operative revocation is the most recent one this replica applied, and an
    /// operation issued before *any* of them is concurrent with all of them.
    revocations: BTreeMap<String, Hash>,
    /// What this replica remembers about fences: the evidence, and the record.
    ///
    /// See [`crate::fence`]. It is here rather than beside the DAG because it is
    /// not governance history — nothing in it is signed, replicated or folded.
    /// It is one replica's account of what its own gate decided, which is
    /// exactly what an audit of a fencing needs and exactly what must not travel
    /// as though it were authority.
    fences: FenceLedger,
    /// Operations from a peer that arrived before their predecessors.
    ///
    /// Empty on a converged replica and non-empty during a heal. See
    /// [`crate::merge`] for why an early governance operation is parked rather
    /// than refused, and [`GovPlane::merge`] for what places it.
    pending: Pending,
    /// Operations the buffer offered to the log and the log would not take.
    ///
    /// Unreachable by construction — see [`GovPlane::settle_pending`] — and kept
    /// anyway, so that "unreachable" is a claim the plane can be asked to
    /// substantiate rather than one that fails silently. Drained by
    /// [`GovPlane::merge`] into [`Merged::refused`].
    unplaceable: Vec<Hash>,
    /// Governance operations this plane has actually applied.
    applied: u64,
    /// The replicated size of those operations, in bytes.
    applied_bytes: u64,
}

impl GovPlane {
    /// Open a plane on a cluster's genesis certificate.
    pub fn from_genesis(genesis: GenesisCertificate) -> Self {
        let dag = GovDag::from_genesis(genesis);
        let mut memo = FoldMemo::default();
        let local = local_view(&dag, &mut memo);
        let writers = model_writers(&local);
        let decided = writers.clone();
        let invitees = pending_invitees(&local);
        let withdrawn = withdrawn_in(&local);
        let withdrawals = withdrawals_in(&local);
        Self {
            dag,
            local,
            memo,
            writers,
            decided,
            invitees,
            withdrawn,
            withdrawals,
            roster: None,
            roster_heads: None,
            revocations: BTreeMap::new(),
            fences: FenceLedger::default(),
            pending: Pending::default(),
            unplaceable: Vec::new(),
            applied: 0,
            applied_bytes: 0,
        }
    }

    /// The session this plane governs, which is the genesis hash and nothing
    /// else.
    pub fn session_id(&self) -> &SessionId {
        self.dag.session_id()
    }

    /// The governance log itself, for the fold and for the audit paths.
    pub fn dag(&self) -> &GovDag {
        &self.dag
    }

    /// The membership this replica currently believes in.
    ///
    /// The folded answer at the local heads, which is what the gate and the
    /// denominator mask are both decided from.
    pub const fn view(&self) -> &GovView {
        &self.local
    }

    /// How many governance operations this plane has applied.
    ///
    /// The unit of G-A10: *per replica*, not per model log. One replica hosting
    /// eight model logs against this plane applies each governance operation
    /// once and this number counts one, which is the property `gm16` asserts
    /// and the shape a per-log design cannot have.
    ///
    /// A redelivery of an operation already held does not count. It is not an
    /// apply — [`crate::GovDag::insert`] treats it as a no-op so that gossip
    /// topologies are not bug reports — and counting it would make the number
    /// a function of the network rather than of the governance history.
    pub const fn applied(&self) -> u64 {
        self.applied
    }

    /// The replicated size of everything this plane has applied, in bytes.
    ///
    /// See [`SignedGovOp::wire_len`] for what is counted. The companion to
    /// [`GovPlane::applied`] and flat in the same way: G-A10's falsifier is
    /// either number growing with the number of model logs.
    pub const fn applied_bytes(&self) -> u64 {
        self.applied_bytes
    }

    /// Apply one governance operation.
    ///
    /// Returns its hash, which is what a caller needs in order to say what it
    /// just learned. Applying is the *other* thing that lifts a hold, so a
    /// caller that applies has an obligation to drain every model log it hosts
    /// afterwards — see `Replica::drain_ready`, and [`crate::PlaneHost`], which
    /// exists so that the obligation cannot be forgotten.
    ///
    /// The membership is refolded here, once, and every model log on this
    /// replica reads that one answer afterwards.
    ///
    /// Applying is also what places an operation that arrived early: a peer's
    /// suffix parked by [`GovPlane::merge`] becomes applicable the moment the
    /// ancestor it named turns up, so this settles the buffer before it refolds
    /// and the apply count may rise by more than one. That is the honest number
    /// — it counts operations this replica actually took into its log — and it
    /// is what stops a parked suffix from waiting for a governance operation
    /// nobody will send twice.
    pub fn apply(&mut self, op: SignedGovOp) -> Result<Hash, GovernanceError> {
        let hash = *op.hash();
        self.place(op)?;
        Ok(hash)
    }

    /// [`GovPlane::apply`], answering with every hash the call placed: the
    /// operation itself when it was new, then each parked operation it
    /// unblocked, in the order the buffer released them (DT.21, the door's
    /// `also_placed`). Empty for a redelivery that unblocked nothing.
    pub fn place(&mut self, op: SignedGovOp) -> Result<Vec<Hash>, GovernanceError> {
        let hash = *op.hash();
        let moved = self.absorb(op)?;
        let settled = self.settle_pending();
        if moved || !settled.is_empty() {
            self.refold();
        }
        let mut placed = Vec::with_capacity(settled.len() + 1);
        if moved {
            placed.push(hash);
        }
        placed.extend(settled);
        Ok(placed)
    }

    /// Take a peer's governance operations in whatever order they arrived.
    ///
    /// The heal path, and the one place two partitions' histories meet. What
    /// cannot be placed yet is parked rather than refused, so a caller never has
    /// to sort a batch and a peer's suffix is not lost for having overtaken its
    /// own ancestor. [`Merged`] says what moved, what is still owed, and what
    /// was refused outright.
    ///
    /// # One refold at the end of the batch, not one per operation
    ///
    /// This is the merge-path half of the equivocation rule, and it is a
    /// property worth stating rather than an optimisation. A partition's
    /// evidence arrives as several operations, and the intermediate cuts between
    /// them are governance states that no replica ever wrote: half of one arm's
    /// quorum, without the second signature that proves the fork. Folding at
    /// each of them would present every gate on this replica with a succession
    /// of answers on the way to the one that is true. Folding once at the end
    /// presents the answer the evidence supports and nothing else.
    ///
    /// Correctness does not rest on it — the void rule is monotone in evidence,
    /// so an intermediate view is less informed and never wrong in the other
    /// direction, and a caller that applies a peer's operations one at a time
    /// through [`GovPlane::apply`] converges on the same value. What rests on it
    /// is cost and churn, since the fold is `O(|G|)` and G has no compaction
    /// until Proposal F.
    pub fn merge<I>(&mut self, ops: I) -> Merged
    where
        I: IntoIterator<Item = SignedGovOp>,
    {
        let mut refused = Vec::new();
        for op in ops {
            if self.dag.contains(op.hash()) {
                // A redelivery. Not an error, and not work: parking it would
                // make the buffer a function of the gossip topology.
                continue;
            }
            if op.op().is_genesis() || op.predecessors().is_empty() {
                // A second root, in one of its two spellings. Neither becomes
                // valid with time, so parking it would be a leak that reads as
                // lag from outside.
                refused.push(*op.hash());
                continue;
            }
            if let Err(full) = self.pending.park(op) {
                // The buffer is bounded, so this is not "cannot place yet": it
                // is "will not hold any more", and a caller that heard nothing
                // would read a silently discarded operation as a peer that
                // never sent it.
                refused.push(full);
            }
        }
        let applied = self.settle_pending();
        if !applied.is_empty() {
            self.refold();
        }
        refused.extend_from_slice(&self.unplaceable);
        self.unplaceable.clear();
        Merged::new(applied, self.pending.missing(&self.dag), refused)
    }

    /// Governance operations parked here waiting for a predecessor.
    ///
    /// Zero on a converged replica. A number that stays above zero across a
    /// heal is a replica that has asked for [`Merged::missing`] and not been
    /// answered, which is a transport question rather than a governance one.
    pub fn pending(&self) -> usize {
        self.pending.len()
    }

    /// What a parked operation waits for, or `None` when `hash` is not parked
    /// here: the hashes reachable from it, through its predecessors and any
    /// parked ones between, that this replica holds nowhere.
    pub fn parked_missing(&self, hash: &Hash) -> Option<Vec<Hash>> {
        self.pending.missing_of(hash, &self.dag)
    }

    /// Everything the parked operations wait for, as a whole: the boundary
    /// [`Merged::missing`] names after a merge.
    pub fn pending_missing(&self) -> Vec<Hash> {
        self.pending.missing(&self.dag)
    }

    /// Whether a `Revoke` or a `Succeed` naming `id` as the principal it
    /// withdraws has been applied here, whatever its authority (note 28
    /// section 4.3, the `withdrawn` state of a principal).
    pub fn was_withdrawn(&self, id: &str) -> bool {
        self.revocations.contains_key(id)
    }

    /// The display form of every principal a `Revoke` or a `Succeed` applied
    /// here names as withdrawn, in display order.
    pub fn withdrawals_applied(&self) -> impl Iterator<Item = &str> {
        self.revocations.keys().map(String::as_str)
    }

    /// Whether `op`'s author held the role its kind needs at the operation's
    /// own predecessors, by the rule the fold counts votes with: an Admin for
    /// `Approve`, `Revoke`, `Succeed` and `PolicyChange`, an Admin or a Member
    /// for `Invite` (note 28 section 4.3). A genesis needs no authority and
    /// answers `false`; the caller names it the root. An error when a
    /// predecessor is not in this replica's log.
    pub fn authorizes(&self, op: &SignedGovOp) -> Result<bool, GovernanceError> {
        let at_issue = self.dag.fold(op.predecessors())?;
        Ok(crate::fold::may_issue(
            op.op(),
            at_issue.role_of(op.author()),
        ))
    }

    /// Insert one operation and account for it, reporting whether it was new.
    ///
    /// The one place the counters move, so that "applied" means the same thing
    /// whether an operation came in through [`GovPlane::apply`] or was placed
    /// out of the buffer by a later arrival.
    fn absorb(&mut self, op: SignedGovOp) -> Result<bool, GovernanceError> {
        if self.dag.contains(op.hash()) {
            return Ok(false);
        }
        // Measured before the move into the DAG.
        let bytes = op.wire_len() as u64;
        // Recorded before the move too, and only for an operation the log
        // actually took: a withdrawal that never appended has decided nothing.
        let withdrawn = withdrawn_by(op.op());
        let hash = *op.hash();
        self.dag.insert(op)?;
        if let Some(principal) = withdrawn {
            self.decided.insert(principal.clone());
            self.revocations.insert(principal, hash);
        }
        self.applied += 1;
        self.applied_bytes += bytes;
        Ok(true)
    }

    /// Place everything the buffer holds that the log can now accept.
    ///
    /// Deliberately does not refold: both callers refold once afterwards, and a
    /// fold per placed operation is exactly the churn [`GovPlane::merge`]
    /// exists to avoid.
    ///
    /// A refusal here is unreachable — [`Pending::ready`] yields only operations
    /// whose predecessors this log already holds, and [`GovPlane::merge`] turns
    /// the two rootless shapes away at the door — and it is recorded rather than
    /// swallowed all the same. This is the one module whose whole thesis is that
    /// governance operations are never dropped, so an unreachable drop that
    /// reports nothing is the wrong shape to leave standing even when the
    /// argument for its unreachability is correct. See [`GovPlane::unplaceable`].
    fn settle_pending(&mut self) -> Vec<Hash> {
        let ready = self.pending.ready(&self.dag);
        let mut applied = Vec::with_capacity(ready.len());
        for op in ready {
            let hash = *op.hash();
            match self.absorb(op) {
                Ok(true) => applied.push(hash),
                // A redelivery placed by an earlier pass. Not work and not a
                // fault.
                Ok(false) => {}
                Err(_) => self.unplaceable.push(hash),
            }
        }
        applied
    }

    /// Refold at the local heads and rebuild everything derived from the fold.
    ///
    /// One function so that the view and the writer set cannot be refreshed
    /// apart: a gate reading a membership one apply older than the mask reads is
    /// the drift both of them exist to prevent.
    fn refold(&mut self) {
        self.local = local_view(&self.dag, &mut self.memo);
        self.writers = model_writers(&self.local);
        // DT.40, rule R1m-f: the gate's withdrawn set, from the fold and
        // refreshed with the writer set; see this type's `withdrawn` field.
        self.withdrawn = withdrawn_in(&self.local);
        // DT.40, rule R1m-f-p: the decision behind each withdrawal, which the
        // fence record names; see this type's `withdrawals` field.
        self.withdrawals = withdrawals_in(&self.local);
        // Union rather than assignment: `decided` accumulates withdrawals from
        // the history and the fold only ever contributes the current members.
        self.decided.extend(self.writers.iter().cloned());
        // DT.40: from the fold, so only an effective withdrawal removes an
        // invitee; see this type's `invitees` field.
        self.invitees = pending_invitees(&self.local);
    }

    /// Whether this plane's history has decided about a principal at all.
    ///
    /// The denominator's second question. See this type's `decided` field for
    /// why it is not the negation of [`GovPlane::admits_principal`], and
    /// [`moirai_protocol::governance::admission::AdmissionOracle::governs_principal`]
    /// for what the delivery path does with the pair.
    pub fn governs_principal(&self, id: &ReplicaId) -> bool {
        self.decided.contains(id)
    }

    /// The governance operations a declared cut names that this replica lacks.
    ///
    /// Empty when the cut resolves, which is the common case and the one that
    /// must not allocate: [`GovDag::resolves`] answers it by membership test and
    /// only the missing arm builds a list. The caller is the network layer,
    /// which turns a non-empty answer into a request back to the peer that sent
    /// the frame — the one place the sending [`PeerId`] is still in scope.
    ///
    /// [`PeerId`]: https://docs.rs/  "moirai_network::transport::PeerId"
    pub fn missing(&self, gref: &Gref) -> Vec<Hash> {
        if self.dag.resolves(gref) {
            return Vec::new();
        }
        match self.dag.resolve(gref) {
            Resolution::Missing { missing } => missing,
            // Unreachable for the reason `verdict` gives at its own fallback,
            // and answered as "nothing to fetch" rather than as a fetch request
            // nobody can serve.
            Resolution::Resolved { .. } => Vec::new(),
        }
    }

    /// Whether this plane holds a governance operation by hash.
    ///
    /// The other half of the pull-back: a peer that was asked for hashes answers
    /// with the ones it has.
    pub fn get(&self, hash: &Hash) -> Option<&SignedGovOp> {
        self.dag.get(hash)
    }

    /// The cut a writer on this replica stamps on the operations it issues.
    ///
    /// The current head set, which after any quiet period is a single hash.
    pub fn gref(&self) -> Gref {
        self.dag.heads()
    }

    /// Whether a principal belongs in this replica's stability denominator.
    ///
    /// The mask's question, answered at the local heads rather than at any cut
    /// a writer declared: whose acknowledgement a frontier waits for is a
    /// property of what this replica currently believes the membership to be,
    /// not of what some operation's author believed when it wrote.
    ///
    /// # The audit role is the reason this is not simply "is a member"
    ///
    /// An [`Observer`] is a member of the cluster and holds the whole
    /// governance stream, and it must still count in no model log's
    /// denominator: a compliance replica whose column constrained the minimum
    /// would pin every stability frontier to its own lag, which is the E4
    /// phenomenon with the auditor in the silent member's seat. So the question
    /// is not membership but whether the role writes model operations at all.
    /// `gm11` is the test, and it discriminates only against a control run
    /// without the observer.
    ///
    /// # Cost
    ///
    /// A set lookup against the materialized writer set, not a fold and not a
    /// curve decompression. See this type's `writers` field.
    ///
    /// [`Observer`]: Role::Observer
    pub fn admits_principal(&self, id: &ReplicaId) -> bool {
        self.writers.contains(id)
    }

    /// Whether a principal belongs in this replica's stability denominator:
    /// a model writer at the local heads, or a pending invitee to a writing
    /// role (DT.40, rule R1m).
    ///
    /// Wider than [`GovPlane::admits_principal`] on purpose, and only for the
    /// denominator: the gate still holds every operation of an invitee until
    /// its approval.
    pub fn counts_principal(&self, id: &ReplicaId) -> bool {
        self.writers.contains(id) || self.invitees.contains(id)
    }

    /// The principals every hosted log gives a counted row as soon as this
    /// plane names them: members approved to write model operations, and
    /// pending invitees (DT.40, rule R1m).
    ///
    /// Members as well as invitees because a governed log on
    /// `akira/detune-component` has the bootstrap set {own id}, so an approved
    /// member this replica has not heard from yet would otherwise have no row
    /// and the same first-write race as an invitee; this also covers a member
    /// approved with no invitation, and an invitation and approval that arrive
    /// in one batch. Members and not admins: the cluster's administrator may
    /// hold no replica at all (the offline founder key), and a counted row
    /// that never advances would stop every frontier for good. A deployment
    /// in which an administrator writes model operations is outside this rule.
    pub fn pending_principals(&self) -> Vec<String> {
        self.local
            .members()
            .iter()
            .filter(|(_, membership)| membership.role() == Role::Member)
            .map(|(principal, _)| principal.display_id())
            .chain(self.invitees.iter().cloned())
            .collect()
    }

    /// Pin the roster this node started from: the model writers in the fold at
    /// `heads` (DT.40, the readiness contract).
    ///
    /// Called once by the node after loading its configured roster and before
    /// hosting any log, with the roster's heads from configuration rather than
    /// whatever the plane holds at a restart. Refused, pinning nothing, when
    /// the cut is empty or names an operation this plane does not hold. A
    /// second pin at the same heads changes nothing; at other heads it is
    /// refused and the first pin stands, whether or not they fold to the same
    /// writers.
    pub fn pin_roster(&mut self, heads: &[Hash]) -> Result<(), GovernanceError> {
        if let Some(pinned) = &self.roster_heads {
            let same =
                pinned.iter().collect::<BTreeSet<_>>() == heads.iter().collect::<BTreeSet<_>>();
            if same {
                return Ok(());
            }
            return Err(GovernanceError::RosterAlreadyPinned {
                pinned: pinned.clone(),
                offered: heads.to_vec(),
            });
        }
        if heads.is_empty() {
            return Err(GovernanceError::EmptyRosterCut);
        }
        if let Some(head) = heads.iter().find(|head| !self.dag.contains(head)) {
            return Err(GovernanceError::UnknownHead { head: *head });
        }
        let view = self.dag.fold(heads)?;
        self.roster = Some(model_writers(&view));
        self.roster_heads = Some(heads.to_vec());
        Ok(())
    }

    /// The pinned roster, if the node pinned one.
    pub fn roster(&self) -> Option<&BTreeSet<String>> {
        self.roster.as_ref()
    }

    /// The configured cut the roster was pinned at, if the node pinned one.
    pub fn roster_heads(&self) -> Option<&[Hash]> {
        self.roster_heads.as_deref()
    }

    /// Whether `id` needs an issue witness before its first operation in a
    /// log: a roster is pinned and `id` is not in it (DT.40).
    pub fn issue_witness_required(&self, id: &ReplicaId) -> bool {
        self.roster
            .as_ref()
            .is_some_and(|roster| !roster.contains(id))
    }

    /// Whether the governance state at the cut `gref` names makes `id`
    /// counted in the stability denominator (rule R1m: a model writer or a
    /// pending invitee) (DT.40, the readiness contract).
    ///
    /// A fold at the cut, not memoized: the gate reads the plane under a
    /// shared lock and the memo needs a mutable one. Asked only while a log
    /// has issued nothing, once per delivered operation until one witnesses
    /// readiness, and answered `false` at once for a principal the local heads
    /// do not count, so a stranger costs one lookup per delivery. An empty
    /// cut, or one this replica cannot fold, counts nobody.
    pub fn counts_at(&self, gref: &Gref, id: &ReplicaId) -> bool {
        if gref.is_empty() || !self.counts_principal(id) {
            return false;
        }
        self.dag
            .fold(gref.heads())
            .is_ok_and(|view| counted_in(&view, id))
    }

    /// The governance plane's answer about one model operation.
    ///
    /// Two questions in a fixed order, and the order is not arbitrary. First:
    /// has the governance prefix the writer declared arrived here? A receiver
    /// that cannot resolve the cut knows nothing yet and must not answer the
    /// second question, because it would be answering from a governance state
    /// whose relationship to the writer's it cannot yet establish. Only once the
    /// cut resolves: may this writer write into a model log at all?
    ///
    /// # The declared cut is a precondition, not the cut the answer is folded at
    ///
    /// Worth stating plainly, because the design document says otherwise and
    /// this code is the truth. The gref is used here as an *existence check* —
    /// "have the writer's governance heads arrived" — and authorisation is then
    /// decided at this receiver's own heads, not at the writer's declared cut.
    /// That is deliberate and [`Verdict::Unauthorized`] argues for it: a revoked
    /// writer chooses its own gref, so a rule that folded at the declared cut
    /// would be lifted by the writer simply naming the last cut in which it was
    /// still a member. `gm10` writes under exactly that stale cut on purpose.
    ///
    /// What this costs is that the D2 validation plan's §2(b) — "B admits
    /// immediately, folds G at exactly the named cut" — is not what happens, and
    /// `gm3` discharges that clause by folding at the cut *itself* rather than
    /// by asking the gate. The clause and the gate disagree; the gate is right
    /// and the clause should be corrected.
    ///
    /// Four values, of which the boundary hears two. See [`Verdict`].
    pub fn verdict(&self, request: &AdmissionRequest<'_>) -> Verdict {
        // `resolves` and not `resolve`: the resolved arm of the full answer
        // allocates the cut, and this function is the one that never reads it.
        if self.dag.resolves(request.gref()) {
            return self.writer_verdict(request.origin().origin_id(), request);
        }
        match self.dag.resolve(request.gref()) {
            Resolution::Missing { missing } => Verdict::AwaitingGovernance { missing },
            // Unreachable: `resolves` is `false` exactly when `resolve` answers
            // `Missing`, and both read `GovDag::contains` over the same heads.
            // Answering `Admit` here would be the one direction this boundary
            // must never default in, so the fallback re-asks the writer question
            // rather than assuming an answer.
            Resolution::Resolved { .. } => {
                self.writer_verdict(request.origin().origin_id(), request)
            }
        }
    }

    /// Whether the writer behind an operation may write model operations here.
    ///
    /// Two inputs and not one, because "may this principal write" and "is this
    /// principal who it says it is" are different questions and the boundary has
    /// to answer both. The membership answers the first; the signature the
    /// writer presented answers the second.
    ///
    /// # The three arms, and the defect the middle one closes
    ///
    /// A [`Refuted`] claim is never admissible whatever the membership says: the
    /// operation either was changed after it was signed or was signed by
    /// somebody other than the principal it names, and both are evidence rather
    /// than lag.
    ///
    /// A [`Proven`] claim is decided purely on the membership, which is what
    /// admission was always supposed to mean.
    ///
    /// An [`Unproven`] claim — no signature at all — used to be admitted for any
    /// id that was not a public key's display form, and that was the branch a
    /// review turned into a working exploit: a writer calling itself
    /// `"impostor"` was delivered by every governed replica, because the gate
    /// read "not a principal" as "outside governance" and let it through. It is
    /// now admitted for exactly one set of principals, the receiver's own static
    /// bootstrap member list, which is D2's single stated exemption from
    /// governance and the one `gm4b` already records — and only while the
    /// cluster has not *withdrawn* that principal's authority.
    ///
    /// That last clause is what the previous attempt at this was missing, and it
    /// is why the two constraints turned out to be reconcilable after all. An
    /// unconditional founder exemption makes a founder unrevocable, which `gm10`
    /// catches. Conditioning it on the withdrawal half of
    /// [`GovPlane::decided`] — the same distinction the denominator already
    /// needed — keeps the founders trusted by construction *and* lets one
    /// `revoke` fence them, because a revoked principal is decided about and
    /// absent from the writer set at the same time.
    ///
    /// What remains open is named rather than papered over: a peer that claims
    /// the id of one of the receiver's own bootstrap members, and presents no
    /// signature, is admitted. That is the bootstrap exemption and not a
    /// separate hole — the static member list is trusted by construction on this
    /// branch — and it closes the moment a deployment gives its replicas
    /// key-derived ids, because then the founders are principals and an unsigned
    /// claim to one of their names is [`Unproven`] against a `decided` set that
    /// contains it.
    ///
    /// [`Refuted`]: Authorship::Refuted
    /// [`Proven`]: Authorship::Proven
    /// [`Unproven`]: Authorship::Unproven
    fn writer_verdict(&self, id: &ReplicaId, request: &AdmissionRequest<'_>) -> Verdict {
        let admitted = self.writers.contains(id);
        // Decided against, rather than merely undecided. The fold reports the
        // two alike — see `GovView::role_of` — and the difference is exactly
        // what separates a revoked founder from one G has never been asked
        // about.
        //
        // DT.40, rule R1m-f: decided against by an effective withdrawal, read
        // from the fold at the local heads, never from `decided`, which takes a
        // withdrawal-shaped operation on receipt whatever its authority. A
        // `Revoke` a member signed, or one below its quorum, must not open the
        // fence to a pending invitee: a survivor's tie would then admit the
        // invitee's operation before this replica applies its approval.
        let withdrawn = !admitted && self.withdrawn.contains(id);
        let allowed = match request.authorship() {
            Authorship::Refuted => false,
            Authorship::Proven => admitted,
            #[cfg(feature = "crypto")]
            Authorship::Unproven => request.is_bootstrap() && !withdrawn,
            // The lite gate's one semantic change, and it is a widening by
            // design: with signing stripped, `Unproven` is the *only* claim an
            // honest lite writer can present — the Namer attributes nothing —
            // so the admitted set itself must pass this arm or no governed
            // writer would ever be admitted. What that buys an attacker is
            // stated in the design's first limit: any peer can claim any
            // admitted author's identity, and the gate takes the claim at its
            // word. The exemption reaches the folded admitted set and nothing
            // wider (`lm5`); the bootstrap-and-not-withdrawn clause carries
            // over unchanged.
            #[cfg(not(feature = "crypto"))]
            Authorship::Unproven => admitted || (request.is_bootstrap() && !withdrawn),
        };
        if allowed {
            return Verdict::Admit;
        }
        // A refuted claim is evidence and not a race: the operation was changed
        // after signing, or signed by somebody else. Fencing it would offer a
        // forger the chance to be vouched for.
        if !withdrawn || request.authorship().is_refuted() {
            return Verdict::Unauthorized;
        }
        self.fence_verdict(id, request)
    }

    /// What a revoked writer's operation is worth, which depends entirely on
    /// whether it raced the revocation.
    ///
    /// Four answers in one function because they are one decision:
    ///
    /// - already survived, so the record answers and nothing is re-derived;
    /// - not concurrent — the revocation is in the causal past of the cut the
    ///   writer declared, so the writer had been told and wrote anyway;
    /// - concurrent and tied by a survivor, so admitted permanently;
    /// - concurrent and untied, so held.
    ///
    /// # The two ways out that are not fences
    ///
    /// A replica that cannot name the operation — no digest, because it has no
    /// authenticator — cannot fence it either, and says so by refusing rather
    /// than by holding: a fence promises a repair, and a repair arrives by a
    /// survivor *naming* the operation, which is impossible for an operation
    /// that has no name. And a revocation this plane cannot find is not a
    /// revocation this plane applied, which cannot happen while `withdrawn` and
    /// `revocations` are filled in the same statement, and which refuses rather
    /// than assuming a race.
    fn fence_verdict(&self, id: &ReplicaId, request: &AdmissionRequest<'_>) -> Verdict {
        let (Some(subject), Some(_)) = (request.digest(), self.revocations.get(id)) else {
            return Verdict::Unauthorized;
        };
        if self.fences.has_survived(&subject) {
            return Verdict::Survived;
        }
        // DT.40, rule R1m-f: "had been told" is read at the writer's declared
        // cut with the same effective-withdrawal rule, not from the last
        // withdrawal-shaped operation this replica happened to apply.
        if self.declared_withdrawn(id, request.gref()) {
            return Verdict::Unauthorized;
        }
        let admits = |author: &str| self.writers.contains(author);
        if self.fences.tied_by_survivor(&subject, &admits).is_some() {
            Verdict::Survived
        } else {
            Verdict::Fenced
        }
    }

    /// Whether the cut a writer declared already shows it withdrawn.
    ///
    /// The concurrency test, and the only place the gref is read as more than an
    /// existence check. A writer whose declared cut, folded, has it withdrawn by
    /// an effective decision had applied that withdrawal before it wrote, so its
    /// operation is not concurrent with anything: it is defiance, and it is
    /// refused permanently.
    ///
    /// DT.40, rule R1m-f. At `eab1c73` this asked whether the cut contained the
    /// last withdrawal-shaped operation this replica applied for the principal
    /// (`revocations`), whatever its authority, so two replicas holding the
    /// same operations answered differently when an ineffective and an
    /// effective withdrawal reached them in different orders. A fold of the cut
    /// answers alike at every replica, and a withdrawal without authority or
    /// quorum in the cut does not count as having been told.
    ///
    /// An empty cut declares no governance context at all and therefore shows
    /// nothing, which reads as concurrent — the honest answer for an operation
    /// issued by a replica that was not running a plane when it wrote. A cut
    /// this plane cannot fold answers "not withdrawn", which errs towards the
    /// fence, as before. Not memoized: the gate reads the plane under a shared
    /// lock and the fold memo needs a mutable one. Paid only for an effectively
    /// withdrawn writer's operation, at each consultation until it survives or
    /// is refused.
    fn declared_withdrawn(&self, id: &ReplicaId, gref: &Gref) -> bool {
        if gref.is_empty() {
            return false;
        }
        self.dag
            .fold(gref.heads())
            .is_ok_and(|view| withdrawn_in(&view).contains(id))
    }

    /// Record what an arriving operation says about other operations.
    ///
    /// See [`moirai_protocol::governance::admission::AdmissionOracle::witness`]
    /// for why this happens on arrival rather than on delivery.
    ///
    /// Two filters, and each removes a class of evidence that would be worse
    /// than none. An operation with no name cannot be cited as having named
    /// anything, so a replica with no authenticator records nothing. And a
    /// refuted claim is not evidence of what its named author said, because its
    /// named author did not say it.
    ///
    /// DT.40, rule R1m-f-p (DT.42): in the crypto build the second filter
    /// takes only a proven claim ([`records_evidence`]). An unsigned frame is
    /// `Unproven`, not refuted, and the origin it claims is a name anybody may
    /// type; recorded under that name, it let a frame no admitted writer signed
    /// admit a fenced operation for good. A proven claim is still recorded on
    /// arrival, before its own delivery and before any revocation reaches this
    /// replica, which is what the two orders below need.
    ///
    /// # Why there is no third filter, and what it costs
    ///
    /// The obvious one is to record nothing until this replica has applied a
    /// revocation, on the ground that there is no fence for a tie to lift before
    /// then. It is wrong, and the way it is wrong is the reason G-A6 exists: the
    /// verdict would become a function of *when the revocation arrived here*
    /// relative to the traffic, so two replicas holding the same operations and
    /// the same governance history would answer differently about one of them
    /// depending on integration order. `gm6` delivers the revocation, the fenced
    /// operation and the tying operation in all six orders precisely to catch
    /// that, and the arming filter fails two of them.
    ///
    /// Re-offering whatever is still *waiting* at the moment the revocation
    /// arrives does not repair it either, and that is worth writing down because
    /// it is the obvious second attempt. In the two orders where the tying
    /// operation precedes the revocation, it has already been delivered by then
    /// — it is causally after the fenced operation, so if it was delivered the
    /// fenced one was too — and a delivered operation is in the log, where
    /// nothing can re-offer it.
    ///
    /// So the ledger records every predecessor reference it is shown, which
    /// makes it a function of the operations seen and of nothing else. What that
    /// costs is stated at [`crate::fence::MAX_TIES`]: the map grows with traffic
    /// rather than with fences, it is bounded, and the bound refuses new evidence
    /// rather than discarding old. Pruning it behind a causal-stability frontier
    /// — an operation stable at every member can never be fenced — is owed and
    /// is the same shape as the pruning D2 already defers for G itself.
    pub fn witness(&mut self, request: &AdmissionRequest<'_>) {
        // DT.40, rule R1m-f-p: the evidence filter, the first statement of the
        // write path.
        if request.predecessors().is_empty() || !records_evidence(request.authorship()) {
            return;
        }
        let Some(by) = request.digest() else {
            return;
        };
        // Through the resolver's fallible lookup and not `EventId::origin_id`,
        // which unwraps: a request is built from an event whose resolver came
        // off the wire.
        let Some(author) = request
            .origin()
            .resolver()
            .resolve(request.origin().idx())
            .map(ToOwned::to_owned)
        else {
            return;
        };
        // The tying operation's own sequence number travels with the evidence,
        // because it is what `FenceLedger::prune_stable` compares against the
        // model plane's frontier. Read off the request rather than derived,
        // like every other field the gate is shown.
        let seq = request.origin().seq();
        for subject in request.predecessors() {
            self.fences.record_tie(*subject, by, &author, seq);
        }
    }

    /// Forget the fence evidence the model plane's stability frontier has
    /// passed.
    ///
    /// The plane's half of the signal described at
    /// [`moirai_protocol::governance::stability::StableFrontier`]. It touches
    /// the evidence and nothing else: the durable record, the fenced set and the
    /// survived set are answers already given, and this crate never withdraws
    /// one. See [`crate::fence::FenceLedger::prune_stable`] for why the frontier
    /// makes the evidence unreadable rather than merely unlikely to be read.
    pub fn note_stable(&mut self, frontier: &dyn StableFrontier) -> usize {
        self.fences.prune_stable(frontier)
    }

    /// Whether enough evidence has accumulated for a prune to be worth its
    /// walk. See [`crate::fence::FenceLedger::wants_prune`].
    pub const fn wants_prune(&self) -> bool {
        self.fences.wants_prune()
    }

    /// Write a fence decision to the durable record.
    ///
    /// Separate from taking the decision because the decision is taken under a
    /// read lock and this needs a write one — and because it must happen for a
    /// revoked writer's concurrent work and for nothing else, which is what
    /// keeps every other operation off the write lock entirely. Idempotent: the
    /// drain re-asks the gate on every pass, and the ledger writes one line per
    /// operation however often it is told.
    pub fn record_fence(&mut self, request: &AdmissionRequest<'_>, verdict: &Verdict) {
        let Some(subject) = request.digest() else {
            return;
        };
        let Some(principal) = request
            .origin()
            .resolver()
            .resolve(request.origin().idx())
            .map(ToOwned::to_owned)
        else {
            return;
        };
        // DT.40, rule R1m-f-p: the effective decision the fold carried
        // (`withdrawals`), never the last withdrawal-shaped operation this
        // replica applied, which can be one without authority and depends on
        // receipt order. This rule reaches a fence outcome only through an
        // effective withdrawal, so the fallback to `revocations` is not taken
        // here; it keeps a line for a gate that reaches the fence otherwise
        // rather than losing a decision from the record.
        let Some(revocation) = self
            .withdrawals
            .get(&principal)
            .or_else(|| self.revocations.get(&principal))
            .copied()
        else {
            return;
        };
        let tag = Tag::new(request.origin().clone(), request.lamport());
        match verdict {
            Verdict::Fenced => self.fences.note_fenced(FenceEntry::Fenced {
                tag,
                subject,
                principal,
                revocation,
            }),
            Verdict::Survived => {
                // Re-derived here rather than carried on the verdict, because
                // the answer may already be on the record — a second
                // consultation of an operation that survived long ago — in which
                // case there is nothing to write and no tie to name.
                if self.fences.has_survived(&subject) {
                    return;
                }
                let admits = |author: &str| self.writers.contains(author);
                let Some(tie) = self.fences.tied_by_survivor(&subject, &admits) else {
                    return;
                };
                self.fences.note_survived(FenceEntry::Survived {
                    tag,
                    subject,
                    principal,
                    revocation,
                    tie: *tie.by(),
                    witness: tie.author().to_owned(),
                });
            }
            Verdict::Admit | Verdict::Unauthorized | Verdict::AwaitingGovernance { .. } => {}
        }
    }

    /// Whether everything an arriving operation names is already on the record.
    ///
    /// The read-side half of [`GovPlane::witness`], and it exists to keep the
    /// write lock off the repeated paths rather than to change any answer. The
    /// same operation is shown to the gate several times — once on arrival, once
    /// on every pass of the held-buffer drain, and once per governance apply
    /// while it waits — and only the first of those has anything to record. A
    /// replica hosting N model logs must not serialise all of them behind a
    /// write lock to be told something it already knows.
    pub fn knows_all_ties(&self, request: &AdmissionRequest<'_>) -> bool {
        // DT.40, rule R1m-f-p: a frame whose ties the ledger does not take has
        // nothing to record, so nothing is missing, and the write lock is not
        // taken to find that out. No answer changes: the write path refuses
        // the same frames.
        if !records_evidence(request.authorship()) {
            return true;
        }
        let Some(by) = request.digest() else {
            // Nothing to record, so nothing is missing. The write path filters
            // this out too; answering `true` here keeps it from taking the lock
            // to find that out.
            return true;
        };
        request
            .predecessors()
            .iter()
            .all(|subject| self.fences.knows_tie(subject, &by))
    }

    /// The durable fence record: who was fenced, under which revocation, and on
    /// which tie each fencing was lifted.
    ///
    /// D2's decision (b) puts this on the governance side of the boundary rather
    /// than in the PO-Log, and the reason is structural: a model operation
    /// enters the log through `TaggedOp::from`, which keeps the operation and
    /// its tag and drops everything else, so a gref carried on the event is gone
    /// the moment the operation is applied. Here it survives, and an audit
    /// replica — which holds the governance stream and no model plaintext — can
    /// read it. `gm13` is the test.
    pub fn fence_log(&self) -> &[FenceEntry] {
        self.fences.log()
    }

    /// Predecessor references this plane dropped to make room. See
    /// [`crate::fence::MAX_TIES`].
    pub const fn evicted_ties(&self) -> u64 {
        self.fences.evicted_ties()
    }

    /// Predecessor references this plane dropped because the model plane's
    /// stability frontier had passed them. See
    /// [`FenceLedger::prune_stable`].
    pub const fn pruned_ties(&self) -> u64 {
        self.fences.pruned_ties()
    }

    /// Distinct operations this plane's gate has fenced. See
    /// [`FenceLedger::fenced_count`].
    pub fn fenced_ops(&self) -> usize {
        self.fences.fenced_count()
    }

    /// How many of those a survivor's tie has lifted. See
    /// [`FenceLedger::survived_count`].
    pub fn fences_lifted(&self) -> usize {
        self.fences.survived_count()
    }

    /// Predecessor references held as fence evidence. See
    /// [`FenceLedger::tie_count`].
    pub const fn tie_count(&self) -> usize {
        self.fences.tie_count()
    }

    /// Distinct governance cuts this plane has a folded answer for.
    ///
    /// The size of the cache the refold reads, exposed for the same reason
    /// [`GovPlane::tie_count`] is: a bounded structure whose bound cannot be
    /// observed is a bound nobody can tell has been reached. One entry per
    /// governance operation is the ordinary shape; a number that has stopped
    /// climbing with `applied()` is a plane at `MAX_FOLD_MEMO`, which is slower
    /// and not wrong.
    pub fn memoized_folds(&self) -> usize {
        self.memo.len()
    }
}

/// The display form of every principal a view puts in a model log.
///
/// Built once per governance apply and read once per delivered operation, which
/// is the trade [`GovPlane::writers`] describes.
/// The display forms an operation withdraws authority from, if any.
///
/// `Revoke` names one and `Succeed` names its retiring incumbent; every other
/// variant withdraws nothing. Written as a match over the whole enum rather than
/// through `GovOp::subject`, so that a variant added later has to be considered
/// here rather than inheriting an answer from a convenience accessor.
fn withdrawn_by(op: &GovOp) -> Option<String> {
    match op {
        GovOp::Revoke { principal } => Some(principal.display_id()),
        GovOp::Succeed { retiring, .. } => Some(retiring.display_id()),
        GovOp::Genesis { .. } | GovOp::Invite { .. } | GovOp::Approve { .. } => None,
        #[cfg(feature = "crypto")]
        GovOp::PolicyChange { .. } => None,
    }
}

fn model_writers(view: &GovView) -> BTreeSet<String> {
    view.members()
        .iter()
        .filter(|(_, membership)| match membership.role() {
            Role::Admin | Role::Member => true,
            Role::Observer => false,
        })
        .map(|(principal, _)| principal.display_id())
        .collect()
}

/// Invitees to a writing role whose invitation stands at a cut: not admitted
/// (the fold drops an admitted invitee from its invitations) and not withdrawn
/// by an effective decision. DT.40, rule R1m.
///
/// A function of the fold alone, so every replica holding the same heads
/// answers alike, and a withdrawal-shaped operation without authority or
/// quorum changes nothing here.
fn pending_invitees(view: &GovView) -> BTreeSet<String> {
    view.invitations()
        .iter()
        .filter(|(_, invitation)| matches!(invitation.role(), Role::Admin | Role::Member))
        .filter(|(principal, _)| !view.withdrawn().contains(*principal))
        .map(|(principal, _)| principal.display_id())
        .collect()
}

/// Whether a view counts `id` in the stability denominator under rule R1m: a
/// model writer, or a pending invitee to a writing role.
fn counted_in(view: &GovView, id: &ReplicaId) -> bool {
    model_writers(view).contains(id) || pending_invitees(view).contains(id)
}

/// The display form of every principal whose winning decision in a view is a
/// withdrawal ([`GovView::withdrawn`]). DT.40, rule R1m-f: the gate reads the
/// same effective-withdrawal rule the count reads.
fn withdrawn_in(view: &GovView) -> BTreeSet<String> {
    view.withdrawn()
        .iter()
        .map(|principal| principal.display_id())
        .collect()
}

/// The effective decision behind each principal a view has withdrawn
/// ([`GovView::withdrawals`]), by display form. DT.40, rule R1m-f-p.
fn withdrawals_in(view: &GovView) -> BTreeMap<String, Hash> {
    view.withdrawals()
        .iter()
        .map(|(principal, decision)| (principal.display_id(), *decision))
        .collect()
}

/// Whether a frame's predecessor references may enter the fence ledger, by
/// what the receiver established about its writer.
///
/// DT.40, rule R1m-f-p (DT.42). A tie lifts a fence for good, so it counts
/// only from a writer the receiver can prove: in the crypto build, a frame
/// whose signature verifies over exactly its bytes, predecessor list
/// included, under the key its origin id spells. An unsigned frame is
/// `Unproven`, and at `eab1c73` it was recorded all the same, under the name it
/// claims. A refuted frame is evidence of nothing, as before. The lite build
/// proves no writer, its fence rests on unproven ties by design (D2-lite's
/// stated limit), and it keeps taking them.
const fn records_evidence(authorship: Authorship) -> bool {
    match authorship {
        Authorship::Proven => true,
        Authorship::Refuted => false,
        #[cfg(feature = "crypto")]
        Authorship::Unproven => false,
        #[cfg(not(feature = "crypto"))]
        Authorship::Unproven => true,
    }
}

/// Fold G at its own heads, for the one caller entitled to cache the answer.
///
/// The fold cannot fail here for a reason a plane could repair: it reads only
/// operations this replica holds, and [`crate::GovDag::insert`] refuses an
/// operation whose predecessors are absent, so a local cut is always complete.
/// Should that ever stop being true, the fallback admits nobody rather than
/// everybody — the direction every default at this boundary errs in, because a
/// gate that opens on an internal error is not a gate.
fn local_view(dag: &GovDag, memo: &mut FoldMemo) -> GovView {
    dag.view_with(memo).unwrap_or_else(|error| {
        // The fallback is silent in a release build because this crate has no
        // logging facility to be loud in, and adding one to a boundary that
        // cannot fail would be the wrong order to do it in. A `debug_assert`
        // is the affordance that does exist: every test in the workspace runs
        // in a build where this fires, so an argument that stopped being true
        // stops being true audibly.
        debug_assert!(false, "a local cut failed to fold: {error}");
        let _ = error;
        GovView::empty()
    })
}

/// What one replica's fence ledger amounts to, as a monitoring path reads it.
///
/// The audit answer is [`GovPlane::fence_log`] and stays that way: an auditor
/// asks who was fenced under which revocation, and no count answers that. These
/// four are the *operational* question a live replica is asked instead — is
/// this replica holding work on a revocation, is any of it healing, and is the
/// evidence buffer at its bound — and they are counts precisely so that a
/// replica polled every second pays no walk over a record that only grows.
///
/// `Default` is the ungoverned replica: no plane, nothing fenced, and the same
/// zeros a governed replica reports before its first revocation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FenceCounters {
    /// Distinct operations this replica's gate has fenced.
    pub fenced: usize,
    /// How many of those a survivor's tie has since lifted, permanently.
    pub lifted: usize,
    /// Predecessor references held as fence evidence. Bounded by
    /// [`crate::fence::MAX_TIES`].
    pub ties: usize,
    /// References dropped to make room because that bound was reached. Above
    /// zero, this replica may be holding work a tie would have released — and,
    /// since the stability prune keeps the ledger below its bound in any
    /// cluster that stabilises, it says causal stability has stalled.
    pub evicted_ties: u64,
    /// References dropped because the model plane's stability frontier had
    /// passed them. The healthy counterpart of `evicted_ties`: this is evidence
    /// that provably could never be read again.
    pub pruned_ties: u64,
}

/// A governance plane shared by every model log in one process.
///
/// Cloning shares; it does not copy. That is the whole mechanism behind D2's
/// amortization claim, and it is why the type is a newtype around the `Arc`
/// rather than an alias — a caller cannot accidentally end up with two planes
/// where it meant one.
#[derive(Clone)]
pub struct SharedPlane(Arc<RwLock<GovPlane>>);

impl SharedPlane {
    /// Open a shared plane on a cluster's genesis certificate.
    pub fn from_genesis(genesis: GenesisCertificate) -> Self {
        Self(Arc::new(RwLock::new(GovPlane::from_genesis(genesis))))
    }

    /// Read the plane.
    ///
    /// A poisoned lock is recovered rather than propagated. Poisoning means
    /// some other thread panicked while holding the write guard; the governance
    /// DAG is append-only and every mutation of it is a single `insert` that
    /// either completes or leaves the DAG untouched, so there is no torn state
    /// to protect a reader from. Turning that into a delivery-path error would
    /// stop a replica for a reason that has nothing to do with governance.
    pub fn read(&self) -> RwLockReadGuard<'_, GovPlane> {
        self.0
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Take the plane for writing. See [`SharedPlane::read`] on poisoning.
    pub fn write(&self) -> RwLockWriteGuard<'_, GovPlane> {
        self.0
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Apply one governance operation, once, for every model log on this
    /// replica.
    pub fn apply(&self, op: SignedGovOp) -> Result<Hash, GovernanceError> {
        self.write().apply(op)
    }

    /// Take a peer's governance operations, once, for every model log on this
    /// replica. See [`GovPlane::merge`].
    ///
    /// The write guard is held for the whole batch rather than reacquired per
    /// operation, so a gate on another thread reads either the state before the
    /// heal or the state after it and never a cut halfway through one.
    pub fn merge<I>(&self, ops: I) -> Merged
    where
        I: IntoIterator<Item = SignedGovOp>,
    {
        self.write().merge(ops)
    }

    /// Governance operations parked here waiting for a predecessor. See
    /// [`GovPlane::pending`].
    pub fn pending(&self) -> usize {
        self.read().pending()
    }

    /// The cut this replica's writers stamp on the operations they issue.
    pub fn gref(&self) -> Gref {
        self.read().gref()
    }

    /// The governance operations a declared cut names that this replica lacks.
    /// See [`GovPlane::missing`].
    pub fn missing(&self, gref: &Gref) -> Vec<Hash> {
        self.read().missing(gref)
    }

    /// The governance operations a peer asked for, as many of them as this
    /// plane holds.
    ///
    /// Cloned out from under the read guard rather than borrowed, because the
    /// caller is about to put them on a socket and holding a lock across a write
    /// would make every gate in the process wait on a peer's receive buffer.
    pub fn hold_of(&self, wanted: &[Hash]) -> Vec<SignedGovOp> {
        let plane = self.read();
        wanted
            .iter()
            .filter_map(|hash| plane.get(hash))
            .cloned()
            .collect()
    }

    /// Governance operations applied on this replica. See [`GovPlane::applied`].
    pub fn applied(&self) -> u64 {
        self.read().applied()
    }

    /// Governance bytes applied on this replica. See
    /// [`GovPlane::applied_bytes`].
    pub fn applied_bytes(&self) -> u64 {
        self.read().applied_bytes()
    }

    /// A copy of the durable fence record. See [`GovPlane::fence_log`].
    ///
    /// Cloned out from under the read guard rather than borrowed, because the
    /// alternative is a guard in a caller's hands for as long as it reads — and
    /// an audit pass is exactly the caller most likely to hold one while doing
    /// something slow.
    pub fn fence_log(&self) -> Vec<FenceEntry> {
        self.read().fence_log().to_vec()
    }

    /// What this replica's gate has fenced, and what has since been lifted.
    ///
    /// One read guard for all four rather than four accessors a caller would
    /// take the lock four times for, because the caller is a metrics block and
    /// the four have to describe one instant: a `fenced` read taken before a
    /// lift and a `lifted` read taken after it would report a replica that had
    /// lifted more fences than it ever set.
    pub fn fences(&self) -> FenceCounters {
        let plane = self.read();
        FenceCounters {
            fenced: plane.fenced_ops(),
            lifted: plane.fences_lifted(),
            ties: plane.tie_count(),
            evicted_ties: plane.evicted_ties(),
            pruned_ties: plane.pruned_ties(),
        }
    }

    /// A gate onto this plane, for one model log's delivery path.
    ///
    /// Handed out as a boxed trait object because that is what `Tcsb` stores:
    /// the protocol crate knows the question and not the answer, which is the
    /// direction of the whole dependency.
    pub fn oracle(&self) -> Box<dyn AdmissionOracle> {
        Box::new(PlaneOracle(self.clone()))
    }
}

impl Debug for SharedPlane {
    /// The session and the size, not the log.
    ///
    /// `Tcsb` derives `Debug` and a replica whose gate cannot be printed is a
    /// replica that cannot be debugged from a test failure — but printing the
    /// whole governance DAG inside every replica dump would bury the model
    /// state a reader is actually looking at.
    ///
    /// The parked count is here because a replica stuck halfway through a heal
    /// looks exactly like a replica that heard nothing, and this is the one
    /// number that tells the two apart.
    ///
    /// # `try_read` and not `read`
    ///
    /// Because this is reached by `{:?}` on a `Tcsb`, on a `Replica`, or on
    /// anything holding one, and a caller can perfectly reasonably be holding
    /// the write guard at that moment — `let guard = plane.write(); …
    /// dbg!(&replica);` compiles, reads sensibly, and would deadlock a `std`
    /// `RwLock` against itself on one thread. A formatter has no business
    /// blocking, still less blocking forever, so a plane that is mid-write
    /// prints that it is mid-write. Which is also information: it is the state a
    /// deadlock investigation is looking for.
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        let plane = match self.0.try_read() {
            Ok(plane) => plane,
            // Poisoned is recovered here for the same reason `read` recovers it:
            // the DAG is append-only and every mutation is all-or-nothing, so
            // there is no torn state to protect a reader from.
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => {
                return f
                    .debug_struct("SharedPlane")
                    .field("state", &"locked for writing")
                    .finish();
            }
        };
        f.debug_struct("SharedPlane")
            .field("session", &plane.session_id().short())
            .field("operations", &plane.dag().operation_count())
            .field("heads", &plane.dag().head_count())
            .field("applied", &plane.applied())
            .field("pending", &plane.pending())
            .finish()
    }
}

/// One model log's view of the shared plane: ask a question, get admit or hold.
///
/// Holds a clone of the `Arc` and nothing of its own, so N of these against one
/// plane is one governance state and N pointers to it.
#[derive(Clone, Debug)]
pub struct PlaneOracle(SharedPlane);

impl PlaneOracle {
    /// The plane behind this gate.
    pub fn plane(&self) -> &SharedPlane {
        &self.0
    }
}

impl AdmissionOracle for PlaneOracle {
    /// Decide under the read lock; write only when the decision was a fence.
    ///
    /// The two-step is what keeps D2's amortization claim true in the presence
    /// of a durable record. Every delivered operation reads the plane, which N
    /// model logs can do at once; only a revoked writer's *concurrent* work
    /// takes the write lock, and only in order to append one line that is then
    /// never rewritten. An implementation that recorded under one lock for the
    /// whole call would serialise every model log in the process behind the
    /// rarest event in the system.
    ///
    /// The gap between the two locks is not a race: both halves are monotone and
    /// idempotent, so another thread reaching the same decision in between
    /// writes the same line and the ledger keeps one.
    fn verdict(&self, request: &AdmissionRequest<'_>) -> Admission {
        let verdict = self.0.read().verdict(request);
        if verdict.is_fence_outcome() {
            self.0.write().record_fence(request, &verdict);
        }
        verdict.admission()
    }

    fn admits_principal(&self, id: &ReplicaId) -> bool {
        self.0.read().admits_principal(id)
    }

    fn governs_principal(&self, id: &ReplicaId) -> bool {
        self.0.read().governs_principal(id)
    }

    fn counts_principal(&self, id: &ReplicaId) -> bool {
        self.0.read().counts_principal(id)
    }

    fn pending_principals(&self) -> Vec<ReplicaIdOwned> {
        self.0.read().pending_principals()
    }

    fn issue_witness_required(&self, id: &ReplicaId) -> bool {
        self.0.read().issue_witness_required(id)
    }

    fn counts_at(&self, gref: &Gref, id: &ReplicaId) -> bool {
        self.0.read().counts_at(gref, id)
    }

    /// Also two steps, and the read is the one that usually ends it.
    ///
    /// An operation is shown to the gate once on arrival and then again on every
    /// drain pass and every governance apply while it waits, so all but the
    /// first are answered under the read lock by
    /// [`GovPlane::knows_all_ties`] and never reach the write one.
    fn witness(&self, request: &AdmissionRequest<'_>) {
        if request.predecessors().is_empty() || self.0.read().knows_all_ties(request) {
            return;
        }
        self.0.write().witness(request);
    }

    /// Two steps again, and the read ends it in every cluster that is not
    /// accumulating evidence.
    ///
    /// The frontier advances once per delivered operation, so this is called as
    /// often as anything on the delivery path is; the prune it enables is a walk
    /// over the whole ledger. `wants_prune` is the cheap question that keeps the
    /// walk — and the write lock every model log in the process would queue
    /// behind — down to once per `PRUNE_STRIDE` recorded ties. See
    /// [`crate::fence::MAX_TIES`].
    fn note_stable(&self, frontier: &dyn StableFrontier) {
        if !self.0.read().wants_prune() {
            return;
        }
        self.0.write().note_stable(frontier);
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
    use moirai_protocol::{
        clock::version_vector::Seq, event::id::EventId, replica::ReplicaIdx,
        utils::intern_str::Interner,
    };

    fn keypair(seed: u8) -> ReplicaKeypair {
        ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
    }

    fn origin() -> EventId {
        let mut interner = Interner::new();
        let (idx, _) = interner.intern("replica-a");
        debug_assert_eq!(idx, ReplicaIdx(0));
        EventId::new(idx, 1 as Seq, interner.resolver().clone())
    }

    /// A request from a founder, so that the *gref* is the only thing these
    /// tests vary.
    ///
    /// The bootstrap flag is what the receiver's delivery path supplies about
    /// its own static member list; without it every request below would be
    /// refused on authorship and the resolution half — which is what these tests
    /// are about — would never be reached. `writer_verdict`'s own tests are
    /// where authorship varies.
    fn request<'a>(id: &'a EventId, gref: &'a Gref) -> AdmissionRequest<'a> {
        AdmissionRequest::new(id, gref, &[]).from_bootstrap(true)
    }

    fn plane() -> (SharedPlane, ReplicaKeypair) {
        let founder = keypair(1);
        let genesis = GenesisCertificate::create(&founder, "cea-crdt", Policy::default());
        (SharedPlane::from_genesis(genesis), founder)
    }

    fn approve(principal: u8) -> GovOp {
        GovOp::Approve {
            principal: keypair(principal).public(),
            role: Role::Member,
            credential: Credential::Human,
        }
    }

    /// The stability signal crosses the seam and reaches the ledger, and the
    /// cheap question in front of it does not swallow the signal.
    ///
    /// `PlaneOracle::note_stable` is called once per advance of the frontier,
    /// which is as often as anything on the delivery path, and it declines to
    /// take the write lock until enough evidence has accumulated to be worth a
    /// walk. That guard is exactly where a signal goes missing: a plane that
    /// never prunes and a plane whose guard never opens look identical from the
    /// model side, and only the ledger can tell them apart.
    ///
    /// Falsified by: a guard that never opens, a `note_stable` wired to nothing,
    /// or a prune that ignores the frontier it is handed.
    #[test]
    fn the_frontier_crosses_the_seam_and_the_ledger_sheds() {
        let (plane, _) = plane();
        let oracle = plane.oracle();
        let mut interner = Interner::new();
        let (idx, _) = interner.intern("writer-x");
        let resolver = interner.resolver().clone();
        let gref = Gref::empty();

        // Each operation names one predecessor, so one tie per operation.
        let ties = crate::fence::MAX_TIES.min(2_000);
        for seq in 1..=ties {
            let id = EventId::new(idx, seq as Seq, resolver.clone());
            let subject = Hash::from_bytes([(seq % 251) as u8; 32]);
            let by = Hash::from_bytes([(seq / 251) as u8; 32]);
            let predecessors = [subject];
            let request = AdmissionRequest::new(&id, &gref, &predecessors)
                .with_authorship(Authorship::Proven)
                .with_digest(Some(by));
            oracle.witness(&request);
        }
        let recorded = plane.read().tie_count();
        assert!(recorded > 0, "the seam recorded no evidence at all");

        // A frontier above everything recorded takes all of it.
        oracle.note_stable(&Frontier(Seq::MAX));
        assert_eq!(
            plane.read().tie_count(),
            0,
            "the frontier reached the seam and the ledger kept its evidence"
        );
        assert_eq!(plane.read().evicted_ties(), 0, "a prune is not an eviction");
        assert!(plane.read().pruned_ties() > 0);

        // And once more with a frontier that has passed nothing, so that the
        // shedding above is the frontier's doing rather than the call's. The
        // ledger has to grow past the stride again first, which is the throttle
        // working: a prune is paid for by the evidence recorded since the last
        // one, not by the frontier moving.
        let pruned = plane.read().pruned_ties();
        for seq in ties + 1..=2 * ties {
            let id = EventId::new(idx, seq as Seq, resolver.clone());
            let subject = Hash::from_bytes([(seq % 251) as u8; 32]);
            let by = Hash::from_bytes([(seq / 251) as u8; 32]);
            let predecessors = [subject];
            let request = AdmissionRequest::new(&id, &gref, &predecessors)
                .with_authorship(Authorship::Proven)
                .with_digest(Some(by));
            oracle.witness(&request);
        }
        let regrown = plane.read().tie_count();
        assert!(regrown > 0, "the ledger did not take evidence back");
        oracle.note_stable(&Frontier(0));
        assert_eq!(
            plane.read().tie_count(),
            regrown,
            "a frontier that has passed nothing took evidence anyway"
        );
        assert_eq!(plane.read().pruned_ties(), pruned);
    }

    /// A frontier that answers the same sequence for every principal.
    struct Frontier(Seq);

    impl StableFrontier for Frontier {
        fn stable_seq(&self, _id: &ReplicaId) -> Seq {
            self.0
        }
    }

    #[test]
    fn a_cut_this_replica_holds_is_admitted_without_a_fetch() {
        let (plane, _) = plane();
        let oracle = plane.oracle();
        let gref = plane.gref();
        let id = origin();
        let request = request(&id, &gref);
        assert_eq!(oracle.verdict(&request), Admission::Admit);
    }

    #[test]
    fn a_cut_naming_an_operation_this_replica_lacks_is_held_and_names_it() {
        let (plane, founder) = plane();
        // Signed against this plane's genesis but never applied to it, so the
        // hash is real and absent rather than invented.
        let elsewhere = SignedGovOp::sign(
            GovOp::Approve {
                principal: keypair(2).public(),
                role: Role::Member,
                credential: Credential::Human,
            },
            plane.gref().heads().to_vec(),
            &founder,
        );
        let gref = Gref::new(vec![*elsewhere.hash()]);
        let id = origin();
        let request = request(&id, &gref);
        assert_eq!(plane.oracle().verdict(&request), Admission::Hold);
        assert_eq!(
            plane.read().verdict(&request),
            Verdict::AwaitingGovernance {
                missing: vec![*elsewhere.hash()]
            },
            "the hold has to name what to fetch, or the receiver cannot repair it"
        );

        // And applying exactly that operation lifts the hold, with nothing else
        // happening in between.
        plane.apply(elsewhere).expect("the operation appends");
        assert_eq!(plane.oracle().verdict(&request), Admission::Admit);
    }

    #[test]
    fn every_oracle_on_one_plane_sees_one_apply() {
        let (plane, founder) = plane();
        let oracles: Vec<Box<dyn AdmissionOracle>> = (0..4).map(|_| plane.oracle()).collect();

        let next = SignedGovOp::sign(
            GovOp::Approve {
                principal: keypair(3).public(),
                role: Role::Member,
                credential: Credential::Human,
            },
            plane.gref().heads().to_vec(),
            &founder,
        );
        let gref = Gref::new(vec![*next.hash()]);
        let id = origin();
        let request = request(&id, &gref);
        for oracle in &oracles {
            assert_eq!(oracle.verdict(&request), Admission::Hold);
        }

        plane.apply(next).expect("the operation appends");

        for oracle in &oracles {
            assert_eq!(
                oracle.verdict(&request),
                Admission::Admit,
                "one apply has to reach every gate on the plane, or the amortization claim is false"
            );
        }
        assert_eq!(plane.read().dag().operation_count(), 2);
    }

    /// A principal id in a request, so the three arms below vary authorship and
    /// nothing else.
    fn origin_named(id: &str) -> EventId {
        let mut interner = Interner::new();
        let (idx, _) = interner.intern(id);
        EventId::new(idx, 1 as Seq, interner.resolver().clone())
    }

    /// Defect B1, closed and under test.
    ///
    /// A writer whose id no key spells, and which is not one of the receiver's
    /// own bootstrap members, used to be admitted by every governed replica: the
    /// gate read "not a principal" as "outside governance". A review turned that
    /// into a working exploit with a writer calling itself `"impostor"`. It is
    /// now refused, and the exemption that remains is exactly the static
    /// bootstrap list.
    #[test]
    fn an_unauthenticated_stranger_is_refused_and_a_founder_is_not() {
        let (plane, _) = plane();
        let gref = plane.gref();
        let impostor = origin_named("impostor");
        let founder = origin_named("replica-a");

        assert_eq!(
            plane
                .read()
                .verdict(&AdmissionRequest::new(&impostor, &gref, &[])),
            Verdict::Unauthorized,
            "a writer that no key backs and no bootstrap list names was admitted"
        );
        assert_eq!(
            plane
                .read()
                .verdict(&AdmissionRequest::new(&founder, &gref, &[]).from_bootstrap(true)),
            Verdict::Admit,
            "the bootstrap exemption is the one door that stays open, and it \
             closed"
        );
    }

    /// The exemption is not an amnesty: a founder the cluster revokes stops
    /// being admitted like anybody else, which is the half an unconditional
    /// founder carve-out gets wrong and `gm10` catches.
    #[test]
    fn the_bootstrap_exemption_does_not_survive_a_revocation() {
        let (plane, founder_key) = plane();
        // A founder whose id *is* its key, so the cluster can name it at all.
        let principal = keypair(2);
        let id = principal.public().display_id();
        let origin = origin_named(&id);

        let approve = SignedGovOp::sign(approve(2), plane.gref().heads().to_vec(), &founder_key);
        plane.apply(approve).expect("the admission appends");

        let verdict = |authorship, bootstrap| {
            let gref = plane.gref();
            let request = AdmissionRequest::new(&origin, &gref, &[])
                .with_authorship(authorship)
                .from_bootstrap(bootstrap);
            plane.read().verdict(&request)
        };
        // Signed, and a member: admitted on the membership alone.
        assert_eq!(verdict(Authorship::Proven, false), Verdict::Admit);
        // Unsigned, and a founder the cluster has decided *for*: admitted under
        // the exemption.
        assert_eq!(verdict(Authorship::Unproven, true), Verdict::Admit);

        let revoke = SignedGovOp::sign(
            GovOp::Revoke {
                principal: principal.public(),
            },
            plane.gref().heads().to_vec(),
            &founder_key,
        );
        plane.apply(revoke).expect("the revocation appends");

        assert_eq!(verdict(Authorship::Proven, false), Verdict::Unauthorized);
        assert_eq!(
            verdict(Authorship::Unproven, true),
            Verdict::Unauthorized,
            "the bootstrap exemption made a founder unrevocable"
        );
    }

    /// The gate's one mode split, pinned from both sides of the seam.
    ///
    /// `writer_verdict`'s `Unproven` arm is the single semantic difference
    /// between the two builds, and mutation testing found its crypto half
    /// unpinned: widening the crypto arm to the lite shape survived the entire
    /// default suite, because every existing test asked about strangers or
    /// bootstrap founders and never about an *admitted, non-bootstrap* member
    /// presenting no signature. This is that missing question. Under crypto
    /// the claim is refused — membership admits only what a signature proves —
    /// and under lite the same request is admitted, because the widened arm is
    /// the lite kernel's one deliberate change and `lm5` bounds it from above.
    /// The ablation's "default build unchanged" invariant is exactly this arm
    /// staying mode-split, so both expectations live in one test at the seam.
    #[test]
    fn an_unsigned_claim_to_an_admitted_member_splits_the_two_builds() {
        let (plane, founder_key) = plane();
        let principal = keypair(2);
        let id = principal.public().display_id();
        let origin = origin_named(&id);
        plane
            .apply(SignedGovOp::sign(
                approve(2),
                plane.gref().heads().to_vec(),
                &founder_key,
            ))
            .expect("the admission appends");

        let gref = plane.gref();
        let request = AdmissionRequest::new(&origin, &gref, &[])
            .with_authorship(Authorship::Unproven)
            .from_bootstrap(false);
        #[cfg(feature = "crypto")]
        assert_eq!(
            plane.read().verdict(&request),
            Verdict::Unauthorized,
            "an unsigned claim to an admitted member passed the crypto gate, \
             which is the lite widening leaking into the default build"
        );
        #[cfg(not(feature = "crypto"))]
        assert_eq!(
            plane.read().verdict(&request),
            Verdict::Admit,
            "the lite arm stopped admitting the admitted set, so no governed \
             lite writer could ever be delivered"
        );
    }

    /// A broken signature is evidence, and no membership makes it admissible.
    #[test]
    fn a_refuted_signature_is_refused_however_well_placed_its_author() {
        let (plane, founder_key) = plane();
        let principal = keypair(2);
        let id = principal.public().display_id();
        let origin = origin_named(&id);
        let approve = SignedGovOp::sign(approve(2), plane.gref().heads().to_vec(), &founder_key);
        plane.apply(approve).expect("the admission appends");

        let gref = plane.gref();
        assert_eq!(
            plane.read().verdict(
                &AdmissionRequest::new(&origin, &gref, &[])
                    .with_authorship(Authorship::Refuted)
                    .from_bootstrap(true)
            ),
            Verdict::Unauthorized,
            "a tampered or impersonated frame was admitted on the strength of \
             the membership its author claimed"
        );
    }

    /// The concurrency test, at the plane rather than on replicas.
    ///
    /// Two operations by the same revoked writer, differing only in the cut they
    /// declared: one from before the revocation, one from after it. The first
    /// raced and is fenced; the second did not and is refused for good. `gm5`
    /// and `gm7` exercise the same rule over a delivery path; this is the rule
    /// itself, with nothing else in the way.
    #[test]
    fn a_revoked_writers_work_is_fenced_only_if_it_raced_the_revocation() {
        let (plane, founder_key) = plane();
        let principal = keypair(2);
        let id = principal.public().display_id();
        let origin = origin_named(&id);
        plane
            .apply(SignedGovOp::sign(
                approve(2),
                plane.gref().heads().to_vec(),
                &founder_key,
            ))
            .expect("the admission appends");

        // The cut the writer had before anybody revoked it.
        let raced = plane.gref();
        plane
            .apply(SignedGovOp::sign(
                GovOp::Revoke {
                    principal: principal.public(),
                },
                plane.gref().heads().to_vec(),
                &founder_key,
            ))
            .expect("the revocation appends");
        let told = plane.gref();

        let named = Hash::from_bytes([0xA1; 32]);
        let ask = |gref: &Gref| {
            plane.read().verdict(
                &AdmissionRequest::new(&origin, gref, &[])
                    .with_authorship(Authorship::Proven)
                    .with_digest(Some(named)),
            )
        };
        assert_eq!(
            ask(&raced),
            Verdict::Fenced,
            "work concurrent with the revocation was decided outright instead \
             of being fenced"
        );
        assert_eq!(
            ask(&told),
            Verdict::Unauthorized,
            "a writer that had applied its own revocation and wrote anyway was \
             offered a fence, which a survivor could then lift"
        );
        assert_eq!(plane.read().evicted_ties(), 0);
    }

    /// An operation this replica cannot name is refused rather than fenced.
    ///
    /// A fence is a promise that a survivor's tie can lift it, and a tie names
    /// its subject. There is nothing to name here, so holding would be a promise
    /// nothing can keep.
    #[test]
    fn a_fence_is_not_offered_to_an_operation_that_cannot_be_named() {
        let (plane, founder_key) = plane();
        let principal = keypair(2);
        let origin = origin_named(&principal.public().display_id());
        plane
            .apply(SignedGovOp::sign(
                approve(2),
                plane.gref().heads().to_vec(),
                &founder_key,
            ))
            .expect("the admission appends");
        let raced = plane.gref();
        plane
            .apply(SignedGovOp::sign(
                GovOp::Revoke {
                    principal: principal.public(),
                },
                plane.gref().heads().to_vec(),
                &founder_key,
            ))
            .expect("the revocation appends");

        assert_eq!(
            plane.read().verdict(
                &AdmissionRequest::new(&origin, &raced, &[]).with_authorship(Authorship::Proven)
            ),
            Verdict::Unauthorized
        );
        assert!(plane.read().fence_log().is_empty());
    }

    #[test]
    fn an_early_governance_operation_waits_and_its_predecessor_places_it() {
        let (plane, founder) = plane();
        // A chain of two off the genesis, neither of which this plane holds.
        let first = SignedGovOp::sign(approve(2), plane.gref().heads().to_vec(), &founder);
        let second = SignedGovOp::sign(approve(3), vec![*first.hash()], &founder);

        // Only the suffix is offered, which is what a peer's gossip does.
        let merged = plane.merge([second.clone()]);
        assert!(
            merged.applied().is_empty(),
            "an operation was placed on top of a predecessor this plane does not hold"
        );
        assert_eq!(
            merged.missing(),
            &[*first.hash()],
            "the merge has to name what to fetch, or the heal cannot be repaired"
        );
        assert!(!merged.is_complete());
        assert_eq!(plane.pending(), 1);
        assert_eq!(
            plane.applied(),
            0,
            "a parked operation was counted as applied, which would make the \
             governance-bytes column a statement about the buffer"
        );

        // The ancestor arrives on its own. Nothing re-offers the suffix, so a
        // plane that did not settle its buffer here would wait for ever.
        plane.apply(first).expect("the ancestor appends");
        assert_eq!(plane.pending(), 0);
        assert_eq!(plane.applied(), 2, "the parked suffix was not placed");
        assert!(plane.read().dag().contains(second.hash()));

        // And offering it again moves nothing: a redelivery is not an apply.
        let again = plane.merge([second]);
        assert!(again.applied().is_empty() && again.is_complete());
        assert_eq!(plane.applied(), 2);
    }

    /// The fold memo is a cache and never an answer.
    ///
    /// A plane folds against a memo it keeps between applies, so every fold it
    /// takes after the first is partly read out of entries written under an
    /// earlier, smaller governance log. The claim that makes that sound is that
    /// a complete cut's fold cannot go stale in an append-only DAG; this is that
    /// claim as an executable statement, and it is checked *at every apply*
    /// rather than at the end, because a memo that went stale would do it at the
    /// apply that invalidated it and the next one would paper over it.
    ///
    /// The workload is the generator's, so it carries real concurrency and real
    /// arbitration, and a deliberate equivocation is appended at the end: the
    /// void rule reads the same ancestry the supersession rule does, and the
    /// bitmap that replaced the ancestor-set map has to answer both alike.
    #[test]
    fn a_memoized_plane_folds_what_a_cold_fold_folds() {
        use crate::testkit::{generate, keypair as generated_keypair};

        let seed = 0x5EED_0000_0000_0003;
        let generated = generate(seed, 6, 5, 2);
        let plane = SharedPlane::from_genesis(generated.genesis.clone());

        let cold_matches = |plane: &SharedPlane, at: usize| {
            let held = plane.read();
            let cold = held
                .dag()
                .fold(held.gref().heads())
                .expect("a local cut folds");
            assert_eq!(
                held.view(),
                &cold,
                "seed {seed:#x}: the memoized fold and a cold fold disagreed \
                 after {at} applies, so the memo is answering rather than caching"
            );
        };

        for (at, op) in generated.ops.iter().enumerate() {
            plane
                .apply(op.clone())
                .expect("a generated operation appends");
            cold_matches(&plane, at + 1);
        }
        assert!(
            plane.read().memoized_folds() > 1,
            "nothing was memoized, so the comparison above compared two cold folds"
        );

        // And a fork by the founder, which is the one input that makes the void
        // rule fire and the pairwise scan run.
        let founder = generated_keypair(1);
        let heads = plane.gref().heads().to_vec();
        for principal in [20u8, 21] {
            plane
                .apply(SignedGovOp::sign(
                    approve(principal),
                    heads.clone(),
                    &founder,
                ))
                .expect("an arm of the fork appends");
        }
        #[cfg(feature = "crypto")]
        assert!(
            !plane.read().view().equivocators().is_empty(),
            "the appended fork was not detected, so the assertion below does \
             not reach the void rule"
        );
        // The lite build strips the detector, so the same fork folds as
        // ordinary concurrency with no alarm — the design's stated second
        // limit, asserted here so the strip cannot silently grow one back.
        // The memo-versus-cold comparison below still runs over the forked
        // history in both modes.
        #[cfg(not(feature = "crypto"))]
        assert!(
            plane.read().view().equivocators().is_empty(),
            "the lite build claimed an equivocation detection it does not have"
        );
        cold_matches(&plane, generated.ops.len() + 2);
    }

    #[test]
    fn an_operation_that_could_never_be_placed_is_refused_rather_than_parked() {
        let (plane, founder) = plane();
        // Both spellings of a second root. Neither becomes valid with time, so
        // parking either would be a leak that reads as lag from outside.
        let foreign = GenesisCertificate::create(&keypair(9), "another-cluster", Policy::default());
        let rootless = SignedGovOp::sign(approve(2), Vec::new(), &founder);
        let refused = [*foreign.signed().hash(), *rootless.hash()];

        let merged = plane.merge([foreign.signed().clone(), rootless]);

        assert_eq!(merged.refused(), refused);
        assert!(merged.applied().is_empty());
        assert!(
            merged.is_complete(),
            "a refusal was reported as something to fetch"
        );
        assert_eq!(plane.pending(), 0);
        assert_eq!(plane.read().dag().operation_count(), 1);
    }
}
