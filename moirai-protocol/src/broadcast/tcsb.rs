/////////////////////////////////////////////////////////////////////////////
//  Copyright (c) 2025, 2026 CEA LIST.
//
//  This program and the accompanying materials
//  are made available under the terms of the Apache License, Version 2.0
//  which accompanies this distribution, and is available at
//  https://www.apache.org/licenses/LICENSE-2.0
//
//  SPDX-License-Identifier: Apache-2.0
//
//  Contributors:
// Léo Olivier -  (CEA LIST) - Initial implementation
//
/////////////////////////////////////////////////////////////////////////////

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{Debug, Formatter},
    ops::Bound,
};

#[cfg(feature = "test_utils")]
use deepsize::DeepSizeOf;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{
    broadcast::{
        batch::Batch,
        internalizer::{Interner, Resolver, SharedInterner, lock_interner},
        message::{BatchMessage, EventMessage, SinceMessage},
        since::Since,
    },
    clock::{
        causal_frontier::CausalFrontier,
        matrix_clock::{Denominator, MatrixClock},
        version_vector::{Seq, Version},
    },
    event::{Event, id::EventId, lamport::Lamport},
    governance::{
        admission::{Admission, AdmissionOracle, AdmissionRequest},
        gref::Gref,
        hash::Hash,
        signature::{Authorship, EventAuthenticator},
        stability::StableFrontier,
    },
    replica::{ReplicaId, ReplicaIdx},
};

/// The most operations one origin's hold keeps at once. A hold drops the
/// newest and keeps the oldest: a dropped entry is still in every peer's
/// outbox and is fetched again by the next sync.
pub const MAX_HELD_PER_ORIGIN: usize = 1024;

/// The most operations the whole hold keeps at once, across every origin.
pub const MAX_HELD: usize = 16_384;

/// Why a local issue was refused before any sequence number was allocated
/// (DT.40, the readiness contract).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IssueRefused {
    /// This principal is outside the roster its plane pinned, and this log
    /// holds no witness that its first operation here would be causally after
    /// the governance operation that made it counted at the other members.
    NotSynchronized,
}

impl std::fmt::Display for IssueRefused {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotSynchronized => write!(
                f,
                "this document has not yet delivered an operation from a member \
                 whose governance cut counts this writer, nor adopted a transfer \
                 whose donor heads do; nothing was issued"
            ),
        }
    }
}

impl std::error::Error for IssueRefused {}

/// What made a log ready for its principal's first operation (DT.40).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
pub enum IssueWitness {
    /// A delivered, authenticated operation of a counted writer of this log
    /// whose declared governance cut counts this principal.
    Marker {
        origin: String,
        seq: Seq,
        digest: Option<Hash>,
    },
    /// An adopted state transfer whose verified donor heads count this
    /// principal.
    Transfer { donor: String, heads: Gref },
}

/// Why [`Replica::try_adopt`](crate::replica::Replica::try_adopt) refused a
/// state transfer: only a fresh joiner adopts, and never a suffix carrying an
/// operation refuted under the joiner's log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdoptRefused {
    /// Operations this replica has already delivered.
    pub delivered: usize,
    /// Operations this replica's admission gate is holding.
    pub held: usize,
    /// Suffix operations whose signature is refuted under this log's id.
    pub refuted: usize,
}

impl std::fmt::Display for AdoptRefused {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        if self.refuted > 0 {
            return write!(
                f,
                "the transfer's suffix carries {} operations whose signatures are \
                 refuted for this log; nothing was installed",
                self.refuted
            );
        }
        write!(
            f,
            "a replica with {} delivered and {} held operations is not a fresh \
             joiner; a state transfer would replace both",
            self.delivered, self.held
        )
    }
}

impl std::error::Error for AdoptRefused {}

/// Services of the Tagged Causal Stable Broadcast communication protocol.
pub trait IsTcsb<O> {
    /// Create a new TCSB instance for a replica with the given id and interner.
    fn new(replica_idx: ReplicaIdx, interner: Interner) -> Self;
    /// Receive a message containing a single event from another replica.
    fn receive(&mut self, message: EventMessage<O>);
    /// Receive a message containing a batch of events from another replica.
    fn receive_batch(&mut self, message: BatchMessage<O>);
    /// Transform an operation into a message containing an event to be broadcast to other replicas.
    fn send(&mut self, op: O) -> EventMessage<O>;
    /// Return a message containing the version vector and except set to pull events from other replicas.
    fn since(&self) -> SinceMessage;
    /// Return the batch of events since the given version and are not in the except set.
    fn pull(&mut self, since: SinceMessage) -> BatchMessage<O>;
    /// Return the next causally ready event to be delivered, if any.
    fn next_causally_ready(&mut self) -> Option<Event<O>>;
    /// Return the new stable causal frontier if it has advanced.
    fn is_stable(&mut self) -> Option<&CausalFrontier>;
    /// Return the replica IDs of all members in the system
    fn members(&self) -> Vec<ReplicaId>;
    /// Return the number of members in the system.
    fn members_len(&self) -> usize;
}

#[derive(Debug)]
#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
pub struct Tcsb<O> {
    replica_idx: ReplicaIdx,
    /// Received events not yet causally ready.
    /// It contains only events from other replicas than the local one.
    inbox: FxHashMap<EventId, Event<O>>,
    /// Events waiting to be broadcast.
    /// It contains events from all replicas, including the local one.
    /// Organized by replica index and then by sequence number for efficient range queries.
    outbox: FxHashMap<ReplicaIdx, BTreeMap<usize, Event<O>>>,
    /// The matrix clock tracks the latest known version of each replica, including the local one.
    matrix_clock: MatrixClock,
    /// Component-wise cut containing every event delivered by all replicas.
    last_stable_version: CausalFrontier,
    /// Local mapping between remote replica IDs and local replica indices, and resolver for translating between them.
    interner: SharedInterner,
    /// The indices of the columns that were updated in the last matrix clock update, used for efficient stable version computation.
    last_updated_columns: Vec<ReplicaIdx>,
    /// Events the admission gate refused to deliver, kept for a later retry.
    /// A suffix hold, by origin and then by sequence, out of the inbox and the
    /// outbox so that neither `pull` nor `snapshot` relays them.
    held: FxHashMap<ReplicaIdx, BTreeMap<usize, Event<O>>>,
    /// Operations the hold declined to buffer because it was full.
    dropped_holds: u64,
    /// Operations refused because their signature is refuted under this log.
    refuted_refusals: u64,
    /// The governance plane's answer, or the always-admit default.
    oracle: Box<dyn AdmissionOracle>,
    /// This replica's signing identity, or the default that signs nothing.
    authenticator: Box<dyn EventAuthenticator<O>>,
    /// The log signatures are bound to (hook H1); empty until an authenticator is set.
    log: String,
    /// The ids the unsigned bootstrap exemption covers: this replica's own id.
    bootstrap: BTreeSet<String>,
    /// This replica's model-plane causal frontier, as names. Empty with no authenticator.
    model_heads: FxHashMap<ReplicaIdx, (Seq, Hash)>,
    /// What made this log ready for its principal's first operation (DT.40).
    issue_witness: Option<IssueWitness>,
    /// Whether this log's bookkeeping came from a state transfer.
    adopted: bool,
    /// Whether a governance plane is installed: it switches the stale rule (H16).
    governed: bool,
}

/// The stable frontier in the plane's vocabulary: a principal's column by id,
/// zero for one this replica has never interned.
struct FoldedFrontier<'a> {
    frontier: &'a CausalFrontier,
    interner: &'a SharedInterner,
}

impl StableFrontier for FoldedFrontier<'_> {
    fn stable_seq(&self, id: &str) -> Seq {
        lock_interner(self.interner)
            .get(&ReplicaId::from(id))
            .map_or(0, |idx| self.frontier.seq_by_idx(idx))
    }
}

/// Everything the gate is allowed to see about an event.
fn request_of<O>(event: &Event<O>, bootstrap: bool) -> AdmissionRequest<'_> {
    AdmissionRequest::new(event.id(), event.gref(), event.predecessors())
        .with_authorship(event.authorship())
        .with_lamport(*event.lamport())
        .with_digest(event.digest())
        .from_bootstrap(bootstrap)
}

/// Whether an event's origin is in a bootstrap set, read through the event's
/// own resolver so that no lock on the member table is needed.
fn from_bootstrap<O>(event: &Event<O>, bootstrap: &BTreeSet<String>) -> bool {
    event
        .id()
        .resolver()
        .resolve(event.id().idx())
        .is_some_and(|id| bootstrap.contains(id.as_ref()))
}

/// Causal bookkeeping transferred alongside a log, using the donor's member indices.
/// Pending events arrive through the recipient's stream, rather than being delivered by adoption.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct StateSnapshot<O> {
    delivered: Version,
    rows: Vec<Version>,
    stable: CausalFrontier,
    outbox: Vec<Event<O>>,
    /// Which of the donor's rows are in its stability denominator, positionally
    /// against `resolver()`; an entry it does not reach reads as counted. A
    /// governed log's snapshot always carries it, as the statement a governed
    /// donor signs covers it (DT.20, H15); an ungoverned one carries none, so
    /// it stays off the wire and an ungoverned snapshot keeps its bytes.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    admitted: Vec<bool>,
}

impl<O> IsTcsb<O> for Tcsb<O>
where
    O: Clone + Debug,
{
    fn new(replica_idx: ReplicaIdx, interner: Interner) -> Self {
        Self::with_interner(replica_idx, interner.into_shared())
    }

    fn receive(&mut self, message: EventMessage<O>) {
        self.sync_members();
        // Attested before internalizing: a refuted operation is refused before
        // it interns its sender or touches the clock (H2).
        let attestation = self.authenticator.attest_for(&self.log, message.event());
        if self.refuse_refuted(attestation.authorship) {
            return;
        }
        let preimage = self
            .authenticator
            .capture_preimage_for(&self.log, message.event());
        let event = self
            .internalize_event(message)
            .with_authorship(attestation.authorship)
            .with_digest(attestation.digest)
            .with_attested_preimage(preimage);
        if self.is_valid(&event) {
            self.admit_or_hold(event);
        }
        self.drain_held();
    }

    fn receive_batch(&mut self, message: BatchMessage<O>) {
        self.sync_members();
        // The whole frame, before translation; one refuted member refuses that member alone.
        let attested = self
            .authenticator
            .attest_batch_for(&self.log, message.batch().events());
        let preimages: Vec<_> = message
            .batch()
            .events()
            .iter()
            .map(|event| self.authenticator.capture_preimage_for(&self.log, event))
            .collect();
        let batch = self.internalize_batch(message);
        for ((event, attestation), preimage) in
            batch.into_events().into_iter().zip(attested).zip(preimages)
        {
            if self.refuse_refuted(attestation.authorship) {
                continue;
            }
            let event = event
                .with_authorship(attestation.authorship)
                .with_digest(attestation.digest)
                .with_attested_preimage(preimage);
            if self.is_valid(&event) {
                self.admit_or_hold(event);
            }
        }
        self.drain_held();
    }

    /// No governance context: an empty gref, and the causal frontier as
    /// predecessors, which is empty on a replica with no authenticator.
    fn send(&mut self, op: O) -> EventMessage<O> {
        let predecessors = self.causal_frontier();
        self.send_in_context(op, Gref::empty(), predecessors)
    }

    fn next_causally_ready(&mut self) -> Option<Event<O>> {
        loop {
            let candidate = self
                .inbox
                .values()
                .find(|e| self.is_causally_ready(e))
                .cloned()?;
            // The gate is asked again at readiness (H4): governance can turn an
            // admitted operation into a held one while it waits in the inbox.
            if self.verdict(&candidate).is_hold() {
                self.hold(candidate);
                continue;
            }
            self.inbox.remove(candidate.id()).unwrap();
            self.advance_frontier(&candidate);
            self.matrix_clock
                .origin_version_mut()
                .join(candidate.version());
            self.last_updated_columns = self
                .matrix_clock
                .set_by_idx_incremental(candidate.id().idx(), candidate.version().clone());
            self.note_issue_witness(&candidate);
            return Some(candidate);
        }
    }

    fn is_stable(&mut self) -> Option<&CausalFrontier> {
        let lsv = self
            .matrix_clock
            .column_wise_min_incremental(&self.last_stable_version, &self.last_updated_columns);
        if lsv == self.last_stable_version {
            None
        } else {
            self.prune_outbox(&lsv);
            self.prune_held(&lsv);
            self.last_stable_version = lsv;
            self.oracle.note_stable(&FoldedFrontier {
                frontier: &self.last_stable_version,
                interner: &self.interner,
            });

            Some(&self.last_stable_version)
        }
    }

    /// # Complexity
    /// `O(n log n + k log k)` where `n` is the number of replicas and `k` is the number of events returned.
    fn pull(&mut self, since: SinceMessage) -> BatchMessage<O> {
        self.sync_members();
        let since = self.internalize_since(since);
        let mut events = Vec::new();

        // H9: a governed log walks its own outbox, as R (388715b) does, so the
        // batch (and the receiver's inbox) keeps R's order; ungoverned keeps P's.
        let ranges: Vec<(ReplicaIdx, Seq)> = if self.governed {
            self.outbox
                .keys()
                .map(|idx| (*idx, since.version().seq_by_idx(*idx)))
                .collect()
        } else {
            since.version().iter().collect()
        };
        for (replica_idx, req_seq) in ranges {
            // Skip events originating from the requesting replica itself
            if replica_idx == since.version().origin_idx() {
                continue;
            }

            if let Some(events_by_seq) = self.outbox.get(&replica_idx) {
                // Range query: get all events with sequence > req_seq; an
                // excluded bound, which a peer's `usize::MAX` cannot overflow.
                for (_, event) in events_by_seq.range((Bound::Excluded(req_seq), Bound::Unbounded))
                {
                    if !since.except().contains(event.id()) {
                        events.push(event.clone());
                    }
                }
            }
        }

        let batch = Batch::new(events, self.matrix_clock.origin_version().clone());
        BatchMessage::new(batch, self.matrix_clock.origin_version().resolver().clone())
    }

    fn since(&self) -> SinceMessage {
        #[allow(clippy::mutable_key_type)]
        let except: FxHashSet<EventId> = self
            .inbox
            .keys()
            .cloned()
            .chain(
                self.held
                    .values()
                    .flat_map(BTreeMap::values)
                    .map(|event| event.id().clone()),
            )
            .collect();
        let version = self.matrix_clock.origin_version().clone();
        let since = Since::new(version, except);
        SinceMessage::new(since, self.matrix_clock.origin_version().resolver().clone())
    }

    fn members(&self) -> Vec<ReplicaId> {
        self.matrix_clock.origin_version().resolver().into_vec()
    }

    fn members_len(&self) -> usize {
        self.matrix_clock.origin_version().resolver().len()
    }
}

impl<O> Tcsb<O>
where
    O: Debug + Clone,
{
    pub fn snapshot(&self) -> StateSnapshot<O> {
        let members = self.matrix_clock.origin_version().resolver().len();
        StateSnapshot {
            admitted: (0..members)
                .filter(|_| self.governed)
                .map(|idx| self.matrix_clock.is_admitted(ReplicaIdx(idx)))
                .collect(),
            delivered: self.matrix_clock.origin_version().clone(),
            rows: (0..self.matrix_clock.origin_version().resolver().len())
                .map(|idx| {
                    self.matrix_clock
                        .version_by_idx(ReplicaIdx(idx))
                        .cloned()
                        .unwrap_or_else(|| {
                            Version::new(
                                ReplicaIdx(idx),
                                self.matrix_clock.origin_version().resolver().clone(),
                            )
                        })
                })
                .collect(),
            stable: self.last_stable_version.clone(),
            outbox: self
                .outbox
                .values()
                .flat_map(|row| row.values().cloned())
                .collect(),
        }
    }

    pub(crate) fn adopt(&mut self, snapshot: StateSnapshot<O>, id: &ReplicaId) -> Version {
        let own = self.matrix_clock.origin_version();
        assert_eq!(
            own.seq_by_idx(own.origin_idx()),
            0,
            "a replica that has sent events cannot adopt a snapshot: its history would be lost"
        );
        // Refuse before the shared member table changes.
        if let Err(member) = snapshot.validate_members() {
            panic!("an inconsistent snapshot: {member} is not in its member table");
        }
        // Keep donor indices so IDs embedded in the log remain meaningful.
        let mut interner = Interner::new();
        for member in snapshot.delivered.resolver().into_vec() {
            interner.intern(&member);
        }
        for member in self.members() {
            interner.intern(&member);
        }
        interner.intern(id);
        {
            let mut table = lock_interner(&self.interner);
            if table.resolver().agrees_with(&interner.resolver()) {
                for member in interner.resolver().into_vec() {
                    table.intern(&member);
                }
            } else {
                *table = interner;
            }
        }
        let idx = lock_interner(&self.interner).get(id).unwrap();
        let mut adopted = Self::with_interner(idx, self.interner.clone());
        let resolver = lock_interner(&adopted.interner).resolver().clone();
        let donor = snapshot.delivered.rebind(&resolver);
        for row in snapshot.rows {
            let row = row.rebind(&resolver);
            adopted.matrix_clock.set_by_idx(row.origin_idx(), row);
        }
        let mut local = Version::new(idx, resolver.clone());
        for (column, seq) in donor.iter() {
            local.set_by_idx(column, seq);
        }
        adopted.matrix_clock.set_by_idx(idx, local);
        adopted.last_stable_version = snapshot.stable;
        adopted.last_stable_version.rebind(&resolver);
        for event in snapshot.outbox {
            let mut event_id = event.id().clone();
            event_id.rebind(&resolver);
            let version = event.version().rebind(&resolver);
            // The writer's declaration and signature stay on the event (H10).
            let event = Event::governed(
                event_id,
                *event.lamport(),
                event.op().clone(),
                version,
                event.gref().clone(),
                event.predecessors().to_vec(),
            )
            .with_signature(event.signature().copied());
            adopted
                .outbox
                .entry(event.id().idx())
                .or_default()
                .insert(event.id().seq(), event);
        }
        // The gate, the signing identity and the counters outlive the
        // bookkeeping they govern; the hold, the heads and the witness do not.
        adopted.oracle = std::mem::take(&mut self.oracle);
        adopted.governed = self.governed;
        adopted.authenticator = std::mem::take(&mut self.authenticator);
        adopted.log = std::mem::take(&mut self.log);
        adopted.refuted_refusals = self.refuted_refusals;
        adopted.dropped_holds = self.dropped_holds;
        adopted.adopted = true;
        *self = adopted;
        self.seat_denominators();
        self.materialize_pending();
        donor
    }

    /// Issue an operation under a declared governance cut, signed when this
    /// replica has an authenticator (hooks H7 and H8).
    pub fn send_in_context(
        &mut self,
        op: O,
        gref: Gref,
        predecessors: Vec<Hash>,
    ) -> EventMessage<O> {
        // DT.40: every issue route asks `issue_refusal` first.
        debug_assert!(
            self.issue_refusal().is_none(),
            "an unready log issued an operation"
        );
        self.sync_members();
        let seq = self.matrix_clock.origin_version_mut().increment();
        let version = self.matrix_clock.origin_version();
        let lamport = Lamport::from(version);
        let resolver = self.matrix_clock.origin_version().resolver().clone();
        let event_id = EventId::new(self.replica_idx, seq, resolver.clone());
        let event = Event::governed(event_id, lamport, op, version.clone(), gref, predecessors);
        let signature = self.authenticator.sign_for(&self.log, &event);
        let digest = self.authenticator.digest_for(&self.log, &event);
        let preimage = self.authenticator.capture_preimage_for(&self.log, &event);
        let authorship = if signature.is_some() {
            Authorship::Proven
        } else {
            Authorship::Unproven
        };
        let event = event
            .with_signature(signature)
            .with_authorship(authorship)
            .with_digest(digest)
            .with_attested_preimage(preimage);
        // The new operation dominates everything delivered here.
        if let Some(digest) = digest {
            self.model_heads.clear();
            self.model_heads
                .insert(event.id().idx(), (event.id().seq(), digest));
        }
        self.outbox
            .entry(event.id().idx())
            .or_default()
            .insert(event.id().seq(), event.clone());
        EventMessage::new(event, resolver)
    }

    /// The names a new local operation declares as predecessors, sorted.
    /// Empty on a replica with no authenticator.
    pub fn causal_frontier(&self) -> Vec<Hash> {
        let mut heads: Vec<Hash> = self.model_heads.values().map(|(_, hash)| *hash).collect();
        heads.sort_unstable();
        heads
    }

    /// Re-examine every held operation, releasing, in order, the ones the
    /// gate now admits.
    pub fn drain_held(&mut self) {
        let oracle = &self.oracle;
        let bootstrap = &self.bootstrap;
        let mut released: Vec<Event<O>> = Vec::new();
        for by_seq in self.held.values_mut() {
            // Ascending, stopping at the first operation still held: a hold is a suffix.
            while let Some((&seq, event)) = by_seq.first_key_value() {
                if oracle
                    .verdict(&request_of(event, from_bootstrap(event, bootstrap)))
                    .is_hold()
                {
                    break;
                }
                match by_seq.remove(&seq) {
                    Some(event) => released.push(event),
                    None => break,
                }
            }
        }
        self.held.retain(|_, by_seq| !by_seq.is_empty());
        for event in released {
            self.inbox.insert(event.id().clone(), event.clone());
            self.outbox
                .entry(event.id().idx())
                .or_default()
                .insert(event.id().seq(), event);
        }
    }

    /// Re-ask the gate which rows belong in the stability denominator, after
    /// giving every principal the plane names a counted row (DT.40, R1m).
    pub fn refresh_denominator(&mut self) {
        let grown = self.materialize_pending();
        let moved: Vec<(ReplicaIdx, Denominator)> = (0..self.members_len())
            .map(ReplicaIdx)
            .filter(|idx| self.matrix_clock.version_by_idx(*idx).is_some())
            .filter_map(|idx| {
                match (
                    self.matrix_clock.is_admitted(idx),
                    self.denominator_for(idx),
                ) {
                    (false, Denominator::Counted) => Some((idx, Denominator::Counted)),
                    // Demotion only for a principal the plane has decided about.
                    (true, Denominator::Masked) if self.is_governed(idx) => {
                        Some((idx, Denominator::Masked))
                    }
                    _ => None,
                }
            })
            .collect();
        if moved.is_empty() && !grown {
            return;
        }
        for (idx, denominator) in moved {
            self.matrix_clock.set_denominator(idx, denominator);
        }
        self.rescan_all_columns();
    }

    /// Install the governance plane's answer in place of the always-admit
    /// default; the rows take their denominators from it at once.
    pub fn set_oracle(&mut self, oracle: Box<dyn AdmissionOracle>) {
        self.oracle = oracle;
        self.governed = true;
        self.seat_denominators();
        self.materialize_pending();
    }

    /// Install this replica's signing identity, bound to the log `log` (H1).
    pub fn set_authenticator(
        &mut self,
        authenticator: Box<dyn EventAuthenticator<O>>,
        log: String,
    ) {
        self.authenticator = authenticator;
        self.log = log;
    }

    /// Why this log may not issue its principal's next operation, if it may not (DT.40).
    pub fn issue_refusal(&self) -> Option<IssueRefused> {
        if self.issue_witness.is_some() || self.has_issued() {
            return None;
        }
        let own = self.own_id()?;
        self.oracle
            .issue_witness_required(own.as_ref())
            .then_some(IssueRefused::NotSynchronized)
    }

    /// What made this log ready to issue, if a witness was needed and found.
    pub fn issue_witness(&self) -> Option<&IssueWitness> {
        self.issue_witness.as_ref()
    }

    /// Accept a verified state transfer as this log's issue witness (DT.40);
    /// whether the transfer now witnesses readiness.
    pub fn accept_transfer_witness(&mut self, donor: &str, heads: &Gref) -> bool {
        if self.issue_witness.is_some() {
            return true;
        }
        if !self.adopted || self.has_issued() {
            return false;
        }
        let Some(own) = self.own_id() else {
            return false;
        };
        let accepted = donor != own.as_ref()
            && self.oracle.admits_principal(donor)
            && self.oracle.counts_at(heads, own.as_ref());
        if accepted {
            self.issue_witness = Some(IssueWitness::Transfer {
                donor: donor.to_string(),
                heads: heads.clone(),
            });
        }
        accepted
    }

    /// For each replica with at least one delivered event, its id and the
    /// number delivered, from this replica's own row. Unordered.
    pub fn delivered_frontier(&self) -> Vec<(String, Seq)> {
        let version = self.matrix_clock.origin_version();
        let resolver = version.resolver();
        version
            .iter()
            .filter(|(_, seq)| *seq > 0)
            .filter_map(|(idx, seq)| resolver.resolve(idx).map(|id| (id.to_string(), seq)))
            .collect()
    }

    /// Operations refused because their signature is refuted under this log.
    pub fn refuted_refusals(&self) -> u64 {
        self.refuted_refusals
    }

    /// How many of `snapshot`'s suffix events carry a signature refuted under
    /// this log, checked before anything is installed.
    pub fn refuted_in_suffix(&self, snapshot: &StateSnapshot<O>) -> usize {
        self.authenticator
            .attest_batch_for(&self.log, &snapshot.outbox)
            .iter()
            .filter(|attestation| attestation.authorship.is_refuted())
            .count()
    }

    /// How many operations the gate holds, per origin id, ascending; origins
    /// holding none are left out.
    pub fn held_by_origin(&self) -> Vec<(String, usize)> {
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        for event in self.held.values().flat_map(BTreeMap::values) {
            *counts
                .entry(event.id().origin_id().to_string())
                .or_default() += 1;
        }
        counts.into_iter().collect()
    }

    fn own_id(&self) -> Option<&ReplicaId> {
        self.matrix_clock
            .origin_version()
            .resolver()
            .resolve(self.replica_idx)
    }

    /// `true` when an arriving operation's signature is refuted, counted.
    fn refuse_refuted(&mut self, authorship: Authorship) -> bool {
        if !authorship.is_refuted() {
            return false;
        }
        self.refuted_refusals = self.refuted_refusals.saturating_add(1);
        true
    }

    /// Whether a principal's row is in the stability denominator: this
    /// replica's own always, a bootstrap member the plane has not decided
    /// about, and anybody the plane counts.
    fn denominator_for(&self, idx: ReplicaIdx) -> Denominator {
        if idx == self.replica_idx {
            return Denominator::Counted;
        }
        match self.matrix_clock.origin_version().resolver().resolve(idx) {
            Some(id)
                if self.bootstrap.contains(id.as_ref())
                    && !self.oracle.governs_principal(id.as_ref()) =>
            {
                Denominator::Counted
            }
            Some(id) if !self.oracle.counts_principal(id.as_ref()) => Denominator::Masked,
            _ => Denominator::Counted,
        }
    }

    fn is_governed(&self, idx: ReplicaIdx) -> bool {
        self.matrix_clock
            .origin_version()
            .resolver()
            .resolve(idx)
            .is_some_and(|id| self.oracle.governs_principal(id.as_ref()))
    }

    /// Set every row's denominator to what the plane says now.
    fn seat_denominators(&mut self) {
        let rows: Vec<(ReplicaIdx, Denominator)> = (0..self.members_len())
            .map(ReplicaIdx)
            .filter(|idx| self.matrix_clock.version_by_idx(*idx).is_some())
            .map(|idx| (idx, self.denominator_for(idx)))
            .collect();
        let mut changed = false;
        for (idx, denominator) in rows {
            if self.matrix_clock.is_admitted(idx) != denominator.is_counted() {
                self.matrix_clock.set_denominator(idx, denominator);
                changed = true;
            }
        }
        if changed {
            self.rescan_all_columns();
        }
    }

    /// Give every principal the plane names a counted row (DT.40, R1m),
    /// reporting whether anything changed. Nothing under the default.
    fn materialize_pending(&mut self) -> bool {
        let named = self.oracle.pending_principals();
        if named.is_empty() {
            return false;
        }
        let (indices, len) = {
            let mut table = lock_interner(&self.interner);
            let indices: Vec<ReplicaIdx> = named
                .iter()
                .map(|id| table.intern(&ReplicaId::from(id.as_str())).0)
                .collect();
            (indices, table.resolver().len())
        };
        // Rows are dense, so the missing ones are a suffix.
        let mut changed = self
            .matrix_clock
            .version_by_idx(ReplicaIdx(len - 1))
            .is_none();
        self.sync_members();
        for idx in indices {
            if !self.matrix_clock.is_admitted(idx) {
                self.matrix_clock.set_denominator(idx, Denominator::Counted);
                changed = true;
            }
        }
        if changed {
            self.rescan_all_columns();
        }
        changed
    }

    /// Have the next stability check revisit every column.
    fn rescan_all_columns(&mut self) {
        self.last_updated_columns = (0..self.members_len())
            .map(ReplicaIdx)
            .filter(|idx| self.matrix_clock.version_by_idx(*idx).is_some())
            .collect();
    }

    fn has_issued(&self) -> bool {
        self.matrix_clock
            .origin_version()
            .seq_by_idx(self.replica_idx)
            > 0
    }

    /// Record `event` as this log's issue witness if it is one (DT.40).
    fn note_issue_witness(&mut self, event: &Event<O>) {
        if self.issue_witness.is_some()
            || self.has_issued()
            || !matches!(event.authorship(), Authorship::Proven)
        {
            return;
        }
        let origin = event.id().idx();
        if origin == self.replica_idx || !self.matrix_clock.is_admitted(origin) {
            return;
        }
        let resolver = self.matrix_clock.origin_version().resolver();
        let (Some(own), Some(author)) =
            (resolver.resolve(self.replica_idx), resolver.resolve(origin))
        else {
            return;
        };
        if !self.oracle.issue_witness_required(own.as_ref())
            || !self.oracle.admits_principal(author.as_ref())
            || !self.oracle.counts_at(event.gref(), own.as_ref())
        {
            return;
        }
        self.issue_witness = Some(IssueWitness::Marker {
            origin: author.to_string(),
            seq: event.id().seq(),
            digest: event.digest(),
        });
    }

    fn verdict(&self, event: &Event<O>) -> Admission {
        self.oracle
            .verdict(&request_of(event, from_bootstrap(event, &self.bootstrap)))
    }

    /// Everything a delivered event's version covers stops being a head, and
    /// it becomes one. An event with no digest is not a name.
    fn advance_frontier(&mut self, event: &Event<O>) {
        let Some(digest) = event.digest() else {
            return;
        };
        let version = event.version();
        self.model_heads
            .retain(|idx, (seq, _)| version.seq_by_idx(*idx) < *seq);
        self.model_heads
            .insert(event.id().idx(), (event.id().seq(), digest));
    }

    /// Put an arriving event where the gate says it belongs (H3): the inbox
    /// and the outbox, or the hold, which overrides the gate for an event
    /// above something already held from the same origin.
    fn admit_or_hold(&mut self, event: Event<O>) {
        self.oracle
            .witness(&request_of(&event, from_bootstrap(&event, &self.bootstrap)));
        let above_a_hold = self
            .held
            .get(&event.id().idx())
            .and_then(BTreeMap::first_key_value)
            .is_some_and(|(seq, _)| *seq < event.id().seq());
        if above_a_hold || self.verdict(&event).is_hold() {
            self.hold(event);
            return;
        }
        self.inbox.insert(event.id().clone(), event.clone());
        self.outbox
            .entry(event.id().idx())
            .or_default()
            .insert(event.id().seq(), event);
    }

    /// Move an operation, and everything later from its origin, out of the
    /// delivery path and into the hold, so a peer syncing through this one is
    /// never handed a gap.
    fn hold(&mut self, event: Event<O>) {
        let idx = event.id().idx();
        let from_seq = event.id().seq();

        let mut suffix: BTreeMap<usize, Event<O>> = BTreeMap::new();
        if let Some(by_seq) = self.outbox.get_mut(&idx) {
            suffix = by_seq.split_off(&from_seq);
            suffix.remove(&from_seq);
        }
        self.outbox.retain(|_, by_seq| !by_seq.is_empty());

        for pending in self.inbox.values() {
            if pending.id().idx() == idx && pending.id().seq() > from_seq {
                suffix
                    .entry(pending.id().seq())
                    .or_insert_with(|| pending.clone());
            }
        }
        self.inbox
            .retain(|id, _| id.idx() != idx || id.seq() < from_seq);

        let held = self.held.entry(idx).or_default();
        held.insert(from_seq, event);
        held.extend(suffix);
        self.trim_hold(idx);
    }

    /// Remove held events the stable frontier has passed.
    fn prune_held(&mut self, lsv: &CausalFrontier) {
        for (idx, by_seq) in self.held.iter_mut() {
            let lsv_seq = lsv.seq_by_idx(*idx);
            by_seq.retain(|seq, _| *seq > lsv_seq);
        }
        self.held.retain(|_, by_seq| !by_seq.is_empty());
    }

    /// Trim one origin's hold to what the bounds allow, from the top.
    fn trim_hold(&mut self, idx: ReplicaIdx) {
        let elsewhere: usize = self
            .held
            .iter()
            .filter(|(other, _)| **other != idx)
            .map(|(_, by_seq)| by_seq.len())
            .sum();
        let budget = MAX_HELD_PER_ORIGIN.min(MAX_HELD.saturating_sub(elsewhere));
        let Some(by_seq) = self.held.get_mut(&idx) else {
            return;
        };
        while by_seq.len() > budget && by_seq.pop_last().is_some() {
            self.dropped_holds = self.dropped_holds.saturating_add(1);
        }
        if by_seq.is_empty() {
            self.held.remove(&idx);
        }
    }

    fn is_valid(&self, event: &Event<O>) -> bool {
        // TODO: reject events from unknown replicas (?)

        // The event should not come from the local replica. In a gossip network
        // the same event can loop back via other peers, so it is dropped
        // silently (Cam's ruling, H14).
        if event.id().idx() == self.replica_idx {
            return false;
        }

        // The event should not be a duplicate, i.e. an event already received
        if self.is_duplicate(event) {
            return false;
        }

        // The event should not be stale, i.e. an event that is not greater than the last stable version
        if self.is_stale(event) {
            return false;
        }

        true
    }

    /// Check that an event is causally ready to be delivered.
    /// It checks that all the event's dependencies have already been delivered.
    /// # Complexity
    /// `O(n)`
    fn is_causally_ready(&self, event: &Event<O>) -> bool {
        let version = self.matrix_clock.origin_version();
        let event_version = event.version();

        for (idx, event_seq) in event_version.iter() {
            let local_seq = version.seq_by_idx(idx);
            if idx == event.id().idx() {
                if local_seq + 1 != event_seq {
                    return false;
                }
            } else if local_seq < event_seq {
                return false;
            }
        }

        true
    }

    fn is_duplicate(&self, event: &Event<O>) -> bool {
        let version = self.matrix_clock.version_by_idx(event.id().idx()).unwrap();
        event.id().seq() <= version.origin_seq()
    }

    /// Return `true` if the event is not greater than the last stable version
    /// i.e., if the sending replica needs a state transfer.
    fn is_stale(&self, event: &Event<O>) -> bool {
        // H16 (Cam, 2026-11-24): a log with a plane takes R's (388715b) rule,
        // `Version::partial_cmp` against a frontier whose origin is this
        // replica: the event's own column and this replica's column decide.
        if self.governed {
            let own = self.replica_idx;
            return self.last_stable_version.contains(event.id())
                || event.version().seq_by_idx(own) < self.last_stable_version.seq_by_idx(own);
        }
        self.last_stable_version.contains(event.id())
            || !event.version().includes_frontier(&self.last_stable_version)
    }

    /// Remove events from the outbox that have been delivered by every replica.
    fn prune_outbox(&mut self, lsv: &CausalFrontier) {
        // For each replica, retain only events with sequence greater than the replica's last stable seq
        for (replica_idx, events_by_seq) in self.outbox.iter_mut() {
            let lsv_seq = lsv.seq_by_idx(*replica_idx);
            events_by_seq.retain(|seq, _| *seq > lsv_seq);
        }
        // Remove empty replica entries
        self.outbox
            .retain(|_, events_by_seq| !events_by_seq.is_empty());
    }

    /// Internalize an event by mapping its replica IDs to local indices.
    /// If a replica ID is unknown, it is added to the interner and the matrix clock.
    fn internalize_event(&mut self, message: EventMessage<O>) -> Event<O> {
        let event = message.event();

        let (from, version) =
            self.internalize(event.version(), event.id().origin_id(), message.resolver());

        let op = event.op().clone();

        let event_id = EventId::new(
            from,
            event.id().seq(),
            self.matrix_clock.origin_version().resolver().clone(),
        );

        // The writer's gref, predecessors and signature cross unchanged (H7).
        Event::governed(
            event_id,
            *event.lamport(),
            op,
            version,
            event.gref().clone(),
            event.predecessors().to_vec(),
        )
        .with_signature(event.signature().copied())
    }

    fn internalize_since(&mut self, message: SinceMessage) -> Since {
        let since = message.since();

        let (from, version) = self.internalize(
            since.version(),
            since.version().origin_id(),
            message.resolver(),
        );

        #[allow(clippy::mutable_key_type)]
        let except: FxHashSet<EventId> = since
            .except()
            .iter()
            .map(|e_id| {
                let idx = lock_interner(&self.interner).translate(from, e_id.idx());
                EventId::new(
                    idx,
                    e_id.seq(),
                    self.matrix_clock.origin_version().resolver().clone(),
                )
            })
            .collect();

        Since::new(version, except)
    }

    /// Internalize a batch of events by mapping their replica IDs to local indices.
    fn internalize_batch(&mut self, message: BatchMessage<O>) -> Batch<O> {
        let (batch, resolver) = message.into_parts();

        let (from, version) = self.internalize(batch.version(), batch.origin_id(), &resolver);

        let mut events = Vec::with_capacity(batch.events().len());
        // For each event, translate its event ID and version to our local indices
        for event in batch.into_events() {
            // Event origin idx in our mapping
            let event_origin_idx = lock_interner(&self.interner).translate(from, event.id().idx());
            let event_id = EventId::new(
                event_origin_idx,
                event.id().seq(),
                self.matrix_clock.origin_version().resolver().clone(),
            );
            let version = self.internalize_version_from(event_origin_idx, from, event.version());
            let op = event.op().clone();
            let e = Event::governed(
                event_id,
                *event.lamport(),
                op,
                version,
                event.gref().clone(),
                event.predecessors().to_vec(),
            )
            .with_signature(event.signature().copied());
            events.push(e);
        }

        Batch::new(events, version)
    }

    fn internalize(
        &mut self,
        foreign_version: &Version,
        origin_id: &ReplicaId,
        foreign_resolver: &Resolver,
    ) -> (ReplicaIdx, Version) {
        let from = {
            let mut table = lock_interner(&self.interner);
            let (from, _) = table.intern(origin_id);
            table.update_translation(from, foreign_resolver);
            from
        };
        self.sync_members();

        let version = self.internalize_version(from, foreign_version);

        (from, version)
    }

    fn internalize_version(&self, from: ReplicaIdx, foreign_version: &Version) -> Version {
        self.internalize_version_from(from, from, foreign_version)
    }

    fn internalize_version_from(
        &self,
        origin_idx: ReplicaIdx,
        translation_from: ReplicaIdx,
        foreign_version: &Version,
    ) -> Version {
        // Rebuild the batch version with local indices
        let mut version = Version::new(
            origin_idx,
            self.matrix_clock.origin_version().resolver().clone(),
        );

        for (remote_idx, seq) in foreign_version.iter() {
            let idx = lock_interner(&self.interner).translate(translation_from, remote_idx);
            version.set_by_idx(idx, seq);
        }

        version
    }
}

#[cfg(feature = "serde")]
impl<'de, O: serde::Deserialize<'de>> serde::Deserialize<'de> for StateSnapshot<O> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        struct Stored<O> {
            delivered: Version,
            rows: Vec<Version>,
            stable: CausalFrontier,
            outbox: Vec<Event<O>>,
            #[serde(default)]
            admitted: Vec<bool>,
        }
        let Stored {
            delivered,
            rows,
            stable,
            outbox,
            admitted,
        } = Stored::deserialize(deserializer)?;
        let snapshot = Self {
            delivered,
            rows,
            stable,
            outbox,
            admitted,
        };
        snapshot.check().map_err(serde::de::Error::custom)?;
        Ok(snapshot)
    }
}

#[cfg(feature = "serde")]
impl<O> StateSnapshot<O> {
    /// Every index fits the member table it is read through (NW.31k's check,
    /// on our per-part tables), and the rows and outbox agree with that table.
    /// A part whose origin the table lacks is left to `validate_members`, which
    /// names the member (EC.03c refuses it in the node). Members are not checked
    /// here: a caller runs `validate_members` and decodes the log under
    /// `resolver().with_members` before adopting.
    fn check(&self) -> Result<(), String> {
        let table = self.delivered.resolver();
        let fits = |v: &Version| {
            v.origin_idx().0 < v.resolver().len() && v.iter().count() <= v.resolver().len()
        };
        // The rows and outbox agreement yields to a named outsider (precedence:
        // M before S); an index past its own list is refused whatever the members.
        let members_ok = self.validate_members().is_ok();
        let rows_bad = self.rows.iter().enumerate().any(|(i, row)| {
            !fits(row)
                || (members_ok
                    && table.get(row.origin_id()).is_some()
                    && (row.origin_idx().0 != i
                        || table.resolve(ReplicaIdx(i)) != Some(row.origin_id())))
        });
        let bad = if !fits(&self.delivered) {
            Some("its delivered version")
        } else if rows_bad || (members_ok && self.rows.len() != table.len()) {
            Some("its matrix clock")
        } else if self.stable.iter().count() > self.stable.resolver().len() {
            Some("its stable frontier")
        } else if self.outbox.iter().any(|e| {
            e.id().idx().0 >= e.id().resolver().len()
                || !fits(e.version())
                || (members_ok
                    && table.get(e.id().origin_id()).is_some()
                    && table.get(e.version().origin_id()).is_some()
                    && e.version().origin_id() != e.id().origin_id())
        }) {
            Some("its outbox")
        } else {
            None
        };
        bad.map_or(Ok(()), |part| {
            Err(format!(
                "an inconsistent snapshot: {part} does not fit its members"
            ))
        })
    }
}

#[cfg(feature = "test_utils")]
impl<O> Tcsb<O>
where
    O: Debug + Clone,
{
    pub const fn matrix_clock(&self) -> &MatrixClock {
        &self.matrix_clock
    }

    pub const fn last_stable_version(&self) -> &CausalFrontier {
        &self.last_stable_version
    }

    /// The number of causally stable events is the number of events that have been delivered and are causally stable.
    /// It is the sum of the components of the LSV.
    pub fn causally_stable_events_count(&self) -> usize {
        self.last_stable_version.sum()
    }

    pub fn inbox<'a>(&'a self) -> impl Iterator<Item = &'a Event<O>>
    where
        Self: 'a,
    {
        self.inbox.values()
    }

    pub fn inbox_len(&self) -> usize {
        self.inbox.len()
    }

    pub fn outbox<'a>(&'a self) -> impl Iterator<Item = &'a Event<O>>
    where
        Self: 'a,
    {
        self.outbox
            .values()
            .flat_map(|events_by_seq| events_by_seq.values())
    }

    pub fn outbox_len(&self) -> usize {
        self.outbox
            .values()
            .map(|events_by_seq| events_by_seq.len())
            .sum()
    }

    pub fn interner(&self) -> std::sync::MutexGuard<'_, Interner> {
        lock_interner(&self.interner)
    }

    /// The operations the admission gate is holding back.
    pub fn held<'a>(&'a self) -> impl Iterator<Item = &'a Event<O>>
    where
        Self: 'a,
    {
        self.held.values().flat_map(BTreeMap::values)
    }

    pub fn held_len(&self) -> usize {
        self.held.values().map(BTreeMap::len).sum()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StabilitySnapshot {
    /// Per-replica stable sequence number, keyed by replica id. Everything at
    /// or below it has been delivered by *every* counted replica, so it can be
    /// compacted out of the PO-Log. A masked row is left out, so the report
    /// and the frontier describe the same member set.
    pub stable_version: Vec<(String, usize)>,
    /// `stable_version` summed: the length of the causally stable prefix. This
    /// is the number that stops advancing when a member goes silent.
    pub stable_prefix: usize,
    /// Operations this replica has delivered locally, stable or not.
    pub delivered: usize,
    /// Replicas in this replica's stability denominator: the counted rows.
    /// Under the always-admit default, every replica it has heard of.
    pub known_replicas: usize,
    /// Events received but not yet causally deliverable.
    pub pending: usize,
    /// Events the admission gate holds, governance lag apart from `pending`.
    pub held: usize,
    /// Operations the hold declined to buffer because it was full.
    pub dropped_holds: u64,
    /// Events retained for replay because they are not yet stable everywhere.
    ///
    /// The outbox is pruned only when the stable version advances
    /// (`prune_outbox`), so this is the quantity that grows without bound while
    /// one member is silent. It is the closest directly observable proxy for
    /// PO-Log growth: the composite log types generated by Arachne do not
    /// expose their unstable length through `IsLog`, and both are compacted by
    /// the same stable version.
    pub retained: usize,
}

impl<O: Clone + Debug> Tcsb<O> {
    pub fn with_interner(replica_idx: ReplicaIdx, interner: SharedInterner) -> Self {
        let resolver = lock_interner(&interner).resolver().clone();
        // The unsigned bootstrap exemption covers this replica's own id alone.
        let bootstrap = resolver
            .resolve(replica_idx)
            .map(|id| id.to_string())
            .into_iter()
            .collect();
        Self {
            replica_idx,
            inbox: FxHashMap::default(),
            outbox: FxHashMap::default(),
            matrix_clock: MatrixClock::new(replica_idx, resolver.clone()),
            last_stable_version: CausalFrontier::new(resolver),
            last_updated_columns: Vec::new(),
            held: FxHashMap::default(),
            dropped_holds: 0,
            refuted_refusals: 0,
            // Always-admit and sign-nothing until a plane and a key are installed.
            oracle: Box::default(),
            authenticator: Box::default(),
            log: String::new(),
            bootstrap,
            model_heads: FxHashMap::default(),
            issue_witness: None,
            adopted: false,
            governed: false,
            interner,
        }
    }

    fn sync_members(&mut self) {
        let resolver = lock_interner(&self.interner).resolver().clone();
        if *self.matrix_clock.origin_version().resolver() != resolver {
            assert!(
                self.inbox.is_empty()
                    && self.outbox.is_empty()
                    && self.matrix_clock.origin_version().sum() == 0,
                "cannot reorder a member table with history"
            );
            let id = self.matrix_clock.origin_version().origin_id();
            self.replica_idx = resolver.get(id).expect("hosted member");
            self.matrix_clock = MatrixClock::new(self.replica_idx, resolver.clone());
            self.last_stable_version = CausalFrontier::new(resolver.clone());
            // A re-seated clock takes its denominators from the plane (H6).
            self.seat_denominators();
            self.materialize_pending();
        }
        for idx in 0..resolver.len() {
            if self.matrix_clock.version_by_idx(ReplicaIdx(idx)).is_none() {
                let denominator = self.denominator_for(ReplicaIdx(idx));
                self.matrix_clock
                    .add_replica_with(ReplicaIdx(idx), denominator);
            }
        }
    }

    pub fn shared_interner(&self) -> &SharedInterner {
        &self.interner
    }

    pub fn stability(&self) -> StabilitySnapshot {
        let resolver = lock_interner(&self.interner).resolver().clone();
        let stable_version: Vec<_> = resolver
            .into_vec()
            .into_iter()
            .enumerate()
            .filter(|(idx, _)| self.matrix_clock.is_admitted(ReplicaIdx(*idx)))
            .map(|(idx, id)| (id.0, self.last_stable_version.seq_by_idx(ReplicaIdx(idx))))
            .collect();
        StabilitySnapshot {
            stable_prefix: stable_version.iter().map(|(_, seq)| seq).sum(),
            known_replicas: stable_version.len(),
            stable_version,
            delivered: self.matrix_clock.origin_version().sum(),
            pending: self.inbox.len(),
            held: self.held.values().map(BTreeMap::len).sum(),
            dropped_holds: self.dropped_holds,
            retained: self.outbox.values().map(BTreeMap::len).sum(),
        }
    }

    pub fn has_history_for(&self, id: &str) -> bool {
        lock_interner(&self.interner)
            .get(&id.into())
            .is_some_and(|idx| self.matrix_clock.origin_version().seq_by_idx(idx) > 0)
    }
}

impl<O> StateSnapshot<O> {
    pub fn resolver(&self) -> &Resolver {
        self.delivered.resolver()
    }

    /// The donor's delivered version: its own row of the matrix clock.
    pub fn delivered(&self) -> &Version {
        &self.delivered
    }

    /// The donor's stable frontier.
    pub fn stable(&self) -> &CausalFrontier {
        &self.stable
    }

    /// The donor's outbox: the events above its stable frontier.
    pub fn outbox(&self) -> &[Event<O>] {
        &self.outbox
    }

    /// The donor's admitted mask, positionally against [`Self::resolver`];
    /// an entry it does not reach reads as counted.
    pub fn admitted(&self) -> &[bool] {
        &self.admitted
    }

    pub fn validate_members(&self) -> Result<(), ReplicaId> {
        let table = self.resolver();
        let check = |resolver: &Resolver| {
            for member in resolver.into_vec() {
                if table.get(&member).is_none() {
                    return Err(member);
                }
            }
            Ok(())
        };
        for row in &self.rows {
            check(row.resolver())?;
        }
        check(self.stable.resolver())?;
        for event in &self.outbox {
            check(event.id().resolver())?;
            check(event.version().resolver())?;
        }
        Ok(())
    }
}
