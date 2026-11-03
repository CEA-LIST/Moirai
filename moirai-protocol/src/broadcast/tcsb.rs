use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    fmt::{Debug, Formatter},
    ops::Bound,
};

#[cfg(feature = "test_utils")]
use deepsize::DeepSizeOf;
#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

#[cfg(feature = "serde")]
use crate::governance::signature::EventSignature;
use crate::replica::ReplicaIdOwned;
use crate::{
    broadcast::{
        batch::Batch,
        internalizer::{Interner, Resolver, SharedInterner, lock_interner},
        message::{BatchMessage, EventMessage, SinceMessage},
        since::Since,
    },
    clock::{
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
    log_id::LogId,
    replica::{ReplicaId, ReplicaIdx},
    utils::hashmap::{HashMap, HashSet},
};

/// The most operations one origin's hold will keep at once (ported from
/// `eab1c73`).
///
/// A hold is the gate's answer to an operation it may not deliver yet, and
/// the operations it refuses come from a peer that chooses how many to send,
/// so the buffer needs a bound. It drops the newest and keeps the oldest: a
/// hold is a suffix hold, released from the bottom, and the frontier cannot
/// pass an operation this replica has not delivered, so a dropped entry is
/// still in every peer's outbox and is fetched again by the next sync.
pub const MAX_HELD_PER_ORIGIN: usize = 1024;

/// The most operations the whole hold will keep at once, across every origin
/// (ported from `eab1c73`). See [`MAX_HELD_PER_ORIGIN`].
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
///
/// Kept so that an acceptance test, and an operator, can see which event or
/// transfer the readiness rests on.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
pub enum IssueWitness {
    /// A delivered, authenticated operation of a counted writer of this log
    /// whose declared governance cut counts this principal.
    Marker {
        /// The writer of the marker.
        origin: ReplicaIdOwned,
        /// Its sequence number in this log.
        seq: Seq,
        /// Its name, when this replica can compute one.
        digest: Option<Hash>,
    },
    /// An adopted state transfer whose verified donor heads count this
    /// principal.
    Transfer {
        /// The donor the node verified.
        donor: ReplicaIdOwned,
        /// The donor's governance heads, as its signed statement gave them.
        heads: Gref,
    },
}

/// Why [`Replica::adopt`](crate::replica::Replica::adopt) refused a state
/// transfer (ported from `eab1c73`).
///
/// A state transfer replaces a replica's causal bookkeeping wholesale, which is
/// sound only on a fresh joiner. A replica that has delivered nothing can still
/// be sitting on work its own gate refused: adopting there would discard the
/// hold silently and install, from the donor, exactly the operations the local
/// gate had refused.
///
/// A transfer is also refused, whoever the joiner is, when its suffix carries
/// an operation whose signature is refuted as an operation of the joiner's log
/// (DT.18, note 28 section 2.3): one such event refuses the whole transfer,
/// because installing the rest would serve a suffix with a gap.
///
/// A struct rather than a bare `()` because the numbers are what a caller
/// puts in the line explaining why a joiner fell back to a delta sync.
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

/// A read-only view of the causal-stability bookkeeping behind a replica.
///
/// Deliberately *not* behind `test_utils`. Causal stability is the quantity
/// this system is being studied for, and it has to be observable on a replica
/// running in a container built with default features — otherwise the only way
/// to tell a healthy session from one where a silent member has frozen
/// compaction forever is to guess from memory growth.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StabilitySnapshot {
    /// Per-replica stable sequence number, keyed by replica id. Everything at
    /// or below it has been delivered by *every* counted replica, so it can be
    /// compacted out of the PO-Log.
    ///
    /// Counted, not merely known (as at `eab1c73`): a principal the
    /// governance plane does not count occupies a matrix-clock row, but that
    /// row is masked out of the minimum, and it is left out here too so that
    /// the report and the frontier describe the same member set. Under the
    /// always-admit default nothing is ever masked.
    pub stable_version: Vec<(ReplicaIdOwned, Seq)>,
    /// `stable_version` summed: the length of the causally stable prefix. This
    /// is the number that stops advancing when a member goes silent.
    pub stable_prefix: usize,
    /// Operations this replica has delivered locally, stable or not.
    pub delivered: usize,
    /// Replicas in this replica's stability denominator: the counted rows.
    ///
    /// A principal with no admission behind it is masked out of the
    /// denominator and out of this count (as at `eab1c73`). Under the
    /// always-admit default it is every replica this one has heard of.
    pub known_replicas: usize,
    /// Events received but not yet causally deliverable.
    pub pending: usize,
    /// Events the admission gate refused to deliver and refused to drop (the
    /// hold), counted apart from `pending`, which is causal lag and resolves
    /// when predecessors arrive, while this is governance lag (ported from
    /// `eab1c73`).
    pub held: usize,
    /// Operations the hold declined to buffer because it was full. See
    /// [`MAX_HELD_PER_ORIGIN`] (ported from `eab1c73`).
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

/// The causal bookkeeping a replica needs in order to join a session that has
/// already compacted part of its history away.
///
/// # Why this is not `Serialize` on [`Tcsb`] itself
///
/// A `Tcsb` also holds an inbox, an outbox and an index translator. The first
/// two are local delivery bookkeeping and the third is a private mapping
/// between *this* replica's indices and every peer's; none of them mean
/// anything to anybody else. What transfers is: who the members are, what each
/// of them has delivered, where the stable frontier sits, and the events that
/// are still above it.
///
/// # Indices
///
/// `MatrixClock`, `Version` and `EventId` are all keyed by [`ReplicaIdx`],
/// which is assigned per replica in first-seen order and is therefore *local*.
/// Rather than remap them — `Interner::update_translation` exists for the
/// message path and nothing else should duplicate it — a joiner adopts the
/// donor's ordering wholesale (see [`IsTcsb::adopt`]). That is only sound for a
/// replica with no history of its own, which is exactly the case this phase
/// implements.
///
/// # The member-id list travels once
///
/// [`Serialize`] and [`Deserialize`] are written by hand rather than derived,
/// for one reason: every [`Version`] and every [`EventId`] owns a [`Resolver`],
/// and a `Resolver` serialises as the whole member-id list. Derived, a snapshot
/// therefore repeats that list `1 + (n + 1) + 1 + 2k` times for `n` members and
/// `k` suffix events — measured at three members and two suffix events, ten
/// copies of a 46-byte list, **460 of 1 126 bytes, 41 % of the snapshot**, and
/// the share grows with both membership and suffix length. Compaction made this
/// the dominant half of a state transfer rather than a rounding error: on the
/// counter arm the snapshot is now larger than the log it accompanies.
///
/// `Message<O, K>` (`crate::broadcast::message`) already carries one resolver
/// beside its payload; this is the same move one level down. The rebuild on the
/// way in is the reconstruction [`IsTcsb::adopt`] already performs against the
/// *local* resolver, so nothing new is being assumed about the data.
///
/// Deliberately confined to this type. The same repetition costs far more in
/// the exported CRDT log — a tagged operation is mostly its tag — but stripping
/// it there means changing how `EventId` itself serialises, which every log
/// type derives through and which nothing would then be able to rebuild without
/// a walk over the whole log. That is a wire-format redesign; this is not.
#[cfg(feature = "serde")]
#[derive(Debug, Clone)]
pub struct StateSnapshot<O> {
    /// The donor's index -> replica id vector. Defines the index space every
    /// other field of this snapshot is expressed in.
    resolver: Resolver,
    /// What the donor believes every member has delivered.
    matrix_clock: MatrixClock,
    /// The donor's causally stable frontier. Everything at or below it has been
    /// folded into the compacted state and is *not* in `suffix`.
    last_stable_version: Version,
    /// The donor's outbox: exactly the events above `last_stable_version`.
    /// Without them a joiner would be caught up to the last stable point rather
    /// than to now.
    suffix: Vec<Event<O>>,
    /// Which of the donor's rows are in its stability denominator,
    /// positionally against `resolver`, as at `eab1c73` (DT.20).
    ///
    /// It travels so that a joiner can check it before installing anything
    /// (note 28 section 3.6, step 11): an entry the list does not reach reads
    /// as counted, exactly as [`MatrixClock::is_admitted`] reads a short mask.
    /// [`IsTcsb::adopt`] does not install it: every adopted row takes its
    /// denominator from the joiner's own plane (DT.12b, P-JOINER).
    admitted: Vec<bool>,
}

/// [`StateSnapshot`] on the wire. Generic in the suffix element so that one
/// declaration serves both directions: `E` is `EventWire<&O>` going out and
/// `EventWire<O>` coming in, which keeps the field names in one place and
/// avoids cloning every operation in order to serialise it.
#[cfg(feature = "serde")]
#[derive(Serialize, Deserialize)]
struct SnapshotWire<E> {
    /// The one copy. Everything below is expressed against it.
    resolver: Resolver,
    origin_idx: ReplicaIdx,
    /// One row per member, in index order, so a row's own index is its
    /// position and does not have to be written down.
    matrix_clock: Vec<Vec<Seq>>,
    last_stable_version: Vec<Seq>,
    suffix: Vec<E>,
    /// One flag per member, in the same index order as `matrix_clock`. See
    /// [`StateSnapshot::admitted`]. Absent reads as empty, every row counted.
    #[serde(default)]
    admitted: Vec<bool>,
}

/// One suffix [`Event`] with its two resolvers taken out. `Op` is `&O` on the
/// way out and `O` on the way in — see [`SnapshotWire`].
///
/// The three governance fields the writer declared and signed travel too, as
/// at `eab1c73` (note 28 section 5.9): a transferred suffix keeps its events'
/// grefs, predecessors and signatures, or a peer that catches up through the
/// joiner receives unsigned copies its gate refuses. Each is left out when
/// empty, so an ungoverned snapshot is written exactly as before.
#[cfg(feature = "serde")]
#[derive(Serialize, Deserialize)]
struct EventWire<Op> {
    idx: ReplicaIdx,
    seq: Seq,
    lamport: Lamport,
    /// The origin of the event's *version*, which is not derivable from `idx`
    /// by anything this type is allowed to assume.
    origin: ReplicaIdx,
    version: Vec<Seq>,
    op: Op,
    /// The governance cut the writer declared. See [`Event::gref`].
    #[serde(default, skip_serializing_if = "Gref::is_empty")]
    gref: Gref,
    /// The model-plane predecessor hashes. See [`Event::predecessors`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    predecessors: Vec<Hash>,
    /// The writer's signature, if it made one. See [`Event::signature`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    signature: Option<EventSignature>,
}

/// A [`Version`]'s entries, positionally, with the resolver dropped.
#[cfg(feature = "serde")]
fn flatten_version(version: &Version) -> Vec<Seq> {
    version.iter().map(|(_, seq)| seq).collect()
}

/// The inverse of [`flatten_version`], against the one hoisted resolver.
///
/// Entries beyond `entries` stay zero, which is what [`Version::seq_by_idx`]
/// already reads an absent entry as.
#[cfg(feature = "serde")]
fn rebuild_version(origin: ReplicaIdx, entries: &[Seq], resolver: &Resolver) -> Version {
    let mut version = Version::new(origin, resolver.clone());
    for (i, seq) in entries.iter().enumerate() {
        version.set_by_idx(ReplicaIdx(i), *seq);
    }
    version
}

#[cfg(feature = "serde")]
impl<O> Serialize for StateSnapshot<O>
where
    O: Serialize,
{
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let matrix_clock = (0..self.resolver.len())
            .map(|i| {
                let idx = ReplicaIdx(i);
                match self.matrix_clock.version_by_idx(idx) {
                    Some(row) => {
                        debug_assert_eq!(
                            row.origin_idx(),
                            idx,
                            "a matrix clock row is indexed by its own origin"
                        );
                        flatten_version(row)
                    }
                    None => Vec::new(),
                }
            })
            .collect();
        let suffix = self
            .suffix
            .iter()
            .map(|event| EventWire {
                idx: event.id().idx(),
                seq: event.id().seq(),
                lamport: *event.lamport(),
                origin: event.version().origin_idx(),
                version: flatten_version(event.version()),
                op: event.op(),
                gref: event.gref().clone(),
                predecessors: event.predecessors().to_vec(),
                signature: event.signature().copied(),
            })
            .collect();
        SnapshotWire {
            resolver: self.resolver.clone(),
            origin_idx: self.matrix_clock.origin_idx(),
            matrix_clock,
            last_stable_version: flatten_version(&self.last_stable_version),
            suffix,
            admitted: self.admitted.clone(),
        }
        .serialize(serializer)
    }
}

#[cfg(feature = "serde")]
impl<'de, O> Deserialize<'de> for StateSnapshot<O>
where
    O: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let wire = SnapshotWire::<EventWire<O>>::deserialize(deserializer)?;
        let resolver = wire.resolver;
        // Every field below is read against the snapshot's own origin row, so
        // an origin the resolver does not reach is not a snapshot (DT.20: a
        // transfer is parsed before anything else is checked against it).
        if wire.origin_idx.0 >= resolver.len() {
            return Err(serde::de::Error::custom(
                "the snapshot's origin is outside its member list",
            ));
        }

        let mut matrix_clock = MatrixClock::new(wire.origin_idx, resolver.clone());
        // `set_by_idx` indexes a row vector sized from the resolver, so a
        // payload claiming more rows than members would panic it. Take only
        // what the resolver accounts for; a short row list leaves zeros, which
        // is what a member that has originated nothing looks like anyway.
        for (i, row) in wire.matrix_clock.iter().take(resolver.len()).enumerate() {
            let idx = ReplicaIdx(i);
            matrix_clock.set_by_idx(idx, rebuild_version(idx, row, &resolver));
        }

        // The stable frontier's own origin is never read — `adopt` rebuilds it
        // against the local index — so it takes the snapshot's origin.
        let last_stable_version =
            rebuild_version(wire.origin_idx, &wire.last_stable_version, &resolver);

        let suffix = wire
            .suffix
            .into_iter()
            .map(|e| {
                Event::governed(
                    EventId::new(e.idx, e.seq, resolver.clone()),
                    e.lamport,
                    e.op,
                    rebuild_version(e.origin, &e.version, &resolver),
                    e.gref,
                    e.predecessors,
                )
                .with_signature(e.signature)
            })
            .collect();

        Ok(StateSnapshot {
            resolver,
            matrix_clock,
            last_stable_version,
            suffix,
            admitted: wire.admitted,
        })
    }
}

#[cfg(feature = "serde")]
impl<O> StateSnapshot<O> {
    pub fn resolver(&self) -> &Resolver {
        &self.resolver
    }

    pub fn matrix_clock(&self) -> &MatrixClock {
        &self.matrix_clock
    }

    pub fn last_stable_version(&self) -> &Version {
        &self.last_stable_version
    }

    pub fn suffix(&self) -> &[Event<O>] {
        &self.suffix
    }

    /// The donor's admitted mask, positionally against
    /// [`StateSnapshot::resolver`]; an entry it does not reach reads as
    /// counted.
    pub fn admitted(&self) -> &[bool] {
        &self.admitted
    }

    /// Id of the replica this snapshot was taken on.
    pub fn origin_id(&self) -> &ReplicaId {
        self.resolver
            .resolve(self.matrix_clock.origin_idx())
            .expect("a snapshot resolver always resolves its own origin")
    }
}

pub trait IsTcsb<O> {
    /// A log's causal bookkeeping over `interner`, the member table it shares
    /// with every other log its node hosts. See [`SharedInterner`].
    fn new(replica_idx: ReplicaIdx, interner: SharedInterner, log_id: LogId) -> Self;
    /// The log this replica hosts. Minted by whoever created the log, never by
    /// the transport that carries it.
    fn log_id(&self) -> &LogId;
    /// How many messages have been refused for belonging to a different log.
    ///
    /// A refusal is the one outcome that must never be silent: it means two
    /// logs were pointed at each other, which is a configuration mistake that
    /// otherwise shows up only as state that never converges.
    fn foreign_log_refusals(&self) -> u64;
    /// How many operations this log refused because their model signature is
    /// refuted under its own log id, on the event and batch paths (a sync
    /// answer arrives as a batch). Never incremented by a genuine operation.
    ///
    /// A refuted operation is refused on arrival, before the inbox, the hold,
    /// the outbox and the gate (DT.18, Cam's O8): no governance arrival makes
    /// its signature verify, so holding it would only stall the operations
    /// behind it.
    fn refuted_refusals(&self) -> u64;
    /// Receive a message containing a single event from another replica.
    fn receive(&mut self, message: EventMessage<O>);
    /// Receive a message containing a batch of events from another replica.
    fn receive_batch(&mut self, message: BatchMessage<O>);
    /// Transform an operation into a message containing an event to be broadcast to other replicas.
    ///
    /// Declares no governance context: an empty gref, and the causal frontier
    /// as predecessors, which is empty on a replica with no authenticator, so
    /// an ungoverned replica's wire is what it was before the gate existed.
    fn send(&mut self, op: O) -> EventMessage<O> {
        let predecessors = self.causal_frontier();
        self.send_in_context(op, Gref::empty(), predecessors)
    }
    /// Issue an operation under a declared governance cut (ported from
    /// `eab1c73`).
    ///
    /// Signed, when this replica has an authenticator, over the
    /// destination-bound preimage with this log's own id (note 28 section
    /// 2.2), before it reaches the outbox `pull` and `snapshot` answer from.
    fn send_in_context(&mut self, op: O, gref: Gref, predecessors: Vec<Hash>) -> EventMessage<O>;
    /// The model-plane operations a new local operation would name as its
    /// predecessors: the digests of everything delivered here that nothing
    /// else delivered here covers, sorted. Empty on a replica with no
    /// authenticator (ported from `eab1c73`).
    fn causal_frontier(&self) -> Vec<Hash>;
    /// Re-examine every held operation, releasing the ones the gate now admits
    /// (ported from `eab1c73`). Called on every receive and from the
    /// governance-apply path.
    fn drain_held(&mut self);
    /// Re-ask the gate which rows belong in the stability denominator, after
    /// giving every principal the plane names a counted row (ported from
    /// `eab1c73`, with DT.40's rule R1m).
    fn refresh_denominator(&mut self);
    /// Install the governance plane's answer in place of the always-admit
    /// default (ported from `eab1c73`). The log's rows take their denominators
    /// from the plane at once, before it sends, receives, drains or
    /// stabilizes anything (DT.40, C2; note 28 section 4.1).
    fn set_oracle(&mut self, oracle: Box<dyn AdmissionOracle>);
    /// Install this replica's signing identity in place of the default that
    /// signs nothing (ported from `eab1c73`).
    fn set_authenticator(&mut self, authenticator: Box<dyn EventAuthenticator<O>>);
    /// Why this log may not issue its principal's next operation, if it may
    /// not (DT.40, the readiness contract). Asked before an operation is
    /// prepared and before any sequence number is allocated.
    fn issue_refusal(&self) -> Option<IssueRefused>;
    /// What made this log ready to issue, if a witness was needed and found.
    fn issue_witness(&self) -> Option<&IssueWitness>;
    /// Accept a verified state transfer as this log's issue witness (DT.40).
    ///
    /// Called by the node after `adopt` and after it verified the donor's
    /// signed statement (DT.20), with the donor and the donor heads that
    /// statement names. Returns whether the transfer now witnesses readiness.
    fn accept_transfer_witness(&mut self, donor: &ReplicaId, heads: &Gref) -> bool;
    /// Return a message containing the version vector and except set to pull events from other replicas.
    fn since(&self) -> SinceMessage;
    /// Return the batch of events since the given version and are not in the except set.
    fn pull(&mut self, since: SinceMessage) -> BatchMessage<O>;
    /// Return the next causally ready event to be delivered, if any.
    fn next_causally_ready(&mut self) -> Option<Event<O>>;
    /// Return the new stable version if it has advanced
    fn is_stable(&mut self) -> Option<&Version>;
    /// Current causal-stability bookkeeping. See [`StabilitySnapshot`].
    fn stability(&self) -> StabilitySnapshot;
    /// The delivered frontier: for each replica with at least one event this
    /// log has delivered, its id and the number of its events delivered.
    ///
    /// Read from this replica's own row of the matrix clock, resolved from
    /// interned position to replica id, since positions differ between
    /// replicas and only the id is comparable (note 27 section 4). Events
    /// received but not causally ready (the inbox) or held by the admission
    /// gate are not delivered and are not counted; events adopted with a
    /// state transfer are, as they are in the adopted clock. A replica with no
    /// delivered event is absent, never `0`. Unordered.
    fn delivered_frontier(&self) -> Vec<(ReplicaIdOwned, Seq)>;
    /// `true` when this replica has already delivered at least one operation
    /// *originated by* `id`.
    ///
    /// The donor-side guard for state transfer: a requester the donor already
    /// has history from is a *returning* member, not a fresh one, and adopting
    /// wholesale would silently discard whatever it did while it was away.
    /// Merging the two is phase 3; refusing is phase 2.
    fn has_history_for(&self, id: &ReplicaId) -> bool;
    /// Everything a fresh replica needs to take over this session's causal
    /// bookkeeping. See [`StateSnapshot`].
    #[cfg(feature = "serde")]
    fn snapshot(&self) -> StateSnapshot<O>;
    /// Replace this replica's causal bookkeeping with a donor's.
    ///
    /// Only sound for a replica with no history of its own — see
    /// [`StateSnapshot`] — because it takes over the donor's index ordering
    /// instead of merging into its own. [`Replica::adopt`] checks that
    /// precondition, held operations included, and refuses with
    /// [`AdoptRefused`].
    ///
    /// [`Replica::adopt`]: crate::replica::Replica::adopt
    #[cfg(feature = "serde")]
    fn adopt(&mut self, snapshot: StateSnapshot<O>);
    /// How many of `snapshot`'s suffix events carry a signature refuted as an
    /// operation of this log, checked against this log's own id and before
    /// anything is installed (DT.18, note 28 section 2.3). An unsigned event is
    /// not refuted, so an ungoverned transfer answers zero.
    #[cfg(feature = "serde")]
    fn refuted_in_suffix(&self, snapshot: &StateSnapshot<O>) -> usize;
    /// Return the replica IDs of all members in the system
    fn members(&self) -> Vec<ReplicaIdOwned>;
    /// Return the number of members in the system.
    fn members_len(&self) -> usize;
}

#[derive(Debug)]
#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
pub struct Tcsb<O> {
    replica_idx: ReplicaIdx,
    /// Received events not yet causally ready.
    /// It contains only events from other replicas than the local one.
    inbox: HashMap<EventId, Event<O>>,
    /// Events waiting to be broadcast.
    /// It contains events from all replicas, including the local one.
    /// Organized by replica index and then by sequence number for efficient range queries.
    outbox: HashMap<ReplicaIdx, BTreeMap<usize, Event<O>>>,
    /// Events the admission gate refused to deliver, kept for a later retry
    /// (ported from `eab1c73`).
    ///
    /// Beside the inbox and the outbox rather than a flag in either: a held
    /// operation is here and nowhere else, so neither `pull` nor `snapshot`,
    /// which read the outbox, can relay an operation this replica refused to
    /// apply. A suffix hold, by origin and then by sequence: once an operation
    /// from an origin is held, every later one from that origin is too.
    held: HashMap<ReplicaIdx, BTreeMap<usize, Event<O>>>,
    /// Operations the hold declined to buffer because [`MAX_HELD_PER_ORIGIN`]
    /// or [`MAX_HELD`] was reached.
    dropped_holds: u64,
    /// The matrix clock tracks the latest known version of each replica, including the local one.
    matrix_clock: MatrixClock,
    /// The last stable version is the greatest version such that all events causally preceding this version
    /// have been delivered by all replicas.
    last_stable_version: Version,
    /// The member table, shared with every other log this node hosts. The
    /// clock above is indexed by it; `follow_shared_interner` keeps the two
    /// in step.
    interner: SharedInterner,
    /// The log this replica hosts. Every outgoing message is stamped with it
    /// and every incoming one is checked against it. It is also field 2 of
    /// every model preimage this log signs or checks (note 28 section 2.2).
    log_id: LogId,
    /// Messages refused because they belong to another log. See
    /// [`IsTcsb::foreign_log_refusals`].
    foreign_log_refusals: u64,
    /// Operations refused because their signature is refuted under this log's
    /// id. See [`IsTcsb::refuted_refusals`].
    refuted_refusals: u64,
    /// The governance plane's answer about one operation, or the default that
    /// has no governance plane behind it and admits everything (ported from
    /// `eab1c73`).
    oracle: Box<dyn AdmissionOracle>,
    /// Whatever holds this replica's signing key, and checks other replicas'
    /// signatures (ported from `eab1c73`).
    authenticator: Box<dyn EventAuthenticator<O>>,
    /// The ids the unsigned bootstrap exemption covers: this replica's own id
    /// and nothing else (note 28 section 4.1, the governed bootstrap rule).
    ///
    /// Fixed at construction and independent of the shared member table: an
    /// identity another log taught the table is never a bootstrap member of
    /// this one. Held as ids so that it survives `adopt`.
    bootstrap: BTreeSet<ReplicaIdOwned>,
    /// This replica's model-plane causal frontier, as names: one entry per
    /// origin whose latest delivered operation nothing else delivered here
    /// covers, with that operation's sequence number and digest (ported from
    /// `eab1c73`). Empty on every replica with no authenticator.
    model_heads: HashMap<ReplicaIdx, (Seq, Hash)>,
    /// What made this log ready for its principal's first operation, once
    /// something has (DT.40, the readiness contract). Per log and per
    /// session: an adoption clears it.
    issue_witness: Option<IssueWitness>,
    /// Whether this log's bookkeeping came from a state transfer, the only
    /// case in which a transfer may witness readiness.
    adopted: bool,
    /// The indices of the columns that were updated in the last matrix clock update, used for efficient stable version computation.
    last_updated_columns: Vec<ReplicaIdx>,
    /// Snapshots of every version at which causal stability advanced.
    /// The initial zero version is excluded.
    #[cfg(feature = "test_utils")]
    lsv_history: Vec<Version>,
}

/// The folding frontier, in the vocabulary the governance plane speaks
/// (ported from `eab1c73`): a principal's column of the stable version, by
/// display id, and zero for one this replica has never interned.
struct FoldedFrontier<'a> {
    frontier: &'a Version,
    interner: &'a SharedInterner,
}

impl StableFrontier for FoldedFrontier<'_> {
    fn stable_seq(&self, id: &ReplicaId) -> Seq {
        lock_interner(self.interner)
            .get(id)
            .map_or(0, |idx| self.frontier.seq_by_idx(idx))
    }
}

/// Everything the gate is allowed to see about an event (ported from
/// `eab1c73`).
fn request_of<O>(event: &Event<O>, bootstrap: bool) -> AdmissionRequest<'_> {
    AdmissionRequest::new(event.id(), event.gref(), event.predecessors())
        .with_authorship(event.authorship())
        .with_lamport(*event.lamport())
        .with_digest(event.digest())
        .from_bootstrap(bootstrap)
}

/// Whether an event's origin is in a bootstrap set, read through the event's
/// own resolver so that no lock on the member table is needed.
fn from_bootstrap<O>(event: &Event<O>, bootstrap: &BTreeSet<ReplicaIdOwned>) -> bool {
    event
        .id()
        .resolver()
        .resolve(event.id().idx())
        .is_some_and(|id| bootstrap.contains(id))
}

impl<O> IsTcsb<O> for Tcsb<O>
where
    O: Clone + Debug,
{
    fn new(replica_idx: ReplicaIdx, interner: SharedInterner, log_id: LogId) -> Self {
        let resolver = lock_interner(&interner).resolver().clone();
        // The governed bootstrap rule (note 28 section 4.1): the unsigned
        // exemption covers this replica's own id alone, whatever else the
        // shared member table holds at construction. `eab1c73` took every
        // interned id here, which on a shared table made an identity another
        // log had learned a bootstrap member of this one.
        let bootstrap = resolver
            .resolve(replica_idx)
            .map(ToOwned::to_owned)
            .into_iter()
            .collect();
        Self {
            inbox: HashMap::default(),
            outbox: HashMap::default(),
            held: HashMap::default(),
            dropped_holds: 0,
            matrix_clock: MatrixClock::new(replica_idx, resolver.clone()),
            last_stable_version: Version::new(replica_idx, resolver),
            interner,
            replica_idx,
            log_id,
            foreign_log_refusals: 0,
            refuted_refusals: 0,
            // Always-admit and sign-nothing until a plane and a key are
            // installed: the delivery path then takes the branch it took
            // before the gate existed.
            oracle: Box::default(),
            authenticator: Box::default(),
            bootstrap,
            model_heads: HashMap::default(),
            issue_witness: None,
            adopted: false,
            last_updated_columns: Vec::new(),
            #[cfg(feature = "test_utils")]
            lsv_history: Vec::new(),
        }
    }

    fn log_id(&self) -> &LogId {
        &self.log_id
    }

    fn foreign_log_refusals(&self) -> u64 {
        self.foreign_log_refusals
    }

    fn refuted_refusals(&self) -> u64 {
        self.refuted_refusals
    }

    fn receive(&mut self, message: EventMessage<O>) {
        // Before anything is internalized. Internalizing an event is not
        // read-only — it interns the sender's id and widens the matrix clock —
        // so a foreign event that got this far would leave a permanent member
        // behind even after being dropped, and that member never speaks again,
        // which pins the stable frontier at zero forever.
        if self.refuse_foreign(&message) {
            return;
        }
        // Attested before internalizing (as at `eab1c73`): the signature covers
        // the writer's bytes, not this replica's translation of them. Against
        // this log's own id, never the envelope's (note 28 section 2.2), so an
        // operation re-addressed to a sibling log is refuted here, and refused
        // before it touches anything (DT.18, O8).
        let attestation = self.authenticator.attest_for(&self.log_id, message.event());
        if self.refuse_refuted(attestation.authorship) {
            return;
        }
        let preimage = self
            .authenticator
            .capture_preimage_for(&self.log_id, message.event());
        self.follow_shared_interner();
        let event = self
            .internalize_event(message)
            .with_authorship(attestation.authorship)
            .with_digest(attestation.digest)
            .with_attested_preimage(preimage);
        if self.is_valid(&event) {
            self.admit_or_hold(event);
        }
        // A model frame is one of the two things that can lift a hold, the
        // other being a governance apply.
        self.drain_held();
    }

    fn receive_batch(&mut self, message: BatchMessage<O>) {
        // Whole-batch, not per-event: a batch is one log's traffic, so either
        // all of it belongs here or none of it does.
        if self.refuse_foreign(&message) {
            return;
        }
        self.follow_shared_interner();
        // The whole frame, before translation, against this log's own id; the
        // order of `into_events` is the arrival order, so the lists line up.
        let attested = self
            .authenticator
            .attest_batch_for(&self.log_id, message.batch().events());
        let preimages: Vec<_> = message
            .batch()
            .events()
            .iter()
            .map(|event| self.authenticator.capture_preimage_for(&self.log_id, event))
            .collect();
        let batch = self.internalize_batch(message);
        for ((event, attestation), preimage) in
            batch.into_events().into_iter().zip(attested).zip(preimages)
        {
            // One refuted member refuses that member alone (note 28 section
            // 2.3); the genuine ones beside it go on.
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

    fn send_in_context(&mut self, op: O, gref: Gref, predecessors: Vec<Hash>) -> EventMessage<O> {
        // DT.40: every issue route asks `issue_refusal` before it reaches
        // here (`Replica::send`, `update` and `send_in_context`); a caller
        // that bypasses the replica and issues on an unready log is a bug.
        debug_assert!(
            self.issue_refusal().is_none(),
            "an unready log issued an operation"
        );
        self.follow_shared_interner();
        let seq = self.matrix_clock.origin_version_mut().increment();
        let version = self.matrix_clock.origin_version();
        let lamport = Lamport::from(version);
        let resolver = self.matrix_clock.resolver().clone();
        let event_id = EventId::new(self.replica_idx, seq, resolver.clone());
        let event = Event::governed(event_id, lamport, op, version.clone(), gref, predecessors);
        // Signed and named before it reaches the outbox, with this log's own id
        // (note 28 section 2.2). A locally issued operation is never put to
        // the gate; it is `Proven` here when this replica signed it, and stays
        // unproven, as every ungoverned event is, when it has no key.
        let signature = self.authenticator.sign_for(&self.log_id, &event);
        let digest = self.authenticator.digest_for(&self.log_id, &event);
        let preimage = self
            .authenticator
            .capture_preimage_for(&self.log_id, &event);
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
        // The new operation becomes this replica's whole frontier: its version
        // dominates everything delivered here.
        if let Some(digest) = digest {
            self.model_heads.clear();
            self.model_heads
                .insert(event.id().idx(), (event.id().seq(), digest));
        }
        self.outbox
            .entry(event.id().idx())
            .or_default()
            .insert(event.id().seq(), event.clone());
        EventMessage::new(event, resolver, self.log_id.clone())
    }

    fn causal_frontier(&self) -> Vec<Hash> {
        let mut heads: Vec<Hash> = self.model_heads.values().map(|(_, hash)| *hash).collect();
        // Sorted, so that the list is a set with one spelling: a signature
        // covers it.
        heads.sort_unstable();
        heads
    }

    fn next_causally_ready(&mut self) -> Option<Event<O>> {
        loop {
            let candidate = self
                .inbox
                .values()
                .find(|e| self.is_causally_ready(e))
                .cloned()?;
            // The gate is asked here, at readiness, and a hold keeps the
            // operation where `is_valid` would have dropped it (as at
            // `eab1c73`): governance can turn an admitted operation into a held
            // one while it waits in the inbox.
            if self.verdict(&candidate).is_hold() {
                self.hold(candidate);
                continue;
            }
            self.inbox.remove(candidate.id());
            self.advance_frontier(&candidate);
            self.matrix_clock
                .origin_version_mut()
                .join(candidate.version());
            self.last_updated_columns = self
                .matrix_clock
                .set_by_idx_incremental(candidate.id().idx(), candidate.version().clone());
            // DT.40: a delivered operation, never a received or held one, is
            // what can make this log ready for its principal's first issue.
            self.note_issue_witness(&candidate);
            return Some(candidate);
        }
    }

    fn drain_held(&mut self) {
        // Disjoint field borrows: the oracle is read while the held map is
        // walked mutably.
        let oracle = &self.oracle;
        let bootstrap = &self.bootstrap;
        let mut released: Vec<Event<O>> = Vec::new();
        for by_seq in self.held.values_mut() {
            // Ascending, stopping at the first operation still held: an
            // origin's hold is a suffix.
            while let Some((&seq, event)) = by_seq.first_key_value() {
                let request = request_of(event, from_bootstrap(event, bootstrap));
                if oracle.verdict(&request).is_hold() {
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
            // Straight back into the delivery path: a held operation was valid
            // when it arrived, and the stable version cannot pass an operation
            // this replica has not delivered.
            self.inbox.insert(event.id().clone(), event.clone());
            self.outbox
                .entry(event.id().idx())
                .or_default()
                .insert(event.id().seq(), event);
        }
    }

    fn refresh_denominator(&mut self) {
        // DT.40, rule R1m: the rows the plane names first, then the mask walk.
        let grown = self.materialize_pending();
        let moved: Vec<(ReplicaIdx, Denominator)> = (0..self.matrix_clock.resolver().len())
            .map(ReplicaIdx)
            .filter(|idx| self.matrix_clock.version_by_idx(*idx).is_some())
            .filter_map(|idx| {
                let wanted = self.denominator_for(idx);
                match (self.matrix_clock.is_admitted(idx), wanted) {
                    (false, Denominator::Counted) => Some((idx, Denominator::Counted)),
                    // Demotion only for a principal the plane has decided
                    // about (as at `eab1c73`): a revoked row stops advancing
                    // and would pin the frontier for good.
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
        // A mask change alters the answer for every column, and the
        // incremental scan revisits only the columns it is told about.
        self.rescan_all_columns();
    }

    fn set_oracle(&mut self, oracle: Box<dyn AdmissionOracle>) {
        self.oracle = oracle;
        // A governed log takes the denominator of every row it inherited from
        // the shared member table from the plane, not the all-counted default
        // (note 28 section 4.1), and a row, counted, for every principal the
        // plane names (DT.40, C2), before it sends, receives, drains or
        // stabilizes anything. Under the always-admit default both change
        // nothing.
        self.seat_denominators();
        self.materialize_pending();
    }

    fn set_authenticator(&mut self, authenticator: Box<dyn EventAuthenticator<O>>) {
        self.authenticator = authenticator;
    }

    fn is_stable(&mut self) -> Option<&Version> {
        let lsv = self
            .matrix_clock
            .column_wise_min_incremental(&self.last_stable_version, &self.last_updated_columns);
        if lsv == self.last_stable_version {
            None
        } else {
            self.prune_outbox(&lsv);
            self.prune_held(&lsv);
            self.last_stable_version = lsv;

            #[cfg(feature = "test_utils")]
            self.lsv_history.push(self.last_stable_version.clone());

            // The one place the frontier moves is the one place the plane can
            // be told it has (as at `eab1c73`); a no-op under the default.
            self.oracle.note_stable(&FoldedFrontier {
                frontier: &self.last_stable_version,
                interner: &self.interner,
            });
            Some(&self.last_stable_version)
        }
    }

    /// # Complexity
    /// `O(m log m + k log k)` where `m` is the number of replicas and `k` is the number of events returned.
    fn pull(&mut self, since: SinceMessage) -> BatchMessage<O> {
        self.follow_shared_interner();
        let since = self.internalize_since(since);
        let mut events = Vec::new();

        // Iterate over what *we* hold, not over what the requester knows
        // about. Driving the loop from the requester's version vector silently
        // limited a pull to replicas the requester had already heard of, so a
        // replica that joins knowing nobody — which is every replica once
        // peers come from a directory rather than a static list — asked for
        // everything and received an empty batch. An absent entry in the
        // requester's version reads as sequence 0, which is the right meaning:
        // "I have none of this replica's operations".
        for (replica_idx, events_by_seq) in self.outbox.iter() {
            // Skip events originating from the requesting replica itself
            if *replica_idx == since.version().origin_idx() {
                continue;
            }

            let req_seq = since.version().seq_by_idx(*replica_idx);
            // Range query: get all events with sequence > req_seq. An excluded
            // bound rather than `req_seq + 1`, which a peer could overflow
            // (as at `eab1c73`).
            for (_, event) in events_by_seq.range((Bound::Excluded(req_seq), Bound::Unbounded)) {
                if !since.except().contains(event.id()) {
                    events.push(event.clone());
                }
            }
        }

        let batch = Batch::new(events, self.matrix_clock.origin_version().clone());
        BatchMessage::new(
            batch,
            self.matrix_clock.resolver().clone(),
            self.log_id.clone(),
        )
    }

    fn since(&self) -> SinceMessage {
        // Held operations join the inbox in the "do not send me these again"
        // set (as at `eab1c73`); the held map is empty under the default.
        #[allow(clippy::mutable_key_type)]
        let except: HashSet<EventId> = self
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
        // The clock's own resolver rather than the shared table's, so the
        // message is consistent with the version inside it even on a log that
        // has not yet re-seated after a sibling's `adopt`.
        SinceMessage::new(
            since,
            self.matrix_clock.resolver().clone(),
            self.log_id.clone(),
        )
    }

    fn stability(&self) -> StabilitySnapshot {
        let resolver = self.matrix_clock.resolver();
        // Iterate the resolver rather than the version: a `Version`'s entry
        // vector is grown lazily, so a replica that is known but has not yet
        // contributed an operation has no entry and would be missed.
        //
        // Filtered by the mask (as at `eab1c73`): the report and the frontier
        // quantify over the same counted rows. Under the always-admit default
        // nothing is masked and nothing changes.
        let stable_version: Vec<(ReplicaIdOwned, Seq)> = (0..resolver.len())
            .map(ReplicaIdx)
            .filter(|idx| self.matrix_clock.is_admitted(*idx))
            .map(|idx| {
                let id = resolver
                    .resolve(idx)
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| format!("<idx {}>", idx.0));
                (id, self.last_stable_version.seq_by_idx(idx))
            })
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

    fn delivered_frontier(&self) -> Vec<(ReplicaIdOwned, Seq)> {
        let version = self.matrix_clock.origin_version();
        let resolver = version.resolver();
        version
            .iter()
            .filter(|(_, seq)| *seq > 0)
            .filter_map(|(idx, seq)| resolver.resolve(idx).map(|id| (id.to_owned(), seq)))
            .collect()
    }

    fn has_history_for(&self, id: &ReplicaId) -> bool {
        match lock_interner(&self.interner).get(id) {
            Some(idx) => self
                .matrix_clock
                .version_by_idx(idx)
                .is_some_and(|version| version.origin_seq() > 0),
            None => false,
        }
    }

    #[cfg(feature = "serde")]
    fn snapshot(&self) -> StateSnapshot<O> {
        // `prune_outbox` already keeps the outbox to exactly the events above
        // `last_stable_version`, so the whole outbox *is* the suffix. Filtering
        // again here would only duplicate that invariant in a second place.
        let suffix = self
            .outbox
            .values()
            .flat_map(BTreeMap::values)
            .cloned()
            .collect();

        let resolver = self.matrix_clock.resolver().clone();
        // The donor's own mask, read through `is_admitted` for every member
        // the snapshot names, so a row the mask does not reach travels as the
        // counted row it is read as here (DT.20, as at `eab1c73`).
        let admitted = (0..resolver.len())
            .map(|i| self.matrix_clock.is_admitted(ReplicaIdx(i)))
            .collect();
        StateSnapshot {
            resolver,
            matrix_clock: self.matrix_clock.clone(),
            last_stable_version: self.last_stable_version.clone(),
            suffix,
            admitted,
        }
    }

    #[cfg(feature = "serde")]
    fn adopt(&mut self, snapshot: StateSnapshot<O>) {
        self.follow_shared_interner();
        // The donor's mask is not installed: every row is seated from this
        // replica's own plane below (DT.12b, P-JOINER; note 28 section 3.6,
        // step 14). The node checked it against that plane before adopting.
        let StateSnapshot {
            resolver,
            matrix_clock,
            last_stable_version,
            suffix,
            admitted: _,
        } = snapshot;

        let local_id = self
            .matrix_clock
            .resolver()
            .resolve(self.replica_idx)
            .expect("a replica always resolves its own index")
            .to_owned();
        let donor_idx = matrix_clock.origin_idx();

        // The member table is the node's, shared with every other log it
        // hosts, so the donor's ordering is installed in one of two ways.
        //
        // When it agrees with ours on every index both tables have, the
        // donor's indices already mean the same thing here: whatever it knows
        // beyond our length is appended in its order, and the table — and
        // every sibling clock indexed by it — is left as it is.
        //
        // Otherwise the table is rebuilt to the donor's ordering verbatim:
        // its ids first, in its order, so every index inside `matrix_clock`,
        // `last_stable_version`, `suffix` — and inside the compacted log that
        // travels beside them — keeps its meaning without being rewritten;
        // then this replica's own id; then anything previously known. Every
        // sibling log re-seats itself on the new ordering the next time it is
        // touched (`follow_shared_interner`), which is only sound while none
        // of them has history — the node checks that before it lets a
        // transfer through.
        let (local_idx, local_resolver) = {
            let mut interner = lock_interner(&self.interner);
            if interner.resolver().agrees_with(&resolver) {
                let known = interner.resolver().len();
                for i in known..resolver.len() {
                    interner.intern(
                        resolver
                            .resolve(ReplicaIdx(i))
                            .expect("a resolver resolves every index below its length"),
                    );
                }
            } else {
                let mut rebuilt = Interner::new();
                for i in 0..resolver.len() {
                    rebuilt.intern(
                        resolver
                            .resolve(ReplicaIdx(i))
                            .expect("a resolver resolves every index below its length"),
                    );
                }
                rebuilt.intern(&local_id);
                let previous = interner.resolver().clone();
                for i in 0..previous.len() {
                    rebuilt.intern(
                        previous
                            .resolve(ReplicaIdx(i))
                            .expect("a resolver resolves every index below its length"),
                    );
                }
                *interner = rebuilt;
            }
            // The donor's row of the translator, filled the same way every
            // inbound message fills one. It is the identity here, but going
            // through `update_translation` keeps a single owner of that
            // invariant.
            interner.update_translation(donor_idx, &resolver);
            let (local_idx, _) = interner.intern(&local_id);
            (local_idx, interner.resolver().clone())
        };

        let mut clock = MatrixClock::new(local_idx, local_resolver.clone());
        for i in 0..local_resolver.len() {
            let idx = ReplicaIdx(i);
            let mut row = Version::new(idx, local_resolver.clone());
            if let Some(donor_row) = matrix_clock.version_by_idx(idx) {
                for (col, seq) in donor_row.iter() {
                    row.set_by_idx(col, seq);
                }
            }
            clock.set_by_idx(idx, row);
        }
        // Our own row is the donor's view of *itself*: we have, as of now,
        // delivered exactly what the donor had. Our own column stays at zero,
        // which is what keeps the first operation we send causally *after* the
        // state we just adopted rather than concurrent with it.
        let mut own_row = Version::new(local_idx, local_resolver.clone());
        for (col, seq) in matrix_clock.origin_version().iter() {
            own_row.set_by_idx(col, seq);
        }
        clock.set_by_idx(local_idx, own_row);
        debug_assert!(clock.is_valid());

        let mut lsv = Version::new(local_idx, local_resolver.clone());
        for (col, seq) in last_stable_version.iter() {
            lsv.set_by_idx(col, seq);
        }

        // The suffix events are rebound to the local resolver. Their indices
        // are unchanged — that is the point of adopting the donor's ordering —
        // but a `Version` compares views by pointer identity, so an event
        // carrying the donor's resolver would trip `partial_cmp` the first time
        // it met a locally built one. The writer's gref, predecessors and
        // signature stay on each event (note 28 section 5.9): this outbox is
        // what a peer catching up through this replica is served.
        let mut outbox: HashMap<ReplicaIdx, BTreeMap<usize, Event<O>>> = HashMap::default();
        for event in suffix {
            let id = EventId::new(event.id().idx(), event.id().seq(), local_resolver.clone());
            let mut version = Version::new(event.version().origin_idx(), local_resolver.clone());
            for (col, seq) in event.version().iter() {
                version.set_by_idx(col, seq);
            }
            let lamport = *event.lamport();
            let rebound = Event::governed(
                id,
                lamport,
                event.op().clone(),
                version,
                event.gref().clone(),
                event.predecessors().to_vec(),
            )
            .with_signature(event.signature().copied());
            outbox
                .entry(rebound.id().idx())
                .or_default()
                .insert(rebound.id().seq(), rebound);
        }

        self.inbox.clear();
        // Both buffers are expressed in an index space this replica stops
        // using, and so is the causal frontier: a transfer carries no digests,
        // so a fresh joiner's first operation names no predecessors (as at
        // `eab1c73`).
        self.held.clear();
        self.model_heads.clear();
        self.outbox = outbox;
        self.matrix_clock = clock;
        self.last_stable_version = lsv;
        self.replica_idx = local_idx;
        self.last_updated_columns = Vec::new();
        // DT.40: a new session's bookkeeping, so readiness starts again; only
        // the node's verified statement can make this transfer a witness.
        self.issue_witness = None;
        self.adopted = true;
        // The rows take their denominators from this replica's own plane, and
        // every principal it names gets a counted row, before another frame is
        // processed (DT.40, C2; note 28 section 4.1). Unchanged under the
        // always-admit default.
        self.seat_denominators();
        self.materialize_pending();
    }

    #[cfg(feature = "serde")]
    fn refuted_in_suffix(&self, snapshot: &StateSnapshot<O>) -> usize {
        // Every event, in the donor's index space and with the writer's own
        // bytes, against this log's id: a suffix entry signed for a sibling log
        // is refuted here wherever it sits in the suffix.
        self.authenticator
            .attest_batch_for(&self.log_id, snapshot.suffix())
            .iter()
            .filter(|attestation| attestation.authorship.is_refuted())
            .count()
    }

    fn members(&self) -> Vec<ReplicaIdOwned> {
        self.matrix_clock.resolver().into_vec()
    }

    fn members_len(&self) -> usize {
        self.matrix_clock.resolver().len()
    }

    fn issue_refusal(&self) -> Option<IssueRefused> {
        if self.issue_witness.is_some() || self.has_issued() {
            return None;
        }
        let own = self.matrix_clock.resolver().resolve(self.replica_idx)?;
        self.oracle
            .issue_witness_required(own)
            .then_some(IssueRefused::NotSynchronized)
    }

    fn issue_witness(&self) -> Option<&IssueWitness> {
        self.issue_witness.as_ref()
    }

    fn accept_transfer_witness(&mut self, donor: &ReplicaId, heads: &Gref) -> bool {
        if self.issue_witness.is_some() {
            return true;
        }
        if !self.adopted || self.has_issued() {
            return false;
        }
        let Some(own) = self.matrix_clock.resolver().resolve(self.replica_idx) else {
            return false;
        };
        let accepted = donor != own
            && self.oracle.admits_principal(donor)
            && self.oracle.counts_at(heads, own);
        if accepted {
            self.issue_witness = Some(IssueWitness::Transfer {
                donor: donor.to_owned(),
                heads: heads.clone(),
            });
        }
        accepted
    }
}

impl<O> Tcsb<O>
where
    O: Debug + Clone,
{
    /// How many operations the admission gate is holding in this log, per
    /// origin, by the origin's id in ascending order; origins holding none
    /// are left out. What a governed node's governance view reports as
    /// `held` (DT.21; note 28 section 4.4).
    pub fn held_by_origin(&self) -> Vec<(ReplicaIdOwned, usize)> {
        let mut counts: BTreeMap<ReplicaIdOwned, usize> = BTreeMap::new();
        for event in self.held.values().flat_map(BTreeMap::values) {
            *counts.entry(event.id().origin_id().to_owned()).or_default() += 1;
        }
        counts.into_iter().collect()
    }

    /// Bring this log's clock in line with the shared member table before
    /// touching either.
    ///
    /// Two things can have happened since the last call, both through another
    /// log on the same node. A member may have been interned by that log's
    /// traffic, in which case this clock needs the row, with the denominator
    /// the gate gives it. Or that log may have adopted a donor's index
    /// ordering (`adopt`), which rebuilds the table; a log with no history
    /// re-seats itself on the new ordering here, and materializes before its
    /// next frame (DT.40, C2), and a log with history must never see it
    /// happen — the node refuses such a transfer before it starts.
    fn follow_shared_interner(&mut self) {
        let (reseated, len) = {
            let interner = lock_interner(&self.interner);
            let shared = interner.resolver();
            let mut reseated = false;
            if self.matrix_clock.resolver() != shared {
                debug_assert!(
                    self.matrix_clock.origin_version().sum() == 0
                        && self.inbox.is_empty()
                        && self.outbox.is_empty(),
                    "the member table was rebuilt under a log with history"
                );
                let own_id = self
                    .matrix_clock
                    .resolver()
                    .resolve(self.replica_idx)
                    .expect("a replica always resolves its own index");
                let idx = interner
                    .get(own_id)
                    .expect("a rebuilt member table keeps every id it replaced");
                self.replica_idx = idx;
                self.matrix_clock = MatrixClock::new(idx, shared.clone());
                self.last_stable_version = Version::new(idx, shared.clone());
                self.last_updated_columns.clear();
                reseated = true;
            }
            (reseated, shared.len())
        };
        self.grow_rows(len);
        if reseated {
            self.seat_denominators();
            self.materialize_pending();
        }
    }

    /// `true` when `message` belongs to another log, in which case it has
    /// already been counted and reported and the caller must drop it.
    ///
    /// Loud on purpose. Two replicas pointed at each other with different log
    /// ids converge to nothing at all, and without this line the only symptom
    /// is a session where every replica looks healthy and none of them agree.
    fn refuse_foreign<K>(&mut self, message: &crate::broadcast::message::Message<O, K>) -> bool {
        if *message.log_id() == self.log_id {
            return false;
        }
        self.foreign_log_refusals += 1;
        eprintln!(
            "[log {}] refused a message from log {}: a replica applies only \
             the log it hosts",
            self.log_id,
            message.log_id()
        );
        true
    }

    /// `true` when an arriving operation's signature is refuted under this
    /// log's id, in which case it has been counted and the caller must drop
    /// it (DT.18, Cam's O8; note 30 section 7).
    ///
    /// A function of the operation and its signature alone, asked before the
    /// inbox, the hold, the outbox and the gate's `witness`: a refuted
    /// signature is not lag, so it takes no hold slot and stalls nothing
    /// behind it. Only `Refuted` is refused here; an unsigned operation, and a
    /// correctly signed one the gate cannot admit yet, take the gate's path.
    fn refuse_refuted(&mut self, authorship: Authorship) -> bool {
        if !authorship.is_refuted() {
            return false;
        }
        self.refuted_refusals = self.refuted_refusals.saturating_add(1);
        true
    }

    /// Give every interned index below `len` its matrix-clock row, each with
    /// the denominator the gate gives it, reporting whether any was missing.
    ///
    /// Rows are positional and dense, so the missing ones are a suffix.
    /// Under the always-admit default every new row is counted, which is
    /// what `MatrixClock::grow_to` did before the gate existed.
    fn grow_rows(&mut self, len: usize) -> bool {
        let mut next = 0;
        while self.matrix_clock.version_by_idx(ReplicaIdx(next)).is_some() {
            next += 1;
        }
        let grown = next < len;
        while next < len {
            let idx = ReplicaIdx(next);
            let denominator = self.denominator_for(idx);
            self.matrix_clock.add_replica_with(idx, denominator);
            next += 1;
        }
        grown
    }

    /// What the gate says about a principal's row: is it in this log's
    /// stability denominator? (ported from `eab1c73`, with DT.40's rule R1m.)
    ///
    /// This replica's own row is always counted: a replica is in its own
    /// denominator by construction. A bootstrap member the plane has never
    /// decided about is counted; under the governed bootstrap rule that is
    /// the own id alone. Anybody else is counted when the plane counts it, a
    /// model writer or a pending invitee (`counts_principal`), and masked
    /// otherwise. An index that does not resolve is counted, as before the
    /// gate.
    fn denominator_for(&self, idx: ReplicaIdx) -> Denominator {
        if idx == self.replica_idx {
            return Denominator::Counted;
        }
        match self.matrix_clock.resolver().resolve(idx) {
            Some(id) if self.bootstrap.contains(id) && !self.oracle.governs_principal(id) => {
                Denominator::Counted
            }
            Some(id) if !self.oracle.counts_principal(id) => Denominator::Masked,
            _ => Denominator::Counted,
        }
    }

    /// Whether the gate has an opinion about the principal behind an index
    /// (ported from `eab1c73`): the half of the demotion rule that keeps a
    /// stranger's row from being demoted by a refusal alone.
    fn is_governed(&self, idx: ReplicaIdx) -> bool {
        self.matrix_clock
            .resolver()
            .resolve(idx)
            .is_some_and(|id| self.oracle.governs_principal(id))
    }

    /// Set every row's denominator to what the plane says now (note 28
    /// section 4.1): what a governed log does with rows it inherited from the
    /// shared member table at construction, at a re-seat and after an
    /// adoption, instead of the all-counted default.
    fn seat_denominators(&mut self) {
        let rows: Vec<(ReplicaIdx, Denominator)> = (0..self.matrix_clock.resolver().len())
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

    /// Give every principal the plane names a counted row in this log
    /// (DT.40, rule R1m, C2), reporting whether anything changed.
    ///
    /// Growth is checked against this log's clock rather than against the
    /// member table's "new id" answer, because on a node whose logs share one
    /// table the identity can already be interned while this log still lacks
    /// its row. A named principal's row left masked is promoted. Nothing else
    /// is touched, so an oracle that names nobody, the always-admit default
    /// included, changes nothing.
    fn materialize_pending(&mut self) -> bool {
        let named = self.oracle.pending_principals();
        if named.is_empty() {
            return false;
        }
        let (indices, len) = {
            let mut interner = lock_interner(&self.interner);
            let indices: Vec<ReplicaIdx> = named.iter().map(|id| interner.intern(id).0).collect();
            (indices, interner.resolver().len())
        };
        let mut changed = self.grow_rows(len);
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

    /// Have the next stability check revisit every column: a denominator
    /// change alters the answer for all of them. The scan is floored at the
    /// last stable version, so it can advance a column and never pull one
    /// back.
    fn rescan_all_columns(&mut self) {
        self.last_updated_columns = (0..self.matrix_clock.resolver().len())
            .map(ReplicaIdx)
            .filter(|idx| self.matrix_clock.version_by_idx(*idx).is_some())
            .collect();
    }

    /// Whether this replica has issued an operation in this log.
    fn has_issued(&self) -> bool {
        self.matrix_clock
            .origin_version()
            .seq_by_idx(self.replica_idx)
            > 0
    }

    /// Record `event` as this log's issue witness if it is one (DT.40, C3).
    ///
    /// A marker is an operation delivered here, signed and verified, by a
    /// writer other than this replica's principal that this replica's plane
    /// admits and whose row this log counts, and whose declared governance
    /// cut counts this principal.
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
        let resolver = self.matrix_clock.resolver();
        let (Some(own), Some(author)) =
            (resolver.resolve(self.replica_idx), resolver.resolve(origin))
        else {
            return;
        };
        if !self.oracle.issue_witness_required(own)
            || !self.oracle.admits_principal(author)
            || !self.oracle.counts_at(event.gref(), own)
        {
            return;
        }
        self.issue_witness = Some(IssueWitness::Marker {
            origin: author.to_owned(),
            seq: event.id().seq(),
            digest: event.digest(),
        });
    }

    /// What the gate says about one event.
    fn verdict(&self, event: &Event<O>) -> Admission {
        self.oracle.verdict(&self.request_for(event))
    }

    /// Everything the gate is allowed to see about an event, assembled in one
    /// place, with the bootstrap answer this replica computes for itself.
    fn request_for<'a>(&self, event: &'a Event<O>) -> AdmissionRequest<'a> {
        request_of(event, from_bootstrap(event, &self.bootstrap))
    }

    /// Tell the gate what an event says about other events, on arrival.
    fn witness(&self, event: &Event<O>) {
        self.oracle.witness(&self.request_for(event));
    }

    /// Move this replica's causal frontier over one delivered event (ported
    /// from `eab1c73`): everything its version covers stops being a head, and
    /// it becomes one. An event with no digest is not a name and does neither.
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

    /// Whether `event` sits above something this replica is already holding
    /// from the same origin: the suffix rule, which overrides the gate.
    fn is_above_a_hold(&self, event: &Event<O>) -> bool {
        self.held
            .get(&event.id().idx())
            .and_then(BTreeMap::first_key_value)
            .is_some_and(|(seq, _)| *seq < event.id().seq())
    }

    /// Put an arriving event where the gate says it belongs (ported from
    /// `eab1c73`): the inbox and the outbox, or the hold.
    fn admit_or_hold(&mut self, event: Event<O>) {
        // Shown before it is judged, whichever way the judgement goes.
        self.witness(&event);
        if self.is_above_a_hold(&event) || self.verdict(&event).is_hold() {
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
    /// delivery path and into the hold (ported from `eab1c73`), so that a
    /// replica syncing through this one is never handed a gap.
    fn hold(&mut self, event: Event<O>) {
        let idx = event.id().idx();
        let from_seq = event.id().seq();

        let mut suffix: BTreeMap<usize, Event<O>> = BTreeMap::new();
        if let Some(by_seq) = self.outbox.get_mut(&idx) {
            let later: Vec<usize> = by_seq
                .range((Bound::Excluded(from_seq), Bound::Unbounded))
                .map(|(seq, _)| *seq)
                .collect();
            for seq in later {
                if let Some(event) = by_seq.remove(&seq) {
                    suffix.insert(seq, event);
                }
            }
            by_seq.remove(&from_seq);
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

    fn is_valid(&self, event: &Event<O>) -> bool {
        // TODO: reject events from unknown replicas (?)

        // The event should not come from the local replica.
        // In a gossip network the same event can loop back via other peers,
        // so we silently drop it rather than panicking.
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
        match event.version().partial_cmp(&self.last_stable_version) {
            Some(Ordering::Less) | Some(Ordering::Equal) | None => true,
            Some(Ordering::Greater) => false,
        }
    }

    /// Remove held events the stable frontier has passed (ported from
    /// `eab1c73`).
    fn prune_held(&mut self, lsv: &Version) {
        for (idx, by_seq) in self.held.iter_mut() {
            let lsv_seq = lsv.seq_by_idx(*idx);
            by_seq.retain(|seq, _| *seq > lsv_seq);
        }
        self.held.retain(|_, by_seq| !by_seq.is_empty());
    }

    /// Trim one origin's hold to what the bound allows, from the top (ported
    /// from `eab1c73`). See [`MAX_HELD_PER_ORIGIN`].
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
        while by_seq.len() > budget {
            if by_seq.pop_last().is_none() {
                break;
            }
            self.dropped_holds = self.dropped_holds.saturating_add(1);
        }
        if by_seq.is_empty() {
            self.held.remove(&idx);
        }
    }

    /// Remove events from the outbox that have been delivered by every replica.
    fn prune_outbox(&mut self, lsv: &Version) {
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
    ///
    /// The gref, the predecessors and the signature cross unchanged (as at
    /// `eab1c73`): they are the writer's declaration, in hashes rather than
    /// indices, and the signature is over the writer's bytes, so `pull` and
    /// `snapshot` relay a copy peers can check themselves.
    fn internalize_event(&mut self, message: EventMessage<O>) -> Event<O> {
        let event = message.event();

        let (from, version) =
            self.internalize(event.version(), event.id().origin_id(), message.resolver());

        let op = event.op().clone();

        let event_id = EventId::new(from, event.id().seq(), self.resolver());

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

        let resolver = self.resolver();
        let interner = lock_interner(&self.interner);

        #[allow(clippy::mutable_key_type)]
        let except: HashSet<EventId> = since
            .except()
            .iter()
            .map(|e_id| {
                let idx = interner.translate(from, e_id.idx());
                EventId::new(idx, e_id.seq(), resolver.clone())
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
            let event_id = EventId::new(event_origin_idx, event.id().seq(), self.resolver());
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

    /// The member table's resolver, cloned.
    fn resolver(&self) -> Resolver {
        lock_interner(&self.interner).resolver().clone()
    }

    fn internalize(
        &mut self,
        foreign_version: &Version,
        origin_id: &ReplicaId,
        foreign_resolver: &Resolver,
    ) -> (ReplicaIdx, Version) {
        let (from, table_len) = {
            let mut interner = lock_interner(&self.interner);
            // Intern the message origin ID
            let (from, _) = interner.intern(origin_id);
            // Update the translation between our resolver and the sender's
            interner.update_translation(from, foreign_resolver);
            (from, interner.resolver().len())
        };

        // Rows for everything the table holds, not only for what the two
        // calls above added: the table is shared, so a member may have been
        // interned by another log's traffic with this clock never told. Each
        // new row takes the denominator the gate gives it.
        self.grow_rows(table_len);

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
        let interner = lock_interner(&self.interner);
        // Rebuild the version with local indices
        let mut version = Version::new(origin_idx, interner.resolver().clone());

        for (remote_idx, seq) in foreign_version.iter() {
            let idx = interner.translate(translation_from, remote_idx);
            version.set_by_idx(idx, seq);
        }

        version
    }
}

#[cfg(feature = "test_utils")]
pub trait IsTcsbTest<O>: IsTcsb<O> {
    fn matrix_clock(&self) -> &MatrixClock;
    fn last_stable_version(&self) -> &Version;
    fn lsv_history(&self) -> &[Version];
    fn causally_stable_events_count(&self) -> usize;
    fn inbox<'a>(&'a self) -> impl Iterator<Item = &'a Event<O>>
    where
        O: 'a;
    fn inbox_len(&self) -> usize;
    fn outbox<'a>(&'a self) -> impl Iterator<Item = &'a Event<O>>
    where
        O: 'a;
    fn outbox_len(&self) -> usize;
    /// The operations the admission gate is holding back (ported from
    /// `eab1c73`).
    fn held<'a>(&'a self) -> impl Iterator<Item = &'a Event<O>>
    where
        O: 'a;
    fn held_len(&self) -> usize;
    /// The member table this log shares with its node's other logs.
    fn interner(&self) -> &SharedInterner;
}

#[cfg(feature = "test_utils")]
impl<O> IsTcsbTest<O> for Tcsb<O>
where
    O: Debug + Clone,
{
    fn matrix_clock(&self) -> &MatrixClock {
        &self.matrix_clock
    }

    fn last_stable_version(&self) -> &Version {
        &self.last_stable_version
    }

    fn lsv_history(&self) -> &[Version] {
        &self.lsv_history
    }

    /// The number of causally stable events is the number of events that have been delivered and are causally stable.
    /// It is the sum of the components of the LSV.
    fn causally_stable_events_count(&self) -> usize {
        self.last_stable_version.sum()
    }

    fn inbox<'a>(&'a self) -> impl Iterator<Item = &'a Event<O>>
    where
        Self: 'a,
    {
        self.inbox.values()
    }

    fn inbox_len(&self) -> usize {
        self.inbox.len()
    }

    fn outbox<'a>(&'a self) -> impl Iterator<Item = &'a Event<O>>
    where
        Self: 'a,
    {
        self.outbox
            .values()
            .flat_map(|events_by_seq| events_by_seq.values())
    }

    fn outbox_len(&self) -> usize {
        self.outbox
            .values()
            .map(|events_by_seq| events_by_seq.len())
            .sum()
    }

    fn held<'a>(&'a self) -> impl Iterator<Item = &'a Event<O>>
    where
        O: 'a,
    {
        self.held.values().flat_map(BTreeMap::values)
    }

    fn held_len(&self) -> usize {
        self.held.values().map(BTreeMap::len).sum()
    }

    fn interner(&self) -> &SharedInterner {
        &self.interner
    }
}

/// State transfer, at the level where it can be reasoned about without a
/// network: a donor's causal bookkeeping crossing a serialization boundary and
/// being installed on a replica that has never delivered anything.
///
/// The three replicas here intern each other in *different* orders, which is
/// what a real session does — a replica always interns itself first. So the
/// snapshot is taken in one index space and adopted in another, which is the
/// part that would corrupt silently if it were wrong.
#[cfg(all(test, feature = "serde"))]
mod state_transfer {
    use std::cmp::Ordering;

    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::broadcast::internalizer::Interner;

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct Op(u32);

    /// A replica that interns itself first, then everybody else — the ordering
    /// `Replica::bootstrap` produces.
    fn tcsb(id: &str, members: &[&str]) -> Tcsb<Op> {
        let mut interner = Interner::new();
        let (idx, _) = interner.intern(id);
        for member in members {
            interner.intern(member);
        }
        // Every replica in these tests hosts the same log: a minted-per-call
        // id would make them refuse each other, which is its own test, not
        // this one's.
        Tcsb::new(idx, interner.into_shared(), LogId::from_bytes([7; 16]))
    }

    /// What `Replica::deliver` does, minus the CRDT log.
    fn drain(t: &mut Tcsb<Op>) {
        while t.next_causally_ready().is_some() {
            t.is_stable();
        }
    }

    fn send(t: &mut Tcsb<Op>, n: u32) -> EventMessage<Op> {
        let message = t.send(Op(n));
        // A locally originated event is delivered by its own replica without
        // going through the inbox, so the origin column has to be advanced the
        // way `Replica::send` -> `deliver` does.
        t.matrix_clock
            .set_by_idx_incremental(t.replica_idx, message.event().version().clone());
        message
    }

    fn stable_map(t: &Tcsb<Op>) -> Vec<(ReplicaIdOwned, Seq)> {
        let mut v = t.stability().stable_version;
        v.sort();
        v
    }

    /// A seeded three-replica session, plus the very first operation `b`
    /// originated — long since stable, and long since pruned out of every
    /// outbox.
    struct Session {
        a: Tcsb<Op>,
        b: Tcsb<Op>,
        first_from_b: EventMessage<Op>,
    }

    /// Drives a three-replica session until the stable frontier has advanced,
    /// so that the outbox no longer holds the whole history.
    fn seeded_session() -> Session {
        let mut a = tcsb("a", &["a", "b", "c"]);
        let mut b = tcsb("b", &["a", "b", "c"]);
        let mut c = tcsb("c", &["a", "b", "c"]);
        let mut first_from_b = None;

        for round in 0..4 {
            let from_a = send(&mut a, round * 3);
            b.receive(from_a.clone());
            c.receive(from_a);
            drain(&mut b);
            drain(&mut c);

            let from_b = send(&mut b, round * 3 + 1);
            first_from_b.get_or_insert_with(|| from_b.clone());
            a.receive(from_b.clone());
            c.receive(from_b);
            drain(&mut a);
            drain(&mut c);

            let from_c = send(&mut c, round * 3 + 2);
            a.receive(from_c.clone());
            b.receive(from_c);
            drain(&mut a);
            drain(&mut b);
        }
        Session {
            a,
            b,
            first_from_b: first_from_b.unwrap(),
        }
    }

    #[test]
    fn a_snapshot_round_trips_and_installs_the_donors_clock() {
        let Session { a, .. } = seeded_session();

        // Precondition, not decoration: if the frontier had not advanced the
        // outbox would still hold everything and this would be testing nothing.
        assert!(
            a.stability().stable_prefix > 0,
            "the session never stabilised, so nothing was compacted away"
        );
        assert!(
            a.stability().retained < a.stability().delivered,
            "nothing was pruned: retained {} of {} delivered",
            a.stability().retained,
            a.stability().delivered
        );

        let json = serde_json::to_string(&a.snapshot()).expect("serialize snapshot");
        let restored: StateSnapshot<Op> =
            serde_json::from_str(&json).expect("deserialize snapshot");
        assert_eq!(restored.origin_id(), "a");

        let mut d = tcsb("d", &["d"]);
        d.adopt(restored);

        assert_eq!(
            stable_map(&d)
                .into_iter()
                .filter(|(_, seq)| *seq > 0)
                .collect::<Vec<_>>(),
            stable_map(&a)
                .into_iter()
                .filter(|(_, seq)| *seq > 0)
                .collect::<Vec<_>>(),
            "the joiner installed a different stable version"
        );
        assert_eq!(d.stability().stable_prefix, a.stability().stable_prefix);
        assert_eq!(
            d.stability().delivered,
            a.stability().delivered,
            "the joiner must count the donor's history as delivered, or it \
             would ask for it again and apply it twice"
        );
        assert_eq!(d.stability().retained, a.stability().retained);
        assert_eq!(d.stability().known_replicas, 4, "a, b, c and the joiner");
        assert!(d.matrix_clock.is_valid());
    }

    /// Trap 1 of the design: the joiner installs a stable version it never
    /// witnessed becoming stable, and must never afterwards deliver an
    /// operation at or below it.
    #[test]
    fn an_operation_below_the_adopted_frontier_is_refused() {
        let Session {
            a,
            mut b,
            first_from_b,
        } = seeded_session();

        let mut d = tcsb("d", &["d"]);
        d.adopt(a.snapshot());
        let before = d.stability();

        // Replay of the first operation `b` ever originated. It is stable
        // everywhere, so it was folded into the compacted state the joiner just
        // adopted. `pull` would never return it, but a peer that has not pruned
        // yet — or the duplicate dial phase 1 left open — can.
        d.receive(first_from_b);
        drain(&mut d);

        assert_eq!(
            d.stability().delivered,
            before.delivered,
            "the joiner delivered an operation already folded into the state it adopted"
        );

        // Positive control: the rejection above is about *that* operation being
        // stale, not about the joiner refusing everything from `b`.
        let fresh = send(&mut b, 999);
        d.receive(fresh);
        drain(&mut d);
        assert_eq!(
            d.stability().delivered,
            before.delivered + 1,
            "the joiner refused a genuinely new operation, so the previous \
             assertion proves nothing"
        );
    }

    /// Trap 2 of the design: the joiner's own column starts at zero while every
    /// other column starts at the donor's values, so its first operation must
    /// come out causally *after* the state it adopted, not concurrent with it.
    #[test]
    fn the_joiners_first_operation_is_causally_after_the_adopted_state() {
        let Session { a, .. } = seeded_session();

        let mut d = tcsb("d", &["d"]);
        d.adopt(a.snapshot());
        let adopted = d.last_stable_version.clone();

        let first = send(&mut d, 1);
        assert_eq!(
            first.event().version().partial_cmp(&adopted),
            Some(Ordering::Greater),
            "the joiner's first operation is not causally after the state it \
             adopted: {} vs {adopted}",
            first.event().version()
        );
    }
}
/// Log identity, at the boundary where it is enforced: two `Tcsb` instances
/// pointed at each other either host the same log or refuse each other's
/// traffic, and the refusal is counted rather than silent.
#[cfg(all(test, feature = "serde"))]
mod log_isolation {
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::broadcast::internalizer::Interner;

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct Op(u32);

    fn tcsb(id: &str, members: &[&str], log_id: LogId) -> Tcsb<Op> {
        let mut interner = Interner::new();
        let (idx, _) = interner.intern(id);
        for member in members {
            interner.intern(member);
        }
        Tcsb::new(idx, interner.into_shared(), log_id)
    }

    /// What `Replica::deliver` does, minus the CRDT log.
    fn drain(t: &mut Tcsb<Op>) {
        while t.next_causally_ready().is_some() {
            t.is_stable();
        }
    }

    /// What `Replica::send` does after `Tcsb::send`: advance the origin's own
    /// column, because a local event never goes through the inbox.
    fn send(t: &mut Tcsb<Op>, n: u32) -> EventMessage<Op> {
        let message = t.send(Op(n));
        t.matrix_clock
            .set_by_idx_incremental(t.replica_idx, message.event().version().clone());
        message
    }

    fn shared() -> LogId {
        LogId::from_bytes([0x11; 16])
    }

    fn foreign() -> LogId {
        LogId::from_bytes([0x22; 16])
    }

    #[test]
    fn replicas_hosting_the_same_log_exchange_an_event() {
        let mut a = tcsb("a", &["a", "b"], shared());
        let mut b = tcsb("b", &["a", "b"], shared());

        let message = send(&mut a, 7);
        assert_eq!(message.log_id(), &shared(), "send did not stamp the log id");

        b.receive(message);
        drain(&mut b);

        assert_eq!(b.stability().delivered, 1);
        assert_eq!(b.foreign_log_refusals(), 0);
    }

    #[test]
    fn an_event_from_a_foreign_log_is_refused_and_counted() {
        let mut a = tcsb("a", &["a", "b"], shared());
        let mut b = tcsb("b", &["a", "b"], foreign());

        let before = b.stability();
        b.receive(send(&mut a, 7));

        assert_eq!(
            b.foreign_log_refusals(),
            1,
            "the refusal was not counted, which is the silent-drop failure \
             mode this counter exists to prevent"
        );
        assert_eq!(b.stability(), before, "the receiver's state changed");
        assert!(
            b.next_causally_ready().is_none(),
            "the foreign event reached the inbox"
        );
    }

    #[test]
    fn a_batch_from_a_foreign_log_is_refused_whole() {
        let mut a = tcsb("a", &["a", "b"], shared());
        let mut b = tcsb("b", &["a", "b"], shared());
        send(&mut a, 1);
        send(&mut a, 2);
        let batch = a.pull(b.since());
        assert_eq!(
            batch.batch().events().len(),
            2,
            "the donor's batch is empty, so the refusal below proves nothing"
        );

        let mut c = tcsb("c", &["a", "b", "c"], foreign());
        let before = c.stability();
        c.receive_batch(batch);
        drain(&mut c);

        assert_eq!(c.foreign_log_refusals(), 1, "one batch, one refusal");
        assert_eq!(c.stability(), before, "part of a foreign batch was applied");
    }

    #[test]
    fn a_message_round_trips_with_its_log_id() {
        let mut a = tcsb("a", &["a", "b"], shared());
        let message = send(&mut a, 42);

        let json = serde_json::to_string(&message).expect("serialize message");
        let back: EventMessage<Op> = serde_json::from_str(&json).expect("deserialize message");

        assert_eq!(back.log_id(), message.log_id());
        assert_eq!(back.log_id(), &shared());
    }
}

/// One member table for many logs, at the boundary where the sharing is
/// enforced: two `Tcsb` instances on one node hold one `SharedInterner`, and
/// each grows or re-seats its own clock from it.
#[cfg(all(test, feature = "serde"))]
mod shared_interner {
    use std::sync::Arc;

    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::broadcast::internalizer::Interner;

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct Op(u32);

    fn log_a() -> LogId {
        LogId::from_bytes([0xa1; 16])
    }

    fn log_b() -> LogId {
        LogId::from_bytes([0xb2; 16])
    }

    /// A node: one member table, one `Tcsb` per hosted log, the node's own
    /// id interned first as `Replica::bootstrap` does.
    fn node(id: &str, logs: &[LogId]) -> (SharedInterner, Vec<Tcsb<Op>>) {
        let mut interner = Interner::new();
        let (idx, _) = interner.intern(id);
        let shared = interner.into_shared();
        let tcsbs = logs
            .iter()
            .map(|log| Tcsb::new(idx, Arc::clone(&shared), log.clone()))
            .collect();
        (shared, tcsbs)
    }

    /// What `Replica::deliver` does, minus the CRDT log.
    fn drain(t: &mut Tcsb<Op>) {
        while t.next_causally_ready().is_some() {
            t.is_stable();
        }
    }

    /// What `Replica::send` does after `Tcsb::send`: advance the origin's own
    /// column, because a local event never goes through the inbox.
    fn send(t: &mut Tcsb<Op>, n: u32) -> EventMessage<Op> {
        let message = t.send(Op(n));
        t.matrix_clock
            .set_by_idx_incremental(t.replica_idx, message.event().version().clone());
        message
    }

    #[test]
    fn two_logs_on_one_node_hold_one_member_table() {
        let (shared, tcsbs) = node("n", &[log_a(), log_b()]);

        assert!(
            tcsbs.iter().all(|t| Arc::ptr_eq(&t.interner, &shared)),
            "a log holds a table of its own"
        );
    }

    #[test]
    fn a_member_learnt_through_one_log_gets_a_clock_row_in_the_other() {
        let (_, mut p) = node("p", &[log_a(), log_b()]);
        let (_, mut n) = node("n", &[log_a(), log_b()]);

        // `n` learns `p` through log A: the table interns `p` once, for the
        // whole node.
        n[0].receive(send(&mut p[0], 1));
        drain(&mut n[0]);
        assert_eq!(n[0].stability().delivered, 1);

        // Log B's clock never saw the "new id" signal. It has to have grown a
        // row for `p` all the same, or indexing it here panics.
        n[1].receive(send(&mut p[1], 2));
        drain(&mut n[1]);

        assert_eq!(
            n[1].stability().delivered,
            1,
            "log B did not deliver p's event: its clock had no row for p"
        );
    }

    #[test]
    fn a_log_with_no_history_reseats_itself_after_a_sibling_adopts_a_donor() {
        // A donor with history in log A, ordering [d, x].
        let mut donor = {
            let mut interner = Interner::new();
            let (idx, _) = interner.intern("d");
            interner.intern("x");
            Tcsb::new(idx, interner.into_shared(), log_a())
        };
        send(&mut donor, 1);

        // A joiner hosting A and B, both empty, ordering [n].
        let (shared, mut n) = node("n", &[log_a(), log_b()]);
        n[0].adopt(donor.snapshot());
        assert_eq!(
            lock_interner(&shared).resolver().into_vec(),
            vec!["d".to_string(), "x".to_string(), "n".to_string()],
            "the table was not rebuilt to the donor's ordering"
        );

        // Log B still indexes itself at 0 until it is touched; its first
        // write must come out in the node's ordering.
        let message = send(&mut n[1], 7);

        assert_eq!(n[1].replica_idx, ReplicaIdx(2), "log B kept its old index");
        assert_eq!(message.event().id().origin_id(), "n");
        assert_eq!(
            message.resolver(),
            n[0].matrix_clock.resolver(),
            "log B's message carries a resolver other than the node's"
        );
    }

    #[test]
    fn a_donor_whose_ordering_agrees_is_adopted_without_rebuilding_the_table() {
        // A donor that already knows the joiner: ordering [d, n].
        let mut donor = {
            let mut interner = Interner::new();
            let (idx, _) = interner.intern("d");
            interner.intern("n");
            Tcsb::new(idx, interner.into_shared(), log_a())
        };
        send(&mut donor, 1);

        // A joiner whose table already orders the two the same way, and whose
        // log B has history — a rebuild would be unsound, and none is needed.
        let shared = {
            let mut interner = Interner::new();
            interner.intern("d");
            interner.intern("n");
            interner.into_shared()
        };
        let mut n_a = Tcsb::new(ReplicaIdx(1), Arc::clone(&shared), log_a());
        let mut n_b = Tcsb::new(ReplicaIdx(1), Arc::clone(&shared), log_b());
        send(&mut n_b, 3);
        let table_before = lock_interner(&shared).resolver().clone();

        n_a.adopt(donor.snapshot());

        assert_eq!(
            *lock_interner(&shared).resolver(),
            table_before,
            "the table was rebuilt although the donor's ordering agreed with ours"
        );
        assert_eq!(
            n_a.stability().delivered,
            1,
            "the snapshot was not installed"
        );
        assert_eq!(n_b.stability().delivered, 1, "log B lost its history");
        assert_eq!(n_b.replica_idx, ReplicaIdx(1));
    }
}
