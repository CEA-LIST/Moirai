//! The tentative fence: what a revocation does to work that raced it, and the
//! durable record that makes each fencing attributable afterwards.
//!
//! # The rule, and the one word that decides its shape
//!
//! When a receiver applies `revoke(a)`, `a`'s later operations are refused
//! outright — that is the plain revocation and it is decided at the receiver's
//! own governance heads. An operation `a` issued *concurrently* with the
//! revocation is a different thing: nobody had told `a` anything, and refusing
//! it would destroy honest work for a race it could not have known about. So it
//! is **fenced**: neither applied nor discarded, held, and admitted permanently
//! the moment some surviving member's operation names it as a predecessor.
//!
//! The word that decides the shape is *operational*. The obvious predicate is
//! declarative — "some survivor delivered it before delivering the revocation" —
//! and it is wrong in a way that only shows up under failure: a survivor that
//! delivers the fenced operation and then dies without publishing anything has
//! made a fact nobody can ever prove, so two replicas holding the same log
//! disagree for ever about an operation neither of them can point at. The
//! operational predicate makes the tie a thing that *exists in the log* — one
//! operation naming another by hash — so the evidence travels with the history
//! and every replica that merges the tying operation reaches the same answer.
//! `gm7` is the dying witness, and it is the test that fails against the easy
//! version.
//!
//! `gm7` catches the declarative predicate in its *ideal* form — a delivery
//! anywhere decides, published or not. A declarative implementation restricted
//! to what one replica knows locally is stricter rather than looser, and is
//! caught by `gm5`, `gm6` and `gm13` instead. `gm7` is a safety assertion and
//! sound as one; it is not a completeness one.
//!
//! # What that buys, stated as convergence rather than as a feature
//!
//! A replica that delivered `a`'s work before the revocation reached it does not
//! withdraw it — D2 forbids withdrawal, and a withdrawal is not expressible in
//! this delivery path anyway. So without a fence, that replica and one that
//! applied the revocation first would disagree permanently about `a`'s
//! operation. The fence converges them from the other side: the replica that
//! delivered it goes on writing, its next operation names the delivered
//! operation as a predecessor, and that naming is exactly the tie the fenced
//! replica needs.
//!
//! # The residual, stated as narrowly as it actually is
//!
//! The repair is driven by a survivor *naming* what it delivered, and naming is
//! not the same thing as publishing. A survivor that stops publishing cannot
//! repair the split — that is the obvious case and it is what `gm7` is built
//! around — but it is not the only one. A survivor that goes on publishing and
//! whose operations name nothing repairs nothing either, and it is worse than
//! the dying witness rather than better: the fenced peer holds the operation and
//! everything causally after it from that origin piles up behind it, so its
//! inbox grows with every frame the survivor sends. A verification pass built
//! both shapes and measured the pile growing.
//!
//! Two configurations produce a survivor that does not name. One is a caller
//! passing an empty predecessor list to [`Replica::send_in_context`], which
//! takes the list verbatim; the shipped write path,
//! `moirai_network::GenericNode::apply_op`, passes `causal_frontier()` and so
//! does not. The other is a replica with no [`EventAuthenticator`]: its events
//! have no digest, so `advance_frontier` never records a head and the frontier
//! is empty by construction. A node that reaches the plane through
//! `subscribe_to_plane` always installs one, so that shape is reachable from a
//! hand-built replica and not from a governed deployment.
//!
//! And it is one-way. A send replaces the sender's whole frontier with its own
//! new name, so the chain back to a delivered operation is cut at the *first*
//! silent write and cannot be restored: that survivor writing carefully
//! afterwards still leads nobody back. The repair then has to come from another
//! survivor that delivered the same operation and has not cut its own chain.
//!
//! So the limit is: **a survivor that does not name what it delivered**, and it
//! is permanent for that survivor. That is narrower than "integration-order
//! dependent" and wider than "a witness that stops publishing", and the
//! difference between the two is where the pile-up lives.
//! `a_survivor_that_names_nothing_never_lifts_the_fence_and_the_backlog_grows`
//! in the level-2 suite is where all of this is asserted rather than argued.
//!
//! [`Replica::send_in_context`]: moirai_protocol::replica::Replica::send_in_context
//! [`EventAuthenticator`]: crate::seam::signature::EventAuthenticator
//!
//! # And what it does not buy
//!
//! `gm14`'s limit, asserted rather than repaired: if a quorum revokes *every*
//! member of a partition at once, that partition's in-flight work stays fenced,
//! because a tie from a revoked writer is not a survivor's tie and no survivor
//! remains to offer one. Nothing in D2 recovers that work. Composed with note
//! 10's Proposal A the fenced window is salvageable; alone it is not.

use std::collections::{BTreeMap, BTreeSet};

use moirai_protocol::{clock::version_vector::Seq, event::tag::Tag};

use crate::seam::{hash::Hash, stability::StableFrontier};

/// The most predecessor references one ledger will remember at once.
///
/// # Why a bound
///
/// The ledger records what an arriving operation named *before* knowing whether
/// anything will ever need it, because a tying operation is causally after the
/// operation it ties and therefore always arrives without being deliverable. So
/// the map is speculative by construction and a peer chooses how fast it grows.
///
/// # Why it evicts the oldest, having once refused the newest
///
/// The first version of this bound refused new evidence when it was full, on the
/// ground that evicting an old tie would withdraw evidence a replica had already
/// accepted. That ground turns out not to exist, and the rule it supported was
/// the wrong way round.
///
/// It does not exist because an accepted tie is not in this map. The moment a
/// tie admits an operation, [`FenceLedger::note_survived`] moves that operation
/// into `survived` and drops the evidence that produced it, and every later
/// consultation is answered from `survived` rather than re-derived. So `ties`
/// holds exactly the evidence that has *not* been used, and eviction cannot
/// withdraw an answer already given. `gm5` and `gm7` are the tests that would
/// fail if that stopped being true.
///
/// And refusing was the wrong direction because the rule it implements is
/// monotone in the wrong variable. Evidence is only ever *useful* after some
/// revocation raises a fence over the operation it names, and a revocation
/// arrives late by construction. A full ledger that refuses new evidence is a
/// ledger stocked entirely with references from before any fence existed, which
/// are the least likely to be needed, while every tie that could lift a live
/// fence is turned away. Evicting the oldest keeps the working set on the
/// traffic that a fence can still be raised over.
///
/// Both directions lose evidence that had not been used, so both leave an
/// operation fenced that could have been released — the safe failure at this
/// boundary either way. [`FenceLedger::evicted_ties`] makes it a number somebody
/// can look at rather than a silence.
///
/// # What actually keeps it below the bound
///
/// The map grows with *traffic* and not with fences, because the recording
/// cannot be armed by the first revocation without making the fence verdict
/// depend on integration order — the argument is at `GovPlane::witness` and
/// `gm6` is the test. Three things hold the growth down: a subject's evidence is
/// dropped the moment it survives, every operation is recorded at most once,
/// and [`FenceLedger::prune_stable`] drops everything the model plane's
/// causal-stability frontier has passed. The third is what turns this from a
/// ceiling into a working set: in a cluster where stability advances the ledger
/// holds the unstable window and nothing else, and it reaches this bound only
/// when stability itself has stalled.
pub const MAX_TIES: usize = 65_536;

/// Ties recorded since the last prune before the next stability signal pays for
/// a walk over the ledger.
///
/// [`FenceLedger::prune_stable`] is a scan of the whole map and the frontier
/// advances once per delivered operation in a healthy cluster, so pruning on
/// every signal would put an `O(ties)` walk on the delivery path. The stride
/// makes the amortized cost one comparison per recorded tie, and the ledger can
/// overshoot the frontier by at most this many entries — which is a rounding
/// error against [`MAX_TIES`] and buys back the whole of the walk.
///
/// Note which variable the stride counts. A frontier that advances while
/// nothing new is recorded triggers no prune, and it does not need to: the
/// ledger is not growing, so there is nothing for the bound to be protected
/// from. What needs a prune is evidence arriving, and that is what pays for it.
pub const PRUNE_STRIDE: usize = 1_024;

/// One operation naming another as its causal predecessor.
///
/// The evidence a fence is lifted by. Both halves are needed: the author,
/// because only a *surviving* member's word counts, and the tying operation's
/// own name, because a tie offered by an operation that is itself fenced is
/// worth exactly what that operation is worth, and the ledger has to be able to
/// ask.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tie {
    by: Hash,
    author: String,
}

impl Tie {
    /// The tying operation's own name.
    pub const fn by(&self) -> &Hash {
        &self.by
    }

    /// The display id of the principal that issued the tying operation.
    pub fn author(&self) -> &str {
        &self.author
    }
}

/// What the ledger remembers about one tying operation.
///
/// The author is what the survival predicate reads. The sequence number is what
/// [`FenceLedger::prune_stable`] reads, and it is the tying operation's own
/// position in its author's sequence — not the fenced operation's, which the
/// ledger never learns. That is the conservative of the two: a tie is causally
/// after the operation it names, so a tying operation the frontier has passed
/// has a subject the frontier passed at least as long ago.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Witness {
    author: String,
    seq: Seq,
    arrival: u64,
}

/// One line of the durable fence record.
///
/// # Why an append-only sequence and not a map of outcomes
///
/// Because `gm13` asks that a fencing be attributable *from the log alone*, and
/// a map keyed by outcome answers only what is true now. A fencing has a
/// history — it was fenced under this revocation, and later it survived on that
/// tie — and an auditor reading a replica's governance state after the fact
/// needs both halves. So a decision is appended and never rewritten, and the
/// current answer is the fold of the sequence.
///
/// Every variant carries the [`Tag`], which is the one name both planes share:
/// the model plane puts it on every operation in its log, and an auditor holding
/// only this record can match it against one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FenceEntry {
    /// The gate fenced an operation: its author had been revoked, and the
    /// operation was issued concurrently with that revocation.
    Fenced {
        /// The operation, as the model log names it.
        tag: Tag,
        /// The operation, as another operation would name it.
        subject: Hash,
        /// The display id of the revoked principal that issued it.
        principal: String,
        /// The governance operation that revoked that principal.
        revocation: Hash,
    },
    /// A survivor's operation tied a fenced one, which admits it permanently.
    Survived {
        /// The operation, as the model log names it.
        tag: Tag,
        /// The operation, as another operation would name it.
        subject: Hash,
        /// The display id of the revoked principal that issued it.
        principal: String,
        /// The governance operation that revoked that principal.
        revocation: Hash,
        /// The tying operation's name.
        tie: Hash,
        /// The display id of the principal whose operation tied it.
        witness: String,
    },
}

impl FenceEntry {
    /// The operation this line is about, as the model log names it.
    pub const fn tag(&self) -> &Tag {
        match self {
            Self::Fenced { tag, .. } | Self::Survived { tag, .. } => tag,
        }
    }

    /// The operation this line is about, as another operation would name it.
    pub const fn subject(&self) -> &Hash {
        match self {
            Self::Fenced { subject, .. } | Self::Survived { subject, .. } => subject,
        }
    }

    /// The revoked principal whose work this line is about.
    pub fn principal(&self) -> &str {
        match self {
            Self::Fenced { principal, .. } | Self::Survived { principal, .. } => principal,
        }
    }

    /// The governance operation that revoked that principal.
    pub const fn revocation(&self) -> &Hash {
        match self {
            Self::Fenced { revocation, .. } | Self::Survived { revocation, .. } => revocation,
        }
    }

    /// Whether this line records a survival rather than a fencing.
    pub const fn is_survival(&self) -> bool {
        matches!(self, Self::Survived { .. })
    }
}

/// What one replica remembers about fences: the evidence, and the record.
///
/// Two things that look alike and are not. The *ties* are working memory —
/// bounded, speculative, and of no interest to anybody once the operations they
/// concern have been decided. The *log* is the audit artefact D2's decision (b)
/// asks for, and it is append-only.
#[derive(Clone, Debug, Default)]
pub struct FenceLedger {
    /// Fenced operation's name → the operations that named it, by their own
    /// names.
    ///
    /// `BTreeMap` and not a hash map because two replicas asking the same
    /// question have to walk the evidence in the same order. Nothing in the
    /// predicate below is order-dependent today — it is an existential — but a
    /// verdict that could depend on iteration order is the failure this whole
    /// design keeps refusing, and paying a logarithm to make it impossible is a
    /// better trade than an argument.
    ties: BTreeMap<Hash, BTreeMap<Hash, Witness>>,
    /// Arrival number → the tie it was given to, so that the oldest tie can be
    /// found without a scan.
    ///
    /// A second index rather than a queue of names, because the two operations
    /// this needs to support are "take the oldest" and "remove this exact one",
    /// and a queue can only do the first without leaving tombstones behind that
    /// then need a bound of their own. Every entry here has a live entry in
    /// `ties` and the reverse, which [`FenceLedger::indexes_agree`] asserts in
    /// the builds that run the tests.
    arrivals: BTreeMap<u64, (Hash, Hash)>,
    /// The next arrival number. Monotone, never reused, and never compared
    /// across replicas — it is this replica's insertion order and nothing more.
    next_arrival: u64,
    /// How many ties are stored, kept beside the map because counting it is a
    /// walk and the bound is checked on every record.
    tie_count: usize,
    /// Ties dropped to make room for newer ones. See [`MAX_TIES`].
    evicted_ties: u64,
    /// Ties dropped because the causal-stability frontier had passed them. See
    /// [`FenceLedger::prune_stable`].
    pruned_ties: u64,
    /// `tie_count` at the last prune, so that the walk is paid for once per
    /// [`PRUNE_STRIDE`] recorded ties rather than once per delivered operation.
    ties_at_last_prune: usize,
    /// Operations already recorded as fenced, so the log does not repeat itself
    /// on every pass of the drain.
    fenced: BTreeSet<Hash>,
    /// Operations recorded as having survived. **This is what makes survival
    /// monotone**: once a name is in here the gate answers from it and never
    /// re-derives the tie, so a tying member revoked afterwards cannot withdraw
    /// an acquittal it already gave.
    survived: BTreeSet<Hash>,
    /// The append-only record.
    log: Vec<FenceEntry>,
}

impl FenceLedger {
    /// Remember that `by`, issued by `author` at `seq`, named `subject` as a
    /// predecessor.
    ///
    /// Idempotent: showing the same operation twice, or showing two operations
    /// in either order, leaves the same state. Returns whether the tie was
    /// stored, which is `false` only for a redelivery — a full ledger now makes
    /// room rather than turning the evidence away, and says how often in
    /// [`FenceLedger::evicted_ties`].
    pub fn record_tie(&mut self, subject: Hash, by: Hash, author: &str, seq: Seq) -> bool {
        if self
            .ties
            .get(&subject)
            .is_some_and(|ties| ties.contains_key(&by))
        {
            return false;
        }
        // Room first, and the eviction is allowed to take an entry from this
        // very subject: a subject with many old references is exactly the shape
        // that fills the ledger, and exempting it would make the bound
        // unreachable for the traffic that reaches it.
        if self.tie_count >= MAX_TIES {
            self.evict_oldest();
        }
        // `evict_oldest` frees one entry unless the ledger was already empty,
        // which cannot be true at the bound — but the bound is a constant and a
        // constant can be edited, so the refusal is written rather than assumed.
        if self.tie_count >= MAX_TIES {
            return false;
        }
        let arrival = self.next_arrival;
        self.next_arrival += 1;
        self.ties.entry(subject).or_default().insert(
            by,
            Witness {
                author: author.to_owned(),
                seq,
                arrival,
            },
        );
        self.arrivals.insert(arrival, (subject, by));
        self.tie_count += 1;
        debug_assert!(self.indexes_agree());
        true
    }

    /// Drop the least recently recorded tie. See [`MAX_TIES`].
    fn evict_oldest(&mut self) {
        let Some((_, (subject, by))) = self.arrivals.pop_first() else {
            return;
        };
        if let Some(ties) = self.ties.get_mut(&subject) {
            if ties.remove(&by).is_some() {
                self.tie_count -= 1;
                self.evicted_ties += 1;
            }
            if ties.is_empty() {
                self.ties.remove(&subject);
            }
        }
    }

    /// Forget every tie the model plane's causal-stability frontier has passed.
    ///
    /// # Why this is sound, and it is not an approximation
    ///
    /// A tie is evidence about its *subject*, and evidence about a subject is
    /// only ever read to decide whether that subject — held, fenced, undelivered
    /// — may now be delivered. An operation at or below the causal-stability
    /// frontier has been delivered by every admitted member, so no member is
    /// holding it and no member can fence it: the question this evidence answers
    /// can no longer be asked about it anywhere.
    ///
    /// The ledger does not know where a subject sits, only where the operation
    /// that named it sits, and that is enough by causal downward-closure. A tie
    /// is causally after the operation it names, so every replica that delivered
    /// the tying operation had already delivered its subject; if the tying
    /// operation is stable everywhere then so is its subject, and rather longer.
    ///
    /// What is deliberately *not* pruned is `survived`, `fenced` and the log.
    /// Those are answers already given and the record of them, and monotone
    /// survival is the property that they are never withdrawn. This drops
    /// evidence that was never used and could never be used again.
    ///
    /// Returns how many ties it dropped.
    ///
    /// # Complexity
    /// `O(n)` in the stored ties, paid once per [`PRUNE_STRIDE`] recorded ties.
    pub fn prune_stable(&mut self, frontier: &dyn StableFrontier) -> usize {
        let before = self.tie_count;
        let arrivals = &mut self.arrivals;
        self.ties.retain(|_, ties| {
            ties.retain(|_, witness| {
                let stable = witness.seq <= frontier.stable_seq(&witness.author);
                if stable {
                    arrivals.remove(&witness.arrival);
                }
                !stable
            });
            !ties.is_empty()
        });
        self.tie_count = self.ties.values().map(BTreeMap::len).sum();
        self.ties_at_last_prune = self.tie_count;
        let dropped = before - self.tie_count;
        self.pruned_ties += dropped as u64;
        debug_assert!(self.indexes_agree());
        dropped
    }

    /// Whether enough has been recorded since the last prune to be worth a walk.
    ///
    /// Read under a shared lock before the write lock is taken, which is what
    /// keeps the stability signal off the write path in the common case — see
    /// `PlaneOracle::note_stable`. See [`PRUNE_STRIDE`].
    pub const fn wants_prune(&self) -> bool {
        self.tie_count >= self.ties_at_last_prune + PRUNE_STRIDE
    }

    /// Whether the arrival index still describes exactly the stored ties.
    ///
    /// A `debug_assert` and not a runtime check: every mutation here maintains
    /// both indexes, and the failure mode of one drifting is an eviction that
    /// frees nothing — so the ledger would silently stop honouring its bound
    /// and every subsequent record would be a refusal. Every test in the
    /// workspace runs in a build where this fires.
    ///
    /// Deliberately the `O(1)` half of the invariant and not the whole of it.
    /// This is called from `record_tie`, which a peer calls once per predecessor
    /// reference on the delivery path; walking the ledger here would make a
    /// debug build quadratic in the traffic, which is the shape that makes a
    /// developer turn an assertion off.
    fn indexes_agree(&self) -> bool {
        self.arrivals.len() == self.tie_count
    }

    /// Whether this tie is already on the record.
    ///
    /// Asked before recording so that the repeated paths — the drain, a
    /// governance apply, a redelivery — can answer without taking a write lock.
    /// See `GovPlane::knows_all_ties`.
    pub fn knows_tie(&self, subject: &Hash, by: &Hash) -> bool {
        // Evidence for a subject that has already survived was dropped by
        // `note_survived`, and re-recording it would grow the map back for an
        // answer that is now read off the record.
        //
        // Evidence dropped by `prune_stable` or by an eviction is *not* claimed
        // as known: this answers `false` and the write path records it again,
        // which is right in both cases. A pruned tie's subject is stable, so
        // nothing will ask about it and the re-record costs one entry the next
        // prune takes back; an evicted one is evidence a live fence may need.
        self.survived.contains(subject)
            || self
                .ties
                .get(subject)
                .is_some_and(|ties| ties.contains_key(by))
    }

    /// Whether some operation this ledger has seen ties `subject` on evidence a
    /// live membership accepts.
    ///
    /// `admits` is asked about a principal's *display id* and answers whether
    /// that principal writes model operations at this replica right now. The
    /// walk is transitive on purpose: an operation that is itself fenced but has
    /// already survived is as good a witness as an unfenced one, and an
    /// operation that is fenced and has *not* survived is worth nothing, so the
    /// search follows the chain of names until it reaches somebody the
    /// membership admits or runs out of evidence.
    ///
    /// Terminates because it never visits a name twice, and the visited set is
    /// bounded by the ledger.
    pub fn tied_by_survivor<F>(&self, subject: &Hash, admits: &F) -> Option<Tie>
    where
        F: Fn(&str) -> bool,
    {
        let mut seen = BTreeSet::new();
        let mut frontier = vec![*subject];
        while let Some(name) = frontier.pop() {
            if !seen.insert(name) {
                continue;
            }
            let Some(ties) = self.ties.get(&name) else {
                continue;
            };
            for (by, witness) in ties {
                if admits(&witness.author) || self.survived.contains(by) {
                    return Some(Tie {
                        by: *by,
                        author: witness.author.clone(),
                    });
                }
                frontier.push(*by);
            }
        }
        None
    }

    /// Whether this operation has already been admitted by a tie.
    pub fn has_survived(&self, subject: &Hash) -> bool {
        self.survived.contains(subject)
    }

    /// Append a fencing, unless this operation is already on the record.
    ///
    /// The drain re-asks the gate about every held operation on every pass, so
    /// without the guard one fenced operation would write a line per pass and
    /// the record would measure retry frequency rather than governance.
    pub fn note_fenced(&mut self, entry: FenceEntry) {
        if self.fenced.insert(*entry.subject()) {
            self.log.push(entry);
        }
    }

    /// Append a survival, unless this operation is already on the record, and
    /// make the admission permanent.
    ///
    /// The evidence that produced it is dropped in the same move, and that is
    /// safe rather than thrifty: an operation naming this one gets its answer
    /// from [`FenceLedger::has_survived`], which the transitive walk consults
    /// directly, so the tie it was derived from is never read again. It is the
    /// one prune this ledger can make without weakening anything.
    pub fn note_survived(&mut self, entry: FenceEntry) {
        if self.survived.insert(*entry.subject()) {
            if let Some(spent) = self.ties.remove(entry.subject()) {
                self.tie_count -= spent.len();
                for witness in spent.values() {
                    self.arrivals.remove(&witness.arrival);
                }
            }
            self.log.push(entry);
            debug_assert!(self.indexes_agree());
        }
    }

    /// The append-only record, oldest line first.
    ///
    /// What `gm13` reads. An auditor holding this and nothing else can say who
    /// was fenced, under which revocation, and on which tie each fencing was
    /// lifted.
    pub fn log(&self) -> &[FenceEntry] {
        &self.log
    }

    /// Predecessor references dropped to make room, because [`MAX_TIES`] was
    /// reached.
    ///
    /// Zero everywhere it matters. A number above zero says this replica may be
    /// holding work a tie would have released, and is the one observable that
    /// distinguishes a fence nobody can lift from a fence nobody has tried to.
    /// It also says something about the *model* plane: the prune behind the
    /// stability frontier keeps this at zero in any cluster where stability
    /// advances, so an eviction means stability has stalled.
    pub const fn evicted_ties(&self) -> u64 {
        self.evicted_ties
    }

    /// Predecessor references dropped because the stability frontier had passed
    /// them. See [`FenceLedger::prune_stable`].
    ///
    /// Healthy, and the counterpart of [`FenceLedger::evicted_ties`]: this is
    /// evidence that provably could never be read again, and that one is
    /// evidence that could have been. Counting them apart is what lets an
    /// operator tell a ledger that is keeping up from one that is overflowing.
    pub const fn pruned_ties(&self) -> u64 {
        self.pruned_ties
    }

    /// Distinct operations this ledger has ever fenced.
    ///
    /// Counted off the guard set rather than by walking [`FenceLedger::log`],
    /// because the caller is `/api/metrics` and a replica polled once a second
    /// must not pay a walk over an append-only record that only grows. The two
    /// answers agree by construction: `note_fenced` appends exactly when it
    /// inserts here.
    pub fn fenced_count(&self) -> usize {
        self.fenced.len()
    }

    /// How many of those a survivor's tie has since lifted.
    ///
    /// Beside [`FenceLedger::fenced_count`] and never subtracted from it: the
    /// difference is the work this replica is still holding on a revocation,
    /// which is the number an operator watching a fence heal is looking at.
    pub fn survived_count(&self) -> usize {
        self.survived.len()
    }

    /// How many predecessor references are stored. See [`MAX_TIES`].
    pub const fn tie_count(&self) -> usize {
        self.tie_count
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::seam::hash::HASH_LEN;
    use moirai_protocol::{
        broadcast::internalizer::Interner,
        clock::version_vector::Seq,
        event::id::EventId,
        event::lamport::Lamport,
        replica::{ReplicaId, ReplicaIdx},
    };

    fn hash(tag: u8) -> Hash {
        Hash::from_bytes([tag; HASH_LEN])
    }

    /// A distinct name per index, for the tests that need more of them than a
    /// byte can spell. Disjoint from [`hash`]'s range by the marker in the last
    /// four bytes, so a test can mix the two without a collision deciding it.
    fn hash_n(n: u32) -> Hash {
        let mut bytes = [0u8; HASH_LEN];
        bytes[..4].copy_from_slice(&n.to_be_bytes());
        bytes[HASH_LEN - 4..].copy_from_slice(&[0x5A; 4]);
        Hash::from_bytes(bytes)
    }

    fn tag(id: &str) -> Tag {
        let mut interner = Interner::new();
        let (idx, _) = interner.intern(&ReplicaId(id.to_owned()));
        debug_assert_eq!(idx, ReplicaIdx(0));
        Tag::new(
            EventId::new(idx, 1 as Seq, interner.resolver().clone()),
            Lamport::new(1),
        )
    }

    fn fenced(subject: Hash, principal: &str) -> FenceEntry {
        FenceEntry::Fenced {
            tag: tag(principal),
            subject,
            principal: principal.to_owned(),
            revocation: hash(0xEE),
        }
    }

    /// Everybody survives, which is the membership a healthy cluster has.
    fn anyone(_: &str) -> bool {
        true
    }

    /// Nobody survives, which is `gm14`'s mass revocation seen from the ledger.
    fn nobody(_: &str) -> bool {
        false
    }

    /// A frontier that answers one member and nobody else, which is what a
    /// prune test needs in order to say *which* evidence went.
    struct FrontierOf<'a>(&'a [(&'a str, Seq)]);

    impl StableFrontier for FrontierOf<'_> {
        fn stable_seq(&self, id: &str) -> Seq {
            self.0
                .iter()
                .find(|(who, _)| *who == id)
                .map_or(0, |(_, seq)| *seq)
        }
    }

    #[test]
    fn a_tie_from_a_survivor_lifts_a_fence_and_one_from_nobody_does_not() {
        let mut ledger = FenceLedger::default();
        assert!(ledger.record_tie(hash(1), hash(2), "left", 1));
        assert_eq!(
            ledger.tied_by_survivor(&hash(1), &anyone).map(|t| *t.by()),
            Some(hash(2))
        );
        assert!(ledger.tied_by_survivor(&hash(1), &nobody).is_none());
        assert!(ledger.tied_by_survivor(&hash(9), &anyone).is_none());
    }

    /// The transitive case: the only operation naming the fenced one was itself
    /// issued by a revoked writer, and is itself fenced. It is worth nothing
    /// until it survives, and worth everything afterwards.
    #[test]
    fn a_tie_offered_by_a_fenced_operation_counts_only_once_that_one_survives() {
        let mut ledger = FenceLedger::default();
        ledger.record_tie(hash(1), hash(2), "revoked-b", 1);
        ledger.record_tie(hash(2), hash(3), "revoked-c", 1);
        let live = |id: &str| id == "left";
        assert!(
            ledger.tied_by_survivor(&hash(1), &live).is_none(),
            "a chain of revoked writers vouching for one another admitted work"
        );

        ledger.note_survived(FenceEntry::Survived {
            tag: tag("revoked-b"),
            subject: hash(2),
            principal: "revoked-b".to_owned(),
            revocation: hash(0xEE),
            tie: hash(3),
            witness: "left".to_owned(),
        });
        assert_eq!(
            ledger.tied_by_survivor(&hash(1), &live).map(|t| *t.by()),
            Some(hash(2)),
            "an operation that has itself survived is as good a witness as any"
        );
    }

    /// A cycle in the evidence — which a Byzantine pair could construct — must
    /// terminate rather than recurse.
    #[test]
    fn evidence_that_names_itself_in_a_circle_terminates() {
        let mut ledger = FenceLedger::default();
        ledger.record_tie(hash(1), hash(2), "revoked-b", 1);
        ledger.record_tie(hash(2), hash(1), "revoked-a", 1);
        assert!(ledger.tied_by_survivor(&hash(1), &nobody).is_none());
    }

    #[test]
    fn the_record_is_written_once_however_often_the_gate_is_asked() {
        let mut ledger = FenceLedger::default();
        for _ in 0..5 {
            ledger.note_fenced(fenced(hash(1), "revoked-a"));
        }
        assert_eq!(ledger.log().len(), 1);
        assert!(!ledger.log()[0].is_survival());
        assert_eq!(ledger.log()[0].principal(), "revoked-a");
        assert_eq!(ledger.log()[0].revocation(), &hash(0xEE));
    }

    #[test]
    fn a_survival_is_permanent_and_the_record_keeps_both_halves() {
        let mut ledger = FenceLedger::default();
        ledger.note_fenced(fenced(hash(1), "revoked-a"));
        ledger.note_survived(FenceEntry::Survived {
            tag: tag("revoked-a"),
            subject: hash(1),
            principal: "revoked-a".to_owned(),
            revocation: hash(0xEE),
            tie: hash(2),
            witness: "left".to_owned(),
        });
        assert!(ledger.has_survived(&hash(1)));
        assert_eq!(
            ledger.log().len(),
            2,
            "the record has to carry the fencing as well as its lifting, or an \
             auditor cannot say what happened"
        );
    }

    #[test]
    fn a_redelivered_tie_is_not_a_second_tie() {
        let mut ledger = FenceLedger::default();
        assert!(ledger.record_tie(hash(1), hash(2), "left", 1));
        assert!(!ledger.record_tie(hash(1), hash(2), "left", 1));
        assert_eq!(ledger.tie_count(), 1);
        assert_eq!(ledger.evicted_ties(), 0);
    }

    /// A full ledger still honours a tie that arrives now.
    ///
    /// This is the direction the bound used to fail in, and the failure was not
    /// a matter of degree: a refusing bound turns away *every* later tie, so a
    /// revocation raised after the ledger filled could never be lifted by
    /// anything, however honest. The evidence that fills a ledger is the
    /// evidence recorded before any fence existed; the evidence that lifts one
    /// always arrives afterwards.
    ///
    /// Filled with real entries rather than by winding a counter, because what
    /// is being asserted is that eviction frees a slot — and a counter wound to
    /// the bound with an empty map would let an implementation that evicts
    /// nothing pass.
    ///
    /// Falsified by: refusing the new tie, or evicting something other than the
    /// oldest.
    #[test]
    fn the_bound_evicts_the_oldest_and_still_honours_a_new_tie() {
        let mut ledger = FenceLedger::default();
        for n in 0..MAX_TIES as u32 {
            assert!(ledger.record_tie(hash_n(n), hash(0xB0), "old", 1));
        }
        assert_eq!(ledger.tie_count(), MAX_TIES);
        assert_eq!(ledger.evicted_ties(), 0, "the bound was reached too early");

        // A fence raised now, over work named by a tie that arrives now.
        let fresh = hash(0xF0);
        assert!(
            ledger.record_tie(fresh, hash(0xF1), "left", 2),
            "a full ledger turned away the only evidence that could lift a fence"
        );
        assert_eq!(
            ledger.tied_by_survivor(&fresh, &anyone).map(|t| *t.by()),
            Some(hash(0xF1)),
            "the new tie was counted as stored and then could not be read back"
        );
        assert_eq!(
            ledger.evicted_ties(),
            1,
            "the bound made room without saying"
        );
        assert_eq!(ledger.tie_count(), MAX_TIES, "the bound was exceeded");
        assert!(
            ledger.tied_by_survivor(&hash_n(0), &anyone).is_none(),
            "the eviction took something other than the oldest tie"
        );
        assert!(
            ledger.tied_by_survivor(&hash_n(1), &anyone).is_some(),
            "the eviction took more than it needed to"
        );
    }

    /// Eviction may take evidence, and may never take an answer.
    ///
    /// The argument the eviction rule rests on, asserted rather than left in a
    /// doc comment: a tie that has admitted an operation is not in the evidence
    /// map at all — `note_survived` moved the operation into `survived` and
    /// dropped it — so overflowing the ledger cannot withdraw an acquittal, and
    /// cannot break a chain that runs through one.
    ///
    /// Falsified by: an eviction that reached into `survived`, or a
    /// `tied_by_survivor` that re-derived a survival from evidence instead of
    /// reading it off the record.
    #[test]
    fn an_acquittal_survives_the_bound_being_reached() {
        let mut ledger = FenceLedger::default();
        // `hash(2)` was fenced and has since survived on a tie from `left`.
        ledger.record_tie(hash(2), hash(3), "left", 1);
        ledger.note_survived(FenceEntry::Survived {
            tag: tag("revoked-b"),
            subject: hash(2),
            principal: "revoked-b".to_owned(),
            revocation: hash(0xEE),
            tie: hash(3),
            witness: "left".to_owned(),
        });
        // And `hash(1)` is fenced, named only by `hash(2)`, whose author is
        // revoked — so the chain runs through the acquittal above.
        ledger.record_tie(hash(1), hash(2), "revoked-b", 1);
        let live = |id: &str| id == "left";
        assert_eq!(
            ledger.tied_by_survivor(&hash(1), &live).map(|t| *t.by()),
            Some(hash(2))
        );

        for n in 0..MAX_TIES as u32 {
            ledger.record_tie(hash_n(n), hash(0xB0), "old", 1);
        }
        assert!(
            ledger.evicted_ties() > 0,
            "the ledger never reached its bound"
        );
        assert!(
            ledger.has_survived(&hash(2)),
            "an eviction withdrew an acquittal already given"
        );
        assert_eq!(
            ledger.log().len(),
            1,
            "the durable record is not a buffer and nothing may evict from it"
        );
    }

    /// The frontier takes the evidence it has passed and leaves the rest.
    ///
    /// A tie is filed under the *subject* and carries the tying operation's own
    /// position, so the prune has to read the value rather than the key. Two
    /// authors and two frontiers, so that a prune keyed on the wrong one — or on
    /// nothing at all — shows up as the wrong survivors rather than as a count.
    ///
    /// Falsified by: pruning nothing, pruning everything, pruning by an author
    /// the frontier said nothing about, or a prune that reaches past the
    /// evidence into the answers.
    #[test]
    fn the_frontier_takes_the_evidence_it_has_passed_and_leaves_the_rest() {
        let mut ledger = FenceLedger::default();
        for seq in 1..=5 {
            ledger.record_tie(hash_n(seq as u32), hash(0xA0 + seq as u8), "a", seq);
        }
        ledger.record_tie(hash_n(9), hash(0xB9), "b", 9);
        assert_eq!(ledger.tie_count(), 6);

        // An acquittal already given, sitting well below the frontier the prune
        // is about to be handed. It is an *answer*, not evidence, and the prune
        // may not reach it — monotone survival is the property that no
        // bookkeeping ever withdraws one.
        ledger.note_fenced(fenced(hash(0xD0), "revoked-a"));
        ledger.note_survived(FenceEntry::Survived {
            tag: tag("revoked-a"),
            subject: hash(0xD0),
            principal: "revoked-a".to_owned(),
            revocation: hash(0xEE),
            tie: hash(0xD1),
            witness: "a".to_owned(),
        });

        // `a` is stable to 3; `b` is not in the frontier at all, which reads as
        // nothing of `b`'s being stable.
        let dropped = ledger.prune_stable(&FrontierOf(&[("a", 3)]));

        assert_eq!(dropped, 3, "the prune took the wrong number of ties");
        assert_eq!(ledger.tie_count(), 3);
        assert_eq!(ledger.pruned_ties(), 3);
        for seq in 1..=3 {
            assert!(
                ledger.tied_by_survivor(&hash_n(seq), &anyone).is_none(),
                "evidence at sequence {seq} is below the frontier and was kept"
            );
        }
        for seq in 4..=5 {
            assert!(
                ledger.tied_by_survivor(&hash_n(seq), &anyone).is_some(),
                "evidence at sequence {seq} is above the frontier and was taken"
            );
        }
        assert!(
            ledger.tied_by_survivor(&hash_n(9), &anyone).is_some(),
            "a principal the frontier says nothing about had its evidence taken"
        );
        assert_eq!(
            ledger.evicted_ties(),
            0,
            "a prune is not an eviction and the two must not share a counter"
        );
        assert!(
            ledger.has_survived(&hash(0xD0)),
            "the prune reached past the evidence and withdrew an acquittal"
        );
        assert_eq!(
            ledger.log().len(),
            2,
            "the prune took lines out of the durable record"
        );

        // And a second prune at the same frontier is a no-op, which is what
        // makes the signal safe to send on every advance.
        assert_eq!(ledger.prune_stable(&FrontierOf(&[("a", 3)])), 0);
    }

    /// The walk is paid for once per [`PRUNE_STRIDE`] recorded ties, and the
    /// question that decides it is answerable under a shared lock.
    #[test]
    fn a_prune_is_asked_for_only_once_the_evidence_has_grown() {
        let mut ledger = FenceLedger::default();
        assert!(!ledger.wants_prune(), "an empty ledger asked for a walk");
        for n in 0..PRUNE_STRIDE as u32 - 1 {
            ledger.record_tie(hash_n(n), hash(0xB0), "a", 1);
        }
        assert!(!ledger.wants_prune());
        ledger.record_tie(hash_n(PRUNE_STRIDE as u32), hash(0xB0), "a", 1);
        assert!(ledger.wants_prune());

        // A prune that frees nothing still resets the stride, or a ledger whose
        // evidence is all above the frontier would ask for a walk on every
        // delivered operation for ever.
        ledger.prune_stable(&FrontierOf(&[]));
        assert!(!ledger.wants_prune());
    }
}
