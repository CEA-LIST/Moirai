//! The seam between the two planes: one question, two answers, and a default
//! that changes nothing.

use std::fmt::Debug;

use crate::{
    event::{id::EventId, lamport::Lamport},
    governance::{gref::Gref, hash::Hash, signature::Authorship, stability::StableFrontier},
    replica::{ReplicaId, ReplicaIdOwned},
};

/// What the delivery path is allowed to do with an operation.
///
/// Two values and no third, and the missing third is the point. `Tcsb::is_valid`
/// already has a *drop* verdict, and a drop at the plane boundary would destroy
/// honest work over transient governance lag — the same silent-drop behaviour
/// D2 exists to stop reproducing. So the oracle can delay an operation and it
/// can let it through, and it has no way to spell "discard".
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Admission {
    /// Deliver as usual. The governance context, if any was declared, is
    /// resolved and the writer is authorised under it.
    Admit,
    /// Keep the operation, deliver nothing, and ask again later.
    ///
    /// A held operation is retained, not rejected: the reason it is held —
    /// a governance prefix not yet applied, or a fence awaiting a survivor's
    /// tie — is one that later evidence can lift. Whoever holds it owes it a
    /// retry, which is why `Tcsb` gains a drain rather than only a buffer.
    Hold,
}

impl Admission {
    /// Whether the delivery path may proceed.
    ///
    /// Reads as a predicate at the one call site that matters, which is the
    /// widened causal-readiness test.
    pub const fn is_admit(self) -> bool {
        matches!(self, Self::Admit)
    }

    /// Whether the operation must be kept back for a later retry.
    pub const fn is_hold(self) -> bool {
        matches!(self, Self::Hold)
    }
}

/// Everything the gate is allowed to see about an operation.
///
/// # Why a struct and not `&Event<O>`
///
/// Three reasons, in descending order of how much they matter.
///
/// The gate never reads model content, which is a design rule of D2 and is here
/// enforced by the type rather than by a comment: there is no payload in this
/// struct to read. An oracle that wanted one could not ask.
///
/// It keeps the trait free of the operation type. `Tcsb<O>` would otherwise
/// need `Box<dyn AdmissionOracle<O>>`, and every crate holding an oracle would
/// inherit the model's type parameter for no benefit — the governance plane is
/// shared by logs of *different* types and that is the whole claim of D2.
///
/// And it survives the fields arriving later. The gref and the predecessor list
/// land on `Event` in M2; a request built from borrowed parts absorbs that
/// without changing the trait's signature.
#[derive(Clone, Copy, Debug)]
pub struct AdmissionRequest<'a> {
    origin: &'a EventId,
    gref: &'a Gref,
    predecessors: &'a [Hash],
    authorship: Authorship,
    bootstrap: bool,
    lamport: Lamport,
    digest: Option<Hash>,
}

impl<'a> AdmissionRequest<'a> {
    /// Borrow the governance-visible half of an operation.
    ///
    /// The two answers a request also carries — who proved to have written it,
    /// and whether the writer is one of this replica's own bootstrap members —
    /// are added by [`AdmissionRequest::with_authorship`] and
    /// [`AdmissionRequest::from_bootstrap`] rather than being parameters here.
    /// A builder that gets forgotten is normally a defect waiting to happen, and
    /// it is not one at this boundary: both defaults are the answer that
    /// *refuses*, so a caller that omits either produces a hold a test can see
    /// rather than an admission nobody notices.
    pub fn new(origin: &'a EventId, gref: &'a Gref, predecessors: &'a [Hash]) -> Self {
        Self {
            origin,
            gref,
            predecessors,
            authorship: Authorship::Unproven,
            bootstrap: false,
            lamport: Lamport::new(0),
            digest: None,
        }
    }

    /// Record the operation's Lamport stamp.
    ///
    /// Not part of any decision the gate makes: it is here so that a plane
    /// writing a durable fence record can name the operation by
    /// [`crate::event::tag::Tag`], which is the origin, the sequence number and
    /// this. An audit reading that record needs a name it can match against a
    /// log entry, and the tag is the only name both planes already share.
    #[must_use]
    pub const fn with_lamport(mut self, lamport: Lamport) -> Self {
        self.lamport = lamport;
        self
    }

    /// Record the identity another operation would name this one by.
    ///
    /// Computed by the authenticator at the frame boundary; see
    /// [`crate::governance::signature::EventAuthenticator::digest`]. `None` is
    /// the answer for a replica that cannot hash, and the gate treats it as
    /// "this operation can neither tie nor be tied" rather than as a permission.
    #[must_use]
    pub const fn with_digest(mut self, digest: Option<Hash>) -> Self {
        self.digest = digest;
        self
    }

    /// Record what the delivery path established about the writer.
    #[must_use]
    pub const fn with_authorship(mut self, authorship: Authorship) -> Self {
        self.authorship = authorship;
        self
    }

    /// Record whether the writer is one of this replica's bootstrap members.
    ///
    /// The static member list a replica is bootstrapped with is D2's one stated
    /// exemption from governance — the founders are in the stability denominator
    /// before any governance operation exists, because `Replica::bootstrap`
    /// builds the matrix clock from that list. The gate needs to know it for the
    /// same reason the denominator does: refusing a founder's operations while
    /// counting its column would be the two halves of the boundary answering
    /// differently about one writer.
    ///
    /// It is a property of the *receiver*, not of the operation, which is why it
    /// is supplied here and not read off the wire. A peer cannot claim it.
    #[must_use]
    pub const fn from_bootstrap(mut self, bootstrap: bool) -> Self {
        self.bootstrap = bootstrap;
        self
    }

    /// Who issued the operation, and where it sits in that origin's sequence.
    ///
    /// The sequence number is not incidental. Holding one operation from an
    /// origin obliges a replica to hold that origin's whole suffix, or a third
    /// replica syncing through the holder receives a gap it can never close,
    /// and the gate needs the sequence number to know what a suffix is.
    pub const fn origin(&self) -> &EventId {
        self.origin
    }

    /// The governance cut the writer declared it was issuing under.
    pub const fn gref(&self) -> &Gref {
        self.gref
    }

    /// The model-plane operations this one names as its causal predecessors.
    ///
    /// Predecessor hashes rather than a version vector, because the revocation
    /// fence's survival rule is operational: a fenced operation is accepted
    /// once some survivor's operation *ties* it into the DAG by naming it here.
    /// A signed version vector authenticates an equivocation after the fact; a
    /// predecessor hash is evidence that travels with the log.
    pub const fn predecessors(&self) -> &[Hash] {
        self.predecessors
    }

    /// What the delivery path established about who wrote the operation.
    ///
    /// Checked once, at the frame boundary, and carried here — see
    /// [`crate::governance::signature::Authorship`] for why it is not
    /// recomputed at every consultation of the gate.
    pub const fn authorship(&self) -> Authorship {
        self.authorship
    }

    /// Whether the writer is one of the receiver's bootstrap members. See
    /// [`AdmissionRequest::from_bootstrap`].
    pub const fn is_bootstrap(&self) -> bool {
        self.bootstrap
    }

    /// The operation's Lamport stamp. See [`AdmissionRequest::with_lamport`].
    pub const fn lamport(&self) -> Lamport {
        self.lamport
    }

    /// What another operation would name this one by, if this replica can
    /// compute it. See [`AdmissionRequest::with_digest`].
    pub const fn digest(&self) -> Option<Hash> {
        self.digest
    }
}

/// The question the delivery path asks the governance plane.
///
/// Implemented in `moirai-governance`, which maps its own richer verdict —
/// admitted, awaiting a governance prefix, fenced — onto the two answers above.
/// That mapping is the whole of the dependency between the crates, and it runs
/// in one direction only.
///
/// # `Debug` is required
///
/// Because `Tcsb` derives it, and a replica whose gate cannot be printed is a
/// replica that cannot be debugged from a test failure.
///
/// # `Send` and `Sync` are required
///
/// Because the v0.7 node runs each hosted log on a thread of its own
/// (`moirai-network`'s `GenericNode::run`), and a `Tcsb` holding its gate has
/// to move there with it, and replicas are read from several threads at once.
pub trait AdmissionOracle: Debug + Send + Sync {
    /// Decide one operation.
    ///
    /// Must be pure with respect to the request: the same request against the
    /// same governance state has to give the same answer, or the drain that
    /// retries held operations turns into a source of nondeterminism. Answering
    /// differently *after* governance state changes is exactly the point.
    fn verdict(&self, request: &AdmissionRequest<'_>) -> Admission;

    /// Decide one *principal*: may this replica's stability denominator include
    /// it?
    ///
    /// A different question from [`AdmissionOracle::verdict`], asked at a
    /// different place, and the two are deliberately not folded together. The
    /// verdict is about an operation and its answer is about delivery; this is
    /// about an identity and its answer is about whose acknowledgement the
    /// stable frontier waits for. An operation can be perfectly deliverable
    /// while its author belongs in nobody's denominator, which is exactly the
    /// audit replica.
    ///
    /// # Required rather than defaulted
    ///
    /// A default of `true` here would be a door that opens by omission: every
    /// oracle written later would admit every principal it never thought about,
    /// and the failure is silent — the frontier stalls behind a stranger and
    /// nothing anywhere says why. So every implementation answers, and the
    /// always-admit implementation answers `true` in one visible line.
    ///
    /// `id` is the interned replica id, which under D2 is a public key's
    /// display form rather than a name anybody may claim.
    fn admits_principal(&self, id: &ReplicaId) -> bool;

    /// Decide whether the governance plane has an *opinion* about a principal
    /// at all.
    ///
    /// A third question, and it is not the negation of either other one.
    /// [`AdmissionOracle::admits_principal`] answers `false` for two entirely
    /// different situations that the fold deliberately reports alike — a
    /// principal the cluster revoked, and a principal the cluster has never
    /// heard of — and for the denominator the difference is decisive.
    ///
    /// A principal nobody has ever governed may still be in the stability
    /// denominator, because on this branch the static bootstrap member list is a
    /// stated exemption from governance: the founders count whether or not G
    /// approved them, and `gm4b` records exactly that. A principal the cluster
    /// *revoked* may not. Its row stops advancing at the instant of the
    /// revocation — its later operations are held from then on, so nothing ever
    /// updates it again — and a counted row that can never advance pins the
    /// column-wise minimum for the rest of the session, which ends compaction
    /// for every member.
    ///
    /// So the two together say: demote a counted row when the plane refuses the
    /// principal *and* has decided about it. Neither half alone is safe —
    /// demoting on refusal alone repeals the bootstrap exemption, and never
    /// demoting freezes the frontier on the first revocation.
    ///
    /// # Why `false` is the default and not a required answer
    ///
    /// Unlike [`AdmissionOracle::admits_principal`], the answer that arrives by
    /// omission here is the one that changes nothing: an oracle that says it
    /// governs nobody never demotes anybody, which is the behaviour every
    /// replica in this workspace had before the mask could move downwards.
    fn governs_principal(&self, _id: &ReplicaId) -> bool {
        false
    }

    /// Decide whether a principal belongs in this replica's stability
    /// denominator, which is not the same question as whether it may write
    /// here yet.
    ///
    /// DT.40, rule R1m. A principal the cluster has invited to a writing role
    /// and not yet approved may already be writing: its operations are held
    /// until the approval and released by it. If the frontier may pass what
    /// that principal had seen while it waits, a released write is delivered
    /// below operations already folded as stable, and a copy that arrives
    /// after the frontier moved is dropped as stale before the gate sees it.
    /// Counting the invitee keeps every frontier behind it until its first
    /// operation is delivered here or an effective withdrawal removes it.
    ///
    /// Defaults to [`AdmissionOracle::admits_principal`], the denominator
    /// every oracle had before this method existed.
    fn counts_principal(&self, id: &ReplicaId) -> bool {
        self.admits_principal(id)
    }

    /// The principals every governed log must hold a row for, whether or not
    /// this replica has heard from them yet.
    ///
    /// A counted principal with no matrix-clock row constrains nothing, and a
    /// row is otherwise created only when a frame from or about that principal
    /// arrives, by which time the frontier may have passed what it had seen.
    /// `Tcsb::refresh_denominator` gives every id listed here a row. Empty by
    /// default: an oracle with no governance plane names nobody.
    fn pending_principals(&self) -> Vec<ReplicaIdOwned> {
        Vec::new()
    }

    /// Whether `id` must hold an issue witness before its first operation in
    /// a log (DT.40, the readiness contract).
    ///
    /// `false` by default, and on a plane with no pinned roster, so that every
    /// existing deployment and test issues exactly as before. A governed node
    /// that pins its roster answers `true` for every principal outside it.
    fn issue_witness_required(&self, _id: &ReplicaId) -> bool {
        false
    }

    /// Whether the governance cut `gref` names, folded, counts `id` in the
    /// stability denominator (DT.40, the readiness contract).
    ///
    /// Asked about the declared cut of a delivered marker, or about a
    /// transfer's verified donor heads. `false` by default and for a cut this
    /// replica cannot fold.
    fn counts_at(&self, _gref: &Gref, _id: &ReplicaId) -> bool {
        false
    }

    /// Show the plane an operation, without asking anything about it.
    ///
    /// The fourth question, and it is not a question at all: it is the delivery
    /// path handing the plane the one thing the plane cannot see for itself,
    /// which is what an arriving operation says about *other* operations. A
    /// revocation fence is lifted when a surviving member's operation names the
    /// fenced one as a predecessor, and that naming has to be recorded when the
    /// tying operation *arrives* rather than when it is delivered — because a
    /// tying operation is causally after the operation it ties, so it can never
    /// be delivered first. Waiting for delivery would be a deadlock dressed as a
    /// rule.
    ///
    /// # `&self`, and what the implementation is therefore allowed to do
    ///
    /// This records. It is the one method on this trait that changes the plane,
    /// and it takes `&self` because the delivery path holds the gate as a shared
    /// value that N model logs read at once — see the type this trait is
    /// implemented on in `moirai-governance`. What it records is monotone and
    /// idempotent: a set of "this operation named that one", never removed, so
    /// showing the same operation twice says nothing new and showing it in a
    /// different order says the same thing.
    ///
    /// Called once per arriving operation and once per pass over an operation
    /// still waiting, so an implementation that is expensive here is expensive
    /// on the hot path. The default does nothing, which is the whole cost for
    /// every replica with no governance plane.
    fn witness(&self, _request: &AdmissionRequest<'_>) {}

    /// Tell the plane how far the model plane's causal-stability frontier has
    /// moved, so that it can forget what the frontier has passed.
    ///
    /// The fifth method, and the only one that flows information *towards* the
    /// plane about the model log rather than about one operation. What it
    /// enables is stated at [`StableFrontier`]: everything a plane remembers
    /// speculatively — a predecessor reference recorded before any revocation
    /// existed to make it matter — is spent once the operation it concerns has
    /// been delivered by every admitted member, because nobody can be holding
    /// what everybody has delivered.
    ///
    /// # `&self`, and when it is called
    ///
    /// `&self` for the reason [`AdmissionOracle::witness`] gives: the gate is a
    /// shared value that N model logs read at once. Called from
    /// [`crate::broadcast::tcsb::IsTcsb::is_stable`] and only when the frontier
    /// actually advanced, which is the same condition that already drives
    /// `prune_outbox` — so an implementation pays nothing on a delivery that
    /// stabilises nothing, and the default pays nothing ever.
    ///
    /// This is a hint and not an instruction. An implementation may forget
    /// nothing at all and still be correct; what it may not do is treat the
    /// frontier as permission to withdraw an answer it has already given.
    fn note_stable(&self, _frontier: &dyn StableFrontier) {}
}

/// The oracle a replica has when nobody has given it one.
///
/// This is what keeps the existing test suite an honest guard rail rather than
/// a formality: with the default in place the delivery path takes the same
/// branch it took before the gate existed, so a regression in the surrounding
/// machinery fails a test instead of hiding behind a governance decision.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AlwaysAdmit;

impl AdmissionOracle for AlwaysAdmit {
    fn verdict(&self, _request: &AdmissionRequest<'_>) -> Admission {
        Admission::Admit
    }

    /// Everyone heard on the wire counts, which is what the matrix clock did
    /// before a mask existed and what every test in the workspace that does not
    /// install a plane still relies on.
    fn admits_principal(&self, _id: &ReplicaId) -> bool {
        true
    }

    /// And nobody is governed, so nothing is ever demoted. Spelled out beside
    /// the answer above rather than inherited from the trait's default, because
    /// this type is the written-down definition of "no governance plane" and a
    /// reader should be able to see all of it in one place.
    fn governs_principal(&self, _id: &ReplicaId) -> bool {
        false
    }

    /// And it remembers nothing about what an operation named, because with no
    /// governance state there is no fence for a tie to lift.
    fn witness(&self, _request: &AdmissionRequest<'_>) {}

    /// And so there is nothing for the frontier to release. Spelled out beside
    /// the others for the same reason: this type is the written-down definition
    /// of "no governance plane".
    fn note_stable(&self, _frontier: &dyn StableFrontier) {}
}

impl Default for Box<dyn AdmissionOracle> {
    fn default() -> Self {
        Box::new(AlwaysAdmit)
    }
}

/// The oracle contributes nothing to a replica's measured footprint.
///
/// `Tcsb` derives `DeepSizeOf` under `test_utils` and the derive has no skip
/// attribute, so the field needs an impl of its own. Zero is the right answer
/// rather than a convenient one: what the size measurements are about is the
/// data a replica accumulates — the PO-Log, the outbox, the buffers — and the
/// gate is shared machinery whose own state is a governance DAG that lives in
/// another crate and, from M6, behind one `Arc` shared by every model log in
/// the process. Counting it once per log would overstate the thing being
/// measured rather than complete it.
#[cfg(feature = "test_utils")]
impl deepsize::DeepSizeOf for Box<dyn AdmissionOracle> {
    fn deep_size_of_children(&self, _context: &mut deepsize::Context) -> usize {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{clock::version_vector::Seq, replica::ReplicaIdx, utils::intern_str::Interner};

    fn request_parts() -> (EventId, Gref, Vec<Hash>) {
        let mut interner = Interner::new();
        let (idx, _) = interner.intern("replica-a");
        let id = EventId::new(idx, 1 as Seq, interner.resolver().clone());
        (id, Gref::empty(), Vec::new())
    }

    #[test]
    fn the_default_oracle_admits_an_undeclared_governance_context() {
        let (id, gref, preds) = request_parts();
        let oracle = <Box<dyn AdmissionOracle>>::default();
        let request = AdmissionRequest::new(&id, &gref, &preds);
        assert_eq!(oracle.verdict(&request), Admission::Admit);
        assert!(oracle.verdict(&request).is_admit());
    }

    #[test]
    fn admit_and_hold_are_the_only_two_answers() {
        assert!(Admission::Admit.is_admit());
        assert!(!Admission::Admit.is_hold());
        assert!(Admission::Hold.is_hold());
        assert!(!Admission::Hold.is_admit());
    }

    #[test]
    fn a_request_carries_the_origin_sequence_the_suffix_hold_needs() {
        let (id, gref, preds) = request_parts();
        let request = AdmissionRequest::new(&id, &gref, &preds);
        assert_eq!(request.origin().seq(), 1);
        assert_eq!(request.origin().idx(), ReplicaIdx(0));
        assert!(request.gref().is_empty());
        assert!(request.predecessors().is_empty());
    }
}
