//! The authorship half of the plane boundary: a signature carried as data, the
//! three answers a receiver can reach about it, and the seam that computes them.
//!
//! # Why the bytes live here and the arithmetic does not
//!
//! Same split as [`crate::seam::hash`]: ninety-six bytes need no curve to
//! hold, so the envelope is here and every operation that *decides* anything
//! about it — building the preimage, checking the signature, reading a public
//! key back out of a replica id — is in `moirai-governance`. This module adds no
//! dependency of any kind, which is what keeps `cargo tree` free of an arrow
//! from this crate to that one.
//!
//! # Why authorship is a value and not a method call
//!
//! An Ed25519 verification is tens of microseconds, and the gate is consulted
//! more than once per operation: at arrival, again when the operation becomes
//! causally ready, and again on every pass of the held-buffer drain. Verifying
//! at each of those would make the cost a function of how long an operation
//! waited. So the check happens exactly once, at the frame boundary and before
//! the event is translated into local index space — which is also the only place
//! the writer's own bytes still exist — and its outcome travels with the event
//! as an [`Authorship`].

use std::{
    fmt::{Debug, Formatter, Result as FmtResult},
    ops::Deref,
};

use moirai_protocol::{
    clock::version_vector::Version,
    event::{Event, id::EventId, lamport::Lamport},
};

use crate::seam::{gref::Gref, hash::Hash};

/// Length in bytes of the public key an [`EventSignature`] names its author by.
pub const AUTHOR_LEN: usize = 32;

/// Length in bytes of an Ed25519 signature.
pub const EVENT_SIGNATURE_LEN: usize = 64;

/// A model operation's signature, and the key that made it.
///
/// # Why the author travels with the signature
///
/// Because the receiver has to check two things and one of them is an identity.
/// A signature alone proves that *somebody* signed; what the gate needs is that
/// the principal named in the operation's origin is the one who did, and under
/// D2 a principal *is* a public key, so the key spelled by the origin id and the
/// key that made the signature must be the same key. Carrying the author here
/// makes that comparison possible without a directory to look anything up in.
///
/// # What it does not carry
///
/// Any statement about what was signed. The preimage is rebuilt from the event
/// by the verifier; nothing about it is taken from the wire, or a peer could
/// choose what its own signature covers.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct EventSignature {
    author: [u8; AUTHOR_LEN],
    bytes: [u8; EVENT_SIGNATURE_LEN],
}

impl EventSignature {
    /// Wrap an author key and a signature that some other crate produced.
    pub const fn from_parts(author: [u8; AUTHOR_LEN], bytes: [u8; EVENT_SIGNATURE_LEN]) -> Self {
        Self { author, bytes }
    }

    /// The compressed public key of whoever signed.
    pub const fn author(&self) -> &[u8; AUTHOR_LEN] {
        &self.author
    }

    /// The signature bytes.
    pub const fn bytes(&self) -> &[u8; EVENT_SIGNATURE_LEN] {
        &self.bytes
    }
}

impl Debug for EventSignature {
    /// A prefix of each half, for the same reason [`crate::seam::hash`]
    /// truncates: a `Debug` of a replica prints its whole outbox, and a hundred
    /// full-width signatures bury the model state a reader is looking at.
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(
            f,
            "EventSignature(by {:02x}{:02x}{:02x}{:02x}…, {:02x}{:02x}{:02x}{:02x}…)",
            self.author[0],
            self.author[1],
            self.author[2],
            self.author[3],
            self.bytes[0],
            self.bytes[1],
            self.bytes[2],
            self.bytes[3],
        )
    }
}

/// What a receiver established about who wrote an operation.
///
/// Three values because the boundary needs to tell two different failures apart
/// from an absence. A signature that does not check out is evidence of tampering
/// or impersonation and is never admissible; no signature at all is the
/// pre-governance wire and the ungoverned deployment, which a policy may still
/// choose to accept.
///
/// The [`Default`] is [`Authorship::Unproven`], and that is the safe direction:
/// a path that forgets to authenticate presents the *weakest* claim rather than
/// the strongest, so the failure is a refusal rather than an admission.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Authorship {
    /// No signature was presented, or this replica has no way to check one.
    ///
    /// Not an accusation. Every operation issued before model signing existed
    /// carries this, as does every operation from a replica running without a
    /// governance plane, which is what lets the default oracle reproduce the
    /// pre-governance delivery path exactly.
    #[default]
    Unproven,
    /// A signature was presented and it does not establish the claimed writer.
    ///
    /// Either it fails to verify over the operation as it arrived — so something
    /// between the writer and here changed a field the signature covers — or it
    /// verifies under a key that is not the one the origin id spells, which is
    /// impersonation with a real signature attached.
    Refuted,
    /// A signature verifies, over exactly these bytes, under exactly the key the
    /// operation's origin id spells.
    Proven,
}

impl Authorship {
    /// Whether the writer proved it is the principal the operation claims.
    pub const fn is_proven(self) -> bool {
        matches!(self, Self::Proven)
    }

    /// Whether a signature was presented and failed.
    ///
    /// Distinct from "not proven": an operation with no signature is not
    /// evidence of anything, and one with a broken signature is.
    pub const fn is_refuted(self) -> bool {
        matches!(self, Self::Refuted)
    }
}

/// What a receiver concludes about one arriving event before it internalizes
/// it: who wrote it, and what every replica agrees to call it.
///
/// # Why the pair travels together
///
/// Because they are computed from the same bytes. Both answers are functions of
/// the operation's signing preimage — the authorship is that preimage checked
/// against the signature, the digest is that preimage hashed — so asking for
/// them separately builds it twice, once per question, on every event the
/// delivery path receives. The pair also has to describe *one* event at one
/// instant: a digest taken from a preimage that a second call rebuilt
/// differently would name an operation the authorship answer was never about.
///
/// The [`Default`] is the ungoverned replica: [`Authorship::Unproven`], which is
/// `Authorship`'s own safe default, and no name at all.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Attestation {
    /// Whether the writer is the principal the event's origin id names.
    pub authorship: Authorship,
    /// What to call this event, if this replica can name it at all. See
    /// [`EventAuthenticator::digest`].
    pub digest: Option<Hash>,
}

/// One model event as the adapter carries it.
///
/// Model-store's [`Event`] has no room for the governance cut, the predecessor
/// names or the writer's signature, so they travel beside it in an envelope,
/// and an authenticator reads the four together. Derefs to the event.
#[derive(Clone, Debug)]
pub struct Envelope<O> {
    event: Event<O>,
    gref: Gref,
    predecessors: Vec<Hash>,
    signature: Option<EventSignature>,
}

impl<O> Envelope<O> {
    /// An unsigned envelope: an [`Event`]'s four parts, then the cut it was
    /// issued under and the operations it names as its predecessors.
    pub const fn new(
        id: EventId,
        lamport: Lamport,
        op: O,
        version: Version,
        gref: Gref,
        predecessors: Vec<Hash>,
    ) -> Self {
        Self {
            event: Event::new(id, lamport, op, version),
            gref,
            predecessors,
            signature: None,
        }
    }

    /// The same envelope carrying `signature`, or none.
    #[must_use]
    pub fn with_signature(mut self, signature: Option<EventSignature>) -> Self {
        self.signature = signature;
        self
    }

    /// The governance heads the writer had applied when it issued this.
    pub const fn gref(&self) -> &Gref {
        &self.gref
    }

    /// The model operations this one names as its causal predecessors.
    pub fn predecessors(&self) -> &[Hash] {
        &self.predecessors
    }

    /// The writer's signature, or `None` for an operation nobody signed.
    pub const fn signature(&self) -> Option<&EventSignature> {
        self.signature.as_ref()
    }
}

impl<O> Deref for Envelope<O> {
    type Target = Event<O>;

    fn deref(&self) -> &Event<O> {
        &self.event
    }
}

/// The seam between the delivery path and whatever holds this replica's key.
///
/// Two directions of one question, kept in one trait because a replica that can
/// check a signature is exactly a replica that can make one, and splitting them
/// would let a deployment install half.
///
/// # Why it is generic in `O` where [`crate::seam::admission::AdmissionOracle`] is not
///
/// The oracle is shared by model logs of *different* types — that sharing is the
/// whole of D2's amortization claim — so it must not carry the operation type.
/// An authenticator is the opposite: it is per-log, and it has to reach the
/// operation's own bytes, because a signature that did not cover the payload
/// would let any relaying peer rewrite what the writer said. `Tcsb<O>` is
/// already monomorphised per log type, so the parameter costs nothing here.
pub trait EventAuthenticator<O>: Debug {
    /// Sign an outgoing event, or answer `None` for a replica that does not
    /// sign.
    ///
    /// Called once, on the event this replica has just built and is about to put
    /// in its own outbox, so the signature is in place before any peer or any
    /// state transfer can reach it.
    fn sign(&self, event: &Envelope<O>) -> Option<EventSignature>;

    /// Establish who wrote an incoming event.
    ///
    /// The event is the one that arrived, in the *sender's* index space and with
    /// the sender's own operation bytes. That is deliberate and load-bearing:
    /// internalizing translates replica indices inside both the version vector
    /// and, for some log types, the operation itself, so a preimage rebuilt
    /// after translation is not the preimage the writer signed.
    fn authorship(&self, event: &Envelope<O>) -> Authorship;

    /// Name an event, so that another operation can name it back.
    ///
    /// The identity a predecessor list refers to. Two replicas holding the same
    /// operation must answer identically or the revocation fence's survivor tie
    /// never matches, so the answer has to be a function of the operation's own
    /// content and of nothing local — no replica index, no arrival order, no
    /// interner position. The implementation in `moirai-governance` reuses the
    /// signing preimage for exactly that reason: it is already index-independent,
    /// already self-delimiting, and already the thing a signature covers, so a
    /// name and a signature cannot come apart.
    ///
    /// Called on the same bytes and at the same instant as
    /// [`EventAuthenticator::authorship`], which is before the event is
    /// translated into local index space.
    ///
    /// # Why the default is `None` rather than a hash of something
    ///
    /// Because a replica with no authenticator is an ungoverned replica, and an
    /// ungoverned replica names nothing and is named by nothing. Answering with
    /// a hash computed some other way would put a second definition of one
    /// identity into the workspace, and two replicas that computed a name
    /// differently would disagree about which operations tie which — silently,
    /// and only under a fence.
    fn digest(&self, _event: &Envelope<O>) -> Option<Hash> {
        None
    }

    /// Both answers about one event, from one reading of its bytes.
    ///
    /// The delivery path's entry point, and the reason it is not two calls is
    /// in [`Attestation`]. The default asks the two questions separately, so an
    /// authenticator with nothing to share between them needs to write nothing.
    fn attest(&self, event: &Envelope<O>) -> Attestation {
        Attestation {
            authorship: self.authorship(event),
            digest: self.digest(event),
        }
    }

    /// The same, for a whole frame's worth of events, answered positionally.
    ///
    /// # Why the batch is the interesting shape
    ///
    /// Because signature verification is the delivery path's whole cost — 51 µs
    /// per operation against 0.99 µs for the ungoverned path, and the gate that
    /// governance adds is 0.14 µs of that — and because Ed25519 verification
    /// amortises. Checking `n` signatures as one equation over a random linear
    /// combination is most of one scalar multiplication instead of `n` of them,
    /// so an implementation that has that available can answer a frame for well
    /// under what it costs to answer its events one at a time. A frame is where
    /// the batch already exists: [`crate::broadcast::tcsb::IsTcsb::receive_batch`]
    /// holds every event of it before any of them is internalized.
    ///
    /// The answers are positional and independent — `out[i]` is what this
    /// replica concludes about `events[i]` and about nothing else — so an
    /// implementation that verifies jointly still owes a per-event answer, and
    /// one bad signature in a frame must refute that event and no other.
    ///
    /// The default is one [`EventAuthenticator::attest`] per event, which is
    /// exactly what the path did before this existed.
    fn attest_batch(&self, events: &[Envelope<O>]) -> Vec<Attestation> {
        events.iter().map(|event| self.attest(event)).collect()
    }

    /// Sign `event` as an operation of the log `log_id`, the issuing log's
    /// own: the log-bound v2 preimage (DT.167 decision 4), so an operation
    /// moved to another log does not verify there. The methods above keep the
    /// log-less v1 bytes; no replica calls them. `None` by default.
    fn sign_for(&self, _log_id: &str, _event: &Envelope<O>) -> Option<EventSignature> {
        None
    }

    /// The name of `event` as an operation of the log `log_id`. `None` by
    /// default.
    fn digest_for(&self, _log_id: &str, _event: &Envelope<O>) -> Option<Hash> {
        None
    }

    /// Both answers about `event` as an operation of the log `log_id`, the
    /// receiving log's own and never the envelope's. Unproven and unnamed by
    /// default.
    fn attest_for(&self, _log_id: &str, _event: &Envelope<O>) -> Attestation {
        Attestation::default()
    }

    /// [`EventAuthenticator::attest_for`] over a frame, answered positionally.
    fn attest_batch_for(&self, log_id: &str, events: &[Envelope<O>]) -> Vec<Attestation> {
        events
            .iter()
            .map(|event| self.attest_for(log_id, event))
            .collect()
    }
}

/// The authenticator a replica has when nobody has given it one.
///
/// Signs nothing and proves nothing, so the delivery path takes the same branch
/// it took before signatures existed. It reports [`Authorship::Unproven`] even
/// for an event that *does* carry a signature, and that is the honest answer
/// rather than a lenient one: this replica has no way to check, and reporting
/// `Proven` on an unchecked signature is the single worst thing a boundary can
/// do. Reporting `Refuted` would be wrong in the other direction — it would
/// accuse a well-formed frame of forgery on the strength of a missing
/// capability.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Unauthenticated;

impl<O> EventAuthenticator<O> for Unauthenticated {
    fn sign(&self, _event: &Envelope<O>) -> Option<EventSignature> {
        None
    }

    fn authorship(&self, _event: &Envelope<O>) -> Authorship {
        Authorship::Unproven
    }

    /// And it names nothing. Spelled out beside the two answers above rather
    /// than inherited from the trait's default, because this type is the
    /// written-down definition of "no signing identity" and a reader should be
    /// able to see all of it in one place.
    fn digest(&self, _event: &Envelope<O>) -> Option<Hash> {
        None
    }
}

impl<O> Default for Box<dyn EventAuthenticator<O>> {
    fn default() -> Self {
        Box::new(Unauthenticated)
    }
}

/// Base64 over the ninety-six bytes as one string, for the reason
/// [`crate::seam::hash`] gives at greater length: derived, two byte arrays
/// encode as up to 385 JSON characters of decimal digits and commas, against 130
/// here. This rides on every signed model operation, so it is the hot path's
/// byte budget rather than a formatting preference.
///
/// One string and not two, because the pair is meaningless apart: a signature
/// without its author cannot be checked, and an author without a signature
/// claims nothing.
mod serde_impl {
    use std::borrow::Cow;

    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

    use super::{AUTHOR_LEN, EVENT_SIGNATURE_LEN, EventSignature};

    /// Author key first, then signature, which is the order the type declares
    /// them in and the only order a reader has to remember.
    const ENCODED_LEN: usize = AUTHOR_LEN + EVENT_SIGNATURE_LEN;

    impl Serialize for EventSignature {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let mut joined = [0u8; ENCODED_LEN];
            joined[..AUTHOR_LEN].copy_from_slice(&self.author);
            joined[AUTHOR_LEN..].copy_from_slice(&self.bytes);
            serializer.serialize_str(&STANDARD.encode(joined))
        }
    }

    impl<'de> Deserialize<'de> for EventSignature {
        /// `Cow<'de, str>` rather than `&'de str`, for the reason
        /// [`crate::seam::hash`]'s deserializer states: a reader-backed
        /// deserializer and an escaped encoding both refuse to borrow, and this
        /// value arrives on the model wire and inside every state snapshot.
        ///
        /// A malformed value is an error and never a panic. Both the base64
        /// decode and the width check are fallible here, because everything that
        /// reaches this function was written by a peer.
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let encoded = <Cow<'de, str>>::deserialize(deserializer)?;
            let bytes = STANDARD
                .decode(encoded.as_ref())
                .map_err(D::Error::custom)?;
            if bytes.len() != ENCODED_LEN {
                return Err(D::Error::custom(format!(
                    "expected {ENCODED_LEN} signature bytes, got {}",
                    bytes.len()
                )));
            }
            let mut author = [0u8; AUTHOR_LEN];
            let mut signature = [0u8; EVENT_SIGNATURE_LEN];
            author.copy_from_slice(&bytes[..AUTHOR_LEN]);
            signature.copy_from_slice(&bytes[AUTHOR_LEN..]);
            Ok(EventSignature::from_parts(author, signature))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signature() -> EventSignature {
        EventSignature::from_parts([0x11; AUTHOR_LEN], [0x22; EVENT_SIGNATURE_LEN])
    }

    #[test]
    fn the_default_authorship_is_the_one_that_refuses() {
        // A path that forgets to authenticate must present the weakest claim,
        // not the strongest: the failure is then a refusal a test can see.
        assert_eq!(Authorship::default(), Authorship::Unproven);
        assert!(!Authorship::default().is_proven());
        assert!(!Authorship::default().is_refuted());
        assert!(Authorship::Proven.is_proven());
        assert!(Authorship::Refuted.is_refuted());
    }

    #[test]
    fn debug_prints_a_prefix_of_each_half_and_not_the_whole() {
        let printed = format!("{:?}", signature());
        assert!(printed.contains("11111111"), "{printed}");
        assert!(printed.contains("22222222"), "{printed}");
        assert!(
            printed.len() < 64,
            "a signature per outbox entry has to stay readable: {printed}"
        );
    }

    #[test]
    fn a_signature_costs_130_json_bytes_and_survives_the_round_trip() {
        let json = serde_json::to_string(&signature()).expect("a signature serializes");
        // 128 base64 characters plus two quotes. Asserted rather than described,
        // because this is the per-operation wire cost model signing adds and the
        // evaluation reports it.
        assert_eq!(json.len(), 130, "{json}");
        let back: EventSignature = serde_json::from_str(&json).expect("it deserializes");
        assert_eq!(back, signature());
    }

    #[test]
    fn a_signature_of_the_wrong_width_is_refused_rather_than_padded() {
        let short = serde_json::to_string("AAAA").expect("a string serializes");
        assert!(serde_json::from_str::<EventSignature>(&short).is_err());
        let garbage = serde_json::to_string("not base64 at all!!").expect("a string serializes");
        assert!(serde_json::from_str::<EventSignature>(&garbage).is_err());
    }

    #[test]
    fn a_signature_survives_the_two_encodings_a_borrowed_str_cannot_accept() {
        let json = serde_json::to_string(&signature()).expect("a signature serializes");
        let from_reader: EventSignature =
            serde_json::from_reader(json.as_bytes()).expect("a reader carries a signature");
        assert_eq!(from_reader, signature());

        let escaped = json.replacen('I', "\\u0049", 1);
        assert_ne!(escaped, json, "the fixture has to contain the character");
        let from_escape: EventSignature =
            serde_json::from_str(&escaped).expect("an escaped encoding carries a signature");
        assert_eq!(from_escape, signature());
    }
}
