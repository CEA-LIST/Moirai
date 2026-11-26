//! Model-operation signatures: what they cover, who makes them, and what a
//! receiver may conclude from one.
//!
//! # The question a model signature answers
//!
//! Not "is this operation authorised" — that is the plane's, and it is decided
//! from the folded membership. This answers the question the plane cannot: *is
//! the writer the principal the operation says it is*. Under D2 a principal is
//! an Ed25519 public key and a replica id is that key's display form, so the two
//! halves of the check are that the signature verifies and that the key which
//! made it spells the origin id. Either half alone is worthless: a signature
//! from some key proves nothing about which member wrote the operation, and a
//! claimed id with no signature behind it is a string anybody may type.
//!
//! # What the signature covers, field by field, and why each is in
//!
//! The origin id and its sequence number, because they are the operation's
//! identity. The Lamport stamp and the version vector, because they are the
//! causal claim, and a relaying peer that could move an operation in causal time
//! could reorder honest work. The **gref**, because it is the entire input to
//! the admission gate: a peer that could rewrite it in flight would choose which
//! governance cut a receiver judged the operation under. The **predecessor
//! list**, because D2's revocation fence is lifted operationally — a fenced
//! operation survives once a surviving member's operation names it here — so a
//! rewritable predecessor list is a forgeable acquittal. And the operation's own
//! bytes, because a signature that stopped at the envelope would authenticate a
//! writer for words it never said.
//!
//! `gu11` is the test, and it tampers with one field per copy.
//!
//! # The index-space problem, and how the encoding sidesteps it
//!
//! A replica index is a position in the *sender's* interner and means something
//! else in the receiver's. So nothing in the preimage is an index: the origin
//! and every column of the version vector are written as the replica id strings
//! they resolve to, sorted by that string. Two replicas that hold the same
//! causal claim in different index orders therefore produce the same bytes.
//!
//! # Determinism of the payload, stated rather than assumed
//!
//! The operation's bytes are `serde_json::to_vec` of the operation. That is
//! deterministic for the shapes Moirai's log types are: derived struct and enum
//! encodings are in declaration order, integers and floats have one spelling
//! each, and `BTreeMap` iterates sorted. It is *not* deterministic for a
//! `HashMap` whose iteration order depends on insertion history, and a log type
//! that put one in an operation would produce signatures that verify at the
//! writer and fail at every receiver. No operation type in this workspace does,
//! and this paragraph is where a log type that starts to would be caught.

#[cfg(feature = "crypto")]
use ed25519_dalek::SIGNATURE_LENGTH;
#[cfg(feature = "crypto")]
use moirai_protocol::governance::signature::AUTHOR_LEN;
use moirai_protocol::{
    clock::version_vector::Version,
    event::Event,
    governance::{
        hash::Hash,
        signature::{Attestation, Authorship, EventAuthenticator, EventSignature},
    },
};
use serde::Serialize;

use crate::encoding::{
    CanonicalWriter, MODEL_DOMAIN, MODEL_V2_DOMAIN, MODEL_V2_ENCODING_VERSION, digest,
};
#[cfg(feature = "crypto")]
use crate::key::{PublicKey, ReplicaKeypair, Signature};

/// This replica's model-plane signing identity, and its ability to check
/// everybody else's.
///
/// # Why one type for both directions
///
/// Because the pair is one capability and installing half of it is a deployment
/// mistake nobody would notice. A replica that signs and cannot verify admits
/// forgeries; a replica that verifies and cannot sign is refused by every
/// governed peer it writes to. The keypair is optional and the verifier is not,
/// which is the only asymmetry that makes sense: checking a signature needs no
/// secret, so a replica without a key of its own still holds every peer to the
/// same standard.
#[cfg(feature = "crypto")]
#[derive(Clone, Debug)]
pub struct ModelSigner {
    keypair: Option<ReplicaKeypair>,
}

#[cfg(feature = "crypto")]
impl ModelSigner {
    /// The signer a replica that has an identity runs with.
    pub const fn new(keypair: ReplicaKeypair) -> Self {
        Self {
            keypair: Some(keypair),
        }
    }

    /// The signer a replica with no identity of its own runs with: it checks
    /// what arrives and signs nothing.
    ///
    /// The honest shape for an observer, and for a replica being rolled into a
    /// governed cluster before it has been admitted. What it is *not* is a way
    /// to run unsigned inside a governed cluster: the gate refuses an
    /// unauthenticated writer that is not one of the receiver's own bootstrap
    /// members, whatever this replica does.
    pub const fn verifier() -> Self {
        Self { keypair: None }
    }

    /// The identity this signer signs as, if it has one.
    pub fn public(&self) -> Option<PublicKey> {
        self.keypair.as_ref().map(ReplicaKeypair::public)
    }
}

#[cfg(feature = "crypto")]
impl<O> EventAuthenticator<O> for ModelSigner
where
    O: Serialize,
{
    fn sign(&self, event: &Event<O>) -> Option<EventSignature> {
        let keypair = self.keypair.as_ref()?;
        // A payload this replica cannot encode is one nobody can verify, so the
        // operation goes out unsigned rather than carrying a signature over
        // bytes that do not exist. It is refused by every governed peer, which
        // is louder than a signature that silently covers nothing.
        let preimage = model_preimage(event)?;
        Some(EventSignature::from_parts(
            *keypair.public().as_bytes(),
            keypair.sign(&preimage).to_bytes(),
        ))
    }

    fn authorship(&self, event: &Event<O>) -> Authorship {
        settle(event, model_preimage(event).as_deref())
    }

    /// SHA-256 of the signing preimage.
    ///
    /// # Why the same bytes as the signature and not a second encoding
    ///
    /// Because a name and a signature that could disagree would be two answers
    /// to one question. The preimage is already everything that makes the
    /// operation what it is — origin, sequence, causal claim, governance cut,
    /// predecessor list, payload — already index-independent, and already
    /// self-delimiting, so hashing it costs one SHA-256 over bytes the verifier
    /// builds anyway and produces a name every replica agrees on.
    ///
    /// It also closes the obvious forgery. The digest is *not* what the writer
    /// signs over, it is a name computed *from* what the writer signs over, so a
    /// writer cannot choose it: changing any field a survivor's tie depends on
    /// changes the name, and changing nothing leaves the name fixed. A writer
    /// that wanted to inherit an honest operation's acquittal would have to
    /// produce a second operation with the same preimage.
    ///
    /// `None` for the same reason [`ModelSigner::sign`] answers `None`: a
    /// payload this replica cannot encode has no preimage, and inventing a name
    /// for it would be worse than admitting there is none.
    fn digest(&self, event: &Event<O>) -> Option<Hash> {
        model_preimage(event).as_deref().map(digest)
    }

    /// One preimage, both answers.
    ///
    /// The default asks [`ModelSigner::authorship`] and
    /// [`ModelSigner::digest`], each of which builds the preimage for itself,
    /// which for this signer is the same seven fields encoded twice per
    /// delivered operation.
    fn attest(&self, event: &Event<O>) -> Attestation {
        let preimage = model_preimage(event);
        Attestation {
            authorship: settle(event, preimage.as_deref()),
            digest: preimage.as_deref().map(digest),
        }
    }

    /// A frame's worth of events, with the arithmetic done once for all of them.
    ///
    /// # What is batched, and what deliberately is not
    ///
    /// Only the curve. Every claim still goes through the same cheap refusals
    /// [`ModelSigner::authorship`] makes — no signature, an author that is not a
    /// point, an author whose display form is not the origin id, a payload that
    /// does not encode — and each is settled on its own before anything is
    /// batched, because none of them is a statement about the batch. What is
    /// left is the claims that would have reached `verify_strict`, and those are
    /// asked as one equation.
    ///
    /// # One bad signature refutes one event
    ///
    /// [`crate::key::verify_batch`] answers about the batch and not about its
    /// members, so a `false` says only that somebody in the frame is lying. The
    /// answer this owes is per event, so a failed batch is re-asked claim by
    /// claim and each gets the answer it would have got alone. That is the
    /// honest reading of a frame carrying one forgery among honest work, and it
    /// is also the shape a relaying peer cannot exploit to have a whole frame
    /// discarded.
    ///
    /// It does give such a peer a lever on *cost*: one junk signature in a frame
    /// of `n` makes this replica pay the batch and then `n` single checks, about
    /// 1.6 times what it would have paid without batching. Bounded, and against
    /// a peer that could already make it verify `n` signatures for nothing.
    ///
    /// # The floor
    ///
    /// Below [`BATCH_FLOOR`] claims the batch costs more than it saves — its
    /// transcript and multiscalar setup are per batch, not per signature — so a
    /// frame carrying one operation takes the single path, which is the path it
    /// took before this existed.
    fn attest_batch(&self, events: &[Event<O>]) -> Vec<Attestation> {
        // Built once, here, and borrowed by everything below: it is what the
        // digest hashes and what the signature is checked over.
        let preimages: Vec<Option<Vec<u8>>> = events.iter().map(model_preimage).collect();
        attest_preimages(events, &preimages)
    }

    /// [`ModelSigner::sign`] over the destination-bound preimage of note 28
    /// section 2.2, with `log_id` the issuing `Tcsb`'s own: the only signing
    /// entry point a replica uses.
    fn sign_for(&self, log_id: &str, event: &Event<O>) -> Option<EventSignature> {
        let keypair = self.keypair.as_ref()?;
        let preimage = model_preimage_for(log_id, event)?;
        Some(EventSignature::from_parts(
            *keypair.public().as_bytes(),
            keypair.sign(&preimage).to_bytes(),
        ))
    }

    /// SHA-256 of the destination-bound preimage: the name a governed replica
    /// gives an operation of the log `log_id`.
    fn digest_for(&self, log_id: &str, event: &Event<O>) -> Option<Hash> {
        model_preimage_for(log_id, event).as_deref().map(digest)
    }

    /// [`ModelSigner::attest`] over the destination-bound preimage, with
    /// `log_id` the receiving `Tcsb`'s own and never the envelope's.
    fn attest_for(&self, log_id: &str, event: &Event<O>) -> Attestation {
        let preimage = model_preimage_for(log_id, event);
        Attestation {
            authorship: settle(event, preimage.as_deref()),
            digest: preimage.as_deref().map(digest),
        }
    }

    /// [`ModelSigner::attest_batch`] over the destination-bound preimage.
    fn attest_batch_for(&self, log_id: &str, events: &[Event<O>]) -> Vec<Attestation> {
        let preimages: Vec<Option<Vec<u8>>> = events
            .iter()
            .map(|event| model_preimage_for(log_id, event))
            .collect();
        attest_preimages(events, &preimages)
    }
}

/// The batch half of [`ModelSigner::attest_batch`], over preimages its caller
/// built: the same refusals per claim, then the curve once for the frame.
#[cfg(feature = "crypto")]
fn attest_preimages<O>(events: &[Event<O>], preimages: &[Option<Vec<u8>>]) -> Vec<Attestation> {
    let mut attested = Vec::with_capacity(events.len());
    let mut messages: Vec<&[u8]> = Vec::new();
    let mut signatures = Vec::new();
    let mut keys = Vec::new();
    let mut open: Vec<usize> = Vec::new();

    for (at, (event, preimage)) in events.iter().zip(preimages).enumerate() {
        let digest = preimage.as_deref().map(digest);
        let authorship = match claim(event, preimage.as_deref()) {
            Claim::Settled(authorship) => authorship,
            Claim::Open { author, signature } => {
                messages.push(preimage.as_deref().unwrap_or_default());
                signatures.push(signature);
                keys.push(author);
                open.push(at);
                // Overwritten below, and `Refuted` rather than `Proven`
                // meanwhile: an arm that failed to reach the arithmetic must
                // refuse rather than admit.
                Authorship::Refuted
            }
        };
        attested.push(Attestation { authorship, digest });
    }

    let together =
        open.len() >= BATCH_FLOOR && crate::key::verify_batch(&messages, &signatures, &keys);
    for (nth, at) in open.iter().enumerate() {
        let proven = together
            || keys
                .get(nth)
                .zip(messages.get(nth))
                .zip(signatures.get(nth))
                .is_some_and(|((key, message), signature)| key.verify(message, signature));
        if proven && let Some(one) = attested.get_mut(*at) {
            one.authorship = Authorship::Proven;
        }
    }
    attested
}

/// The key-free authenticator the lite plane MUST ship: it names operations
/// and attributes nothing.
///
/// # Why this exists, and why it is not optional under lite
///
/// The fence's survivor tie matches on model-operation digests, and the
/// default `Unauthenticated` authenticator answers `digest = None` — and a
/// digest-less fence verdict is `Unauthorized`, permanently. A lite deployment
/// running the default authenticator therefore silently converts every fence
/// into permanent refusal of a revoked writer's honest concurrent work, which
/// is the exact silent drop this whole design family exists to prevent. The
/// design document states the Namer as a MUST, and `lm1b` is the executable
/// form of that sentence.
///
/// # What it answers
///
/// The digest is SHA-256 over the same key-free [`model_preimage`] the signing
/// authenticator hashes — origin, sequence, Lamport, version, gref,
/// predecessors, payload — so fence behaviour is field-for-field identical
/// across the two builds (`lu2`). Authorship is always
/// [`Authorship::Unproven`]: the Namer proves nothing about who wrote an
/// operation, it only gives the operation a name a survivor's tie can match.
///
/// Compiled in both builds, deliberately: the ablation's benchmark arms are
/// runtime-switched in one binary, so the full build carries the Namer too.
#[derive(Clone, Copy, Debug, Default)]
pub struct Namer;

impl<O> EventAuthenticator<O> for Namer
where
    O: Serialize,
{
    /// A Namer holds no key and signs nothing.
    fn sign(&self, _event: &Event<O>) -> Option<EventSignature> {
        None
    }

    /// Always [`Authorship::Unproven`]: an unsigned claim, never an
    /// accusation and never a proof.
    fn authorship(&self, _event: &Event<O>) -> Authorship {
        Authorship::Unproven
    }

    /// SHA-256 of the key-free signing preimage — the one name every replica,
    /// lite or full, computes identically for one operation.
    fn digest(&self, event: &Event<O>) -> Option<Hash> {
        model_preimage(event).as_deref().map(digest)
    }

    /// One preimage, both answers; the authorship half costs nothing here.
    fn attest(&self, event: &Event<O>) -> Attestation {
        Attestation {
            authorship: Authorship::Unproven,
            digest: EventAuthenticator::<O>::digest(self, event),
        }
    }

    /// SHA-256 of the destination-bound preimage, as [`ModelSigner`] names an
    /// operation of the log `log_id`. What the lite `Namer` should name is
    /// DT.18's to settle; this keeps no replica on a v1 preimage meanwhile.
    fn digest_for(&self, log_id: &str, event: &Event<O>) -> Option<Hash> {
        model_preimage_for(log_id, event).as_deref().map(digest)
    }

    /// Unproven, and named by the destination-bound preimage.
    fn attest_for(&self, log_id: &str, event: &Event<O>) -> Attestation {
        Attestation {
            authorship: Authorship::Unproven,
            digest: EventAuthenticator::<O>::digest_for(self, log_id, event),
        }
    }
}

/// How many signatures a frame must carry before checking them together beats
/// checking them one at a time.
///
/// Two, measured: on the evaluation's machine a batch of one costs 54 µs against
/// `verify_strict`'s 45, and a batch of two costs 36 µs per signature against 41.
/// The setup the batch pays for — a transcript over every claim and one
/// multiscalar multiplication — is per batch, so the crossover is where two
/// signatures share it.
#[cfg(feature = "crypto")]
pub const BATCH_FLOOR: usize = 2;

/// What the cheap checks leave to decide about one claim.
///
/// Split out of [`ModelSigner::authorship`] so that the single-event path and
/// the batch path apply the same refusals in the same order rather than two
/// copies of them, which is how a batch path ends up more permissive than the
/// path it replaces.
#[cfg(feature = "crypto")]
#[expect(
    clippy::large_enum_variant,
    reason = "the large half is a decompressed public key, and it is large \
              precisely because decompressing one costs 4 µs and this path \
              refuses to pay that twice. Boxing it would put a heap allocation \
              on the delivery path to save 255 bytes of a stack frame the value \
              never leaves"
)]
enum Claim {
    /// Decided without touching the curve.
    Settled(Authorship),
    /// Well formed and correctly attributed; only the arithmetic is left.
    Open {
        /// The key the signature names, already known to spell the origin id.
        author: PublicKey,
        /// The signature that key has to have made.
        signature: Signature,
    },
}

/// Everything a receiver can conclude about an event before verifying anything.
///
/// The order is the cheap-first order [`ModelSigner::authorship`] always used:
/// an absent claim, then an author that is not a point, then an author that does
/// not spell the origin id — a string comparison against a curve operation — and
/// only then the bytes.
#[cfg(feature = "crypto")]
fn claim<O>(event: &Event<O>, preimage: Option<&[u8]>) -> Claim {
    let Some(signature) = event.signature() else {
        // No claim was made. Not an accusation — see `Authorship::Unproven`.
        return Claim::Settled(Authorship::Unproven);
    };
    let Some(author) = author_of(signature) else {
        // Thirty-two bytes that are not a point on the curve. A signature naming
        // an author that cannot exist is a refuted claim, not an absent one.
        return Claim::Settled(Authorship::Refuted);
    };
    // The identity check before the arithmetic: it is a string comparison
    // against a curve operation, and a frame claiming somebody else's id is the
    // cheap case to reject.
    if !spells(&author, event) || preimage.is_none() {
        return Claim::Settled(Authorship::Refuted);
    }
    Claim::Open {
        author,
        signature: Signature::from_bytes(signature.bytes()),
    }
}

/// One claim, decided on its own.
#[cfg(feature = "crypto")]
fn settle<O>(event: &Event<O>, preimage: Option<&[u8]>) -> Authorship {
    match claim(event, preimage) {
        Claim::Settled(authorship) => authorship,
        Claim::Open { author, signature } => {
            if preimage.is_some_and(|bytes| author.verify(bytes, &signature)) {
                Authorship::Proven
            } else {
                Authorship::Refuted
            }
        }
    }
}

/// Whether `author` is the principal the event's origin id names.
///
/// A string comparison against the author's display form rather than a parse of
/// the origin id, because parsing ends in a curve decompression — measured at
/// 4.06 µs — and this answers the same question by formatting thirty-two bytes.
#[cfg(feature = "crypto")]
fn spells<O>(author: &PublicKey, event: &Event<O>) -> bool {
    event
        .id()
        .resolver()
        .resolve(event.id().idx())
        // Through the resolver's fallible lookup rather than
        // `EventId::origin_id`, which unwraps: an event's resolver arrives from
        // the wire and a frame naming an index it does not contain must be
        // refused, not panic a replica.
        .is_some_and(|id| id.as_ref() == author.display_id())
}

/// The public key behind a signature envelope, or `None` if those bytes are not
/// one.
#[cfg(feature = "crypto")]
fn author_of(signature: &EventSignature) -> Option<PublicKey> {
    let bytes: &[u8; AUTHOR_LEN] = signature.author();
    PublicKey::from_bytes(bytes, "model operation signature").ok()
}

/// The bytes a model operation is signed over.
///
/// `None` when the operation cannot be encoded, which for `serde_json` means a
/// type whose `Serialize` fails — a map with non-string keys, or a custom
/// implementation that errors. Both callers treat that as "no usable signature"
/// rather than as an authorisation, which is the direction every default at this
/// boundary errs in.
fn model_preimage<O>(event: &Event<O>) -> Option<Vec<u8>>
where
    O: Serialize,
{
    let mut out = CanonicalWriter::for_domain(MODEL_DOMAIN);
    write_operation(&mut out, event)?;
    Some(out.finish())
}

/// The destination-bound bytes a governed replica signs and checks a model
/// operation over (note 28 section 2.2).
///
/// Field 0 is the sixteen bytes `moirai/model/v2\0`, field 1 the byte `1` in
/// both builds, field 2 the length-prefixed whole text of `log_id`, which is
/// the log of the `Tcsb` that issues or receives the operation and never the
/// envelope's; fields 3 to 9 are [`model_preimage`]'s, unchanged. So an
/// operation signed for one log does not verify as an operation of another,
/// and its name differs between them.
fn model_preimage_for<O>(log_id: &str, event: &Event<O>) -> Option<Vec<u8>>
where
    O: Serialize,
{
    let mut out = CanonicalWriter::for_domain_version(MODEL_V2_DOMAIN, MODEL_V2_ENCODING_VERSION);
    out.str(log_id);
    write_operation(&mut out, event)?;
    Some(out.finish())
}

/// Fields 3 to 9 of a model preimage: origin, sequence, Lamport stamp,
/// version, gref heads, predecessors and payload. `None` when the origin does
/// not resolve or the payload does not encode, before anything is written.
fn write_operation<O>(out: &mut CanonicalWriter, event: &Event<O>) -> Option<()>
where
    O: Serialize,
{
    let origin = event
        .id()
        .resolver()
        .resolve(event.id().idx())
        .map(|id| id.to_string())?;
    let payload = serde_json::to_vec(event.op()).ok()?;

    out.str(&origin);
    out.u64(event.id().seq() as u64);
    out.u64(event.lamport().val() as u64);
    write_version(out, event.version());
    out.hashes(event.gref().heads());
    out.hashes(&canonical(event.predecessors()));
    out.bytes(&payload);
    Some(())
}

/// A version vector as `(replica id, sequence)` pairs, sorted by id and with the
/// zero entries left out.
///
/// Neither choice is cosmetic. Sorting by id makes the encoding independent of
/// the interner ordering, which differs between every pair of replicas. Dropping
/// zeros makes it independent of how far each replica's entry vector happens to
/// have been grown, which is a local allocation detail: a version that has never
/// heard of a column and one that has heard nothing from it are the same causal
/// claim, and [`Version::seq_by_idx`] already reads them alike.
fn write_version(out: &mut CanonicalWriter, version: &Version) {
    let mut entries: Vec<(String, u64)> = version
        .iter()
        .filter(|(_, seq)| *seq > 0)
        .filter_map(|(idx, seq)| {
            version
                .resolver()
                .resolve(idx)
                .map(|id| (id.to_string(), seq as u64))
        })
        .collect();
    entries.sort_unstable();
    out.count(entries.len());
    for (id, seq) in &entries {
        out.str(id);
        out.u64(*seq);
    }
}

/// A predecessor list in the one form that hashes: sorted and deduplicated.
///
/// The same rule [`crate::SignedGovOp`] applies to its own predecessors, and for
/// the same reason: a set has no order, and a signature over one must not depend
/// on the order a collection happened to iterate in.
fn canonical(predecessors: &[Hash]) -> Vec<Hash> {
    let mut sorted = predecessors.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    sorted
}

/// A signature is sixty-four bytes here and sixty-four bytes in the protocol
/// crate's envelope; asserting it means the two cannot drift apart silently.
#[cfg(feature = "crypto")]
const _: () =
    assert!(SIGNATURE_LENGTH == moirai_protocol::governance::signature::EVENT_SIGNATURE_LEN);

#[cfg(test)]
mod tests;
